//! Machines share history through a depot.
//!
//! Runs against a self-hosted depot by default. Set `MEMEX_TEST_DEPOT_URL` and
//! `MEMEX_DEPOT_SECRET` to run the same expectations against any other host, such as
//! `wrangler dev` in deploy/cloudflare.

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, MutexGuard};
use tempfile::TempDir;

const SECRET: &str = "0123456789abcdef0123456789abcdef";

struct Depot {
    url: String,
    secret: String,
    server: Option<(Child, TempDir)>,
    /// Tests take turns on an external depot, because merging affects every machine on it.
    _turn: Option<MutexGuard<'static, ()>>,
}

static EXTERNAL_DEPOT: Mutex<()> = Mutex::new(());

impl Depot {
    fn start() -> Self {
        Self::start_with(&[])
    }

    fn start_with(options: &[&str]) -> Self {
        if let Ok(url) = std::env::var("MEMEX_TEST_DEPOT_URL") {
            let secret = std::env::var("MEMEX_DEPOT_SECRET").expect("the depot's secret");
            return Self {
                url,
                secret,
                server: None,
                _turn: Some(
                    EXTERNAL_DEPOT
                        .lock()
                        .unwrap_or_else(|error| error.into_inner()),
                ),
            };
        }
        let data = tempfile::tempdir().unwrap();
        let mut server = Command::new(env!("CARGO_BIN_EXE_memex"))
            .args(["sync", "serve", "--listen", "127.0.0.1:0", "--data"])
            .arg(data.path())
            .args(options)
            .env("MEMEX_DEPOT_SECRET", SECRET)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(server.stderr.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let url = line.trim().rsplit(' ').next().unwrap().to_string();
        assert!(url.starts_with("http://"), "server said: {line}");
        Self {
            url,
            secret: SECRET.into(),
            server: Some((server, data)),
            _turn: None,
        }
    }

    fn token(&self, machine: &str, scope: &str) -> String {
        let output = Command::new(env!("CARGO_BIN_EXE_memex"))
            .args(["sync", "token", "--machine", machine, "--scope", scope])
            .env("MEMEX_DEPOT_SECRET", &self.secret)
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }
}

impl Drop for Depot {
    fn drop(&mut self) {
        if let Some((server, _)) = &mut self.server {
            let _ = server.kill();
            let _ = server.wait();
        }
    }
}

/// Forwards to a depot, calling `before` first with each request's method and path. A status it
/// returns is the answer. Stops when dropped.
struct Proxy {
    url: String,
    /// Bytes of blobs, and of everything else, that it returned.
    sent: Arc<Mutex<(usize, usize)>>,
    _runtime: tokio::runtime::Runtime,
}

impl Proxy {
    fn new(
        depot: &Depot,
        before: impl Fn(&str, &str) -> Option<u16> + Send + Sync + 'static,
    ) -> Self {
        use axum::body::Bytes;
        use axum::http::{HeaderMap, Method, StatusCode, Uri};
        let (target, before) = (depot.url.clone(), Arc::new(before));
        let sent = Arc::new(Mutex::new((0, 0)));
        let counted = sent.clone();
        let forward = move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| async move {
            let forwarded = tokio::task::spawn_blocking(move || {
                if let Some(status) = before(method.as_str(), uri.path()) {
                    return (StatusCode::from_u16(status).unwrap(), Vec::new());
                }
                let mut request = ureq::http::Request::builder()
                    .method(method.as_str())
                    .uri(format!("{target}{}", uri.path()));
                for name in ["authorization", "range"] {
                    if let Some(value) = headers.get(name) {
                        request = request.header(name, value.as_bytes());
                    }
                }
                let agent: ureq::Agent = ureq::Agent::config_builder()
                    .http_status_as_error(false)
                    .allow_non_standard_methods(true)
                    .build()
                    .into();
                let mut answer = agent.run(request.body(&body[..]).unwrap()).unwrap();
                let status = StatusCode::from_u16(answer.status().as_u16()).unwrap();
                let answer = answer.body_mut().read_to_vec().unwrap();
                let mut counted = counted.lock().unwrap();
                if uri.path().contains("/blobs/") {
                    counted.0 += answer.len();
                } else {
                    counted.1 += answer.len();
                }
                (status, answer)
            });
            forwarded.await.unwrap()
        };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let router = axum::Router::new()
            .fallback(forward)
            .layer(axum::extract::DefaultBodyLimit::disable());
        runtime.spawn(async move { axum::serve(listener, router).await });
        Self {
            url,
            sent,
            _runtime: runtime,
        }
    }
}

struct Machine {
    name: String,
    /// Its first settings and whether its token may publish, for removing it at the end.
    settings: String,
    publishes: bool,
    home: Arc<TempDir>,
    root: PathBuf,
}

impl Machine {
    /// Names are unique so that tests can share one external depot.
    fn new(depot: &Depot, name: &str, scope: &str, config: &str) -> Self {
        Self::at(
            Arc::new(tempfile::tempdir().unwrap()),
            depot,
            name,
            scope,
            config,
        )
    }

    /// Machines at the same `home` have the same transcripts at the same paths.
    fn at(home: Arc<TempDir>, depot: &Depot, name: &str, scope: &str, config: &str) -> Self {
        let unique = home.path().file_name().unwrap().to_string_lossy();
        let name = format!("{name}-{}", unique.trim_start_matches('.'));
        let root = home.path().join(&name);
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(home.path().join(".claude/projects/-tmp-sync")).unwrap();
        let token = depot.token(&name, scope);
        let embeddings = if config.contains("embeddings =") {
            ""
        } else {
            "embeddings = false\n"
        };
        let settings = format!(
            "{embeddings}{config}\n[sync]\nurl = {:?}\ntoken = {token:?}\nmachine = {name:?}\n",
            depot.url
        );
        fs::write(root.join("config.toml"), &settings).unwrap();
        Self {
            name,
            settings,
            publishes: scope != "read",
            home,
            root,
        }
    }

    fn configure(&self, change: impl Fn(String) -> String) {
        let config = self.root.join("config.toml");
        fs::write(&config, change(fs::read_to_string(&config).unwrap())).unwrap();
    }

    fn say(&self, session: &str, turn: usize, text: &str) {
        self.say_in(
            json!("/srv/only-on-that-machine"),
            session,
            turn,
            json!(text),
        );
    }

    fn say_in(&self, directory: Value, session: &str, turn: usize, content: Value) {
        self.record(
            session,
            json!({
                "type": "user",
                "uuid": format!("{session}-{turn}"),
                "parentUuid": Value::Null,
                "sessionId": session,
                "isSidechain": false,
                "cwd": directory,
                "timestamp": format!("2026-07-26T17:00:{turn:02}Z"),
                "message": { "content": content }
            }),
        );
    }

    /// Below the home directory of this machine.
    fn folder(&self, path: &str) -> Value {
        json!(self.home.path().join(path))
    }

    /// Settings for `[sync]`, which is the last section.
    fn exclude(&self, settings: &str) {
        self.configure(|config| {
            let lines = config.lines().filter(|line| !line.starts_with("exclude"));
            let kept: String = lines.map(|line| format!("{line}\n")).collect();
            format!("{kept}{settings}\n")
        });
    }

    /// The names of the segments of the newest head, and that head.
    fn head(&self, data: &Path) -> (Vec<String>, Value) {
        let heads = fs::read_dir(data.join("heads").join(&self.name)).unwrap();
        let newest = heads.map(|head| head.unwrap().path()).max().unwrap();
        let head: Value = serde_json::from_slice(&fs::read(newest).unwrap()).unwrap();
        let mut segments: Vec<String> = head["files"]
            .as_object()
            .unwrap()
            .keys()
            .map(|name| name.split('.').next().unwrap().to_string())
            .collect();
        segments.dedup();
        (segments, head)
    }

    /// A reply that used some tokens.
    fn reply(&self, session: &str, turn: usize, text: &str, output_tokens: u64) {
        self.record(
            session,
            json!({
                "type": "assistant",
                "uuid": format!("{session}-{turn}"),
                "parentUuid": format!("{session}-{}", turn - 1),
                "sessionId": session,
                "requestId": format!("request-{}-{turn}", self.name),
                "timestamp": format!("2026-07-26T17:00:{turn:02}Z"),
                "message": {
                    "id": format!("message-{}-{turn}", self.name),
                    "role": "assistant",
                    "model": "claude-opus-5-5",
                    "content": [{ "type": "text", "text": text }],
                    "usage": { "input_tokens": 10, "output_tokens": output_tokens }
                }
            }),
        );
    }

    fn record(&self, session: &str, record: Value) {
        let path = self
            .home
            .path()
            .join(format!(".claude/projects/-tmp-sync/{session}.jsonl"));
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(file, "{record}").unwrap();
    }

    fn command(&self, args: &[&str]) -> Command {
        let home = self.home.path();
        let mut command = Command::new(env!("CARGO_BIN_EXE_memex"));
        command
            .current_dir(home)
            .env("HOME", home)
            .env("CODEX_HOME", home.join(".codex"))
            .env("XDG_CONFIG_HOME", home.join(".config"))
            .env("XDG_DATA_HOME", home.join(".local/share"))
            .env("PI_CODING_AGENT_DIR", home.join(".pi/agent"))
            .args(args)
            .args(["--non-interactive", "--no-update-check", "--root"])
            .arg(&self.root);
        command
    }

    fn try_output(&self, args: &[&str]) -> Result<String, String> {
        let output = self.command(args).output().unwrap();
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned());
        }
        Ok(String::from_utf8(output.stdout).unwrap())
    }

    fn output(&self, args: &[&str]) -> String {
        self.try_output(args)
            .unwrap_or_else(|error| panic!("{args:?}: {error}"))
    }

    fn try_run(&self, args: &[&str]) -> Result<Vec<Value>, String> {
        let stdout = self.try_output(args)?;
        Ok(stdout
            .lines()
            .map(|line| serde_json::from_str(line).unwrap_or_else(|_| panic!("{args:?}: {line}")))
            .collect())
    }

    fn run(&self, args: &[&str]) -> Vec<Value> {
        self.try_run(args)
            .unwrap_or_else(|error| panic!("{args:?}: {error}"))
    }

    /// How other machines refer to this one.
    fn id(&self) -> String {
        format!("sync/{}", self.name)
    }

    /// (machine, session) of every synced session that `filters` accept.
    fn sessions(&self, filters: &[&str]) -> Vec<(String, String)> {
        let args = [
            &["sessions", "--machine", "sync", "--format", "jsonl"],
            filters,
        ]
        .concat();
        let mut rows: Vec<_> = self
            .run(&args)
            .iter()
            .map(|row| {
                let text = |name: &str| row[name].as_str().unwrap_or_default().to_string();
                (text("machine"), text("session_id"))
            })
            .collect();
        rows.sort();
        rows
    }

    /// (machine, snippet) of every synced hit, best first.
    fn hits(&self, args: &[&str]) -> Vec<(String, String)> {
        self.run(&[&["search"], args, &["--format", "jsonl"]].concat())
            .iter()
            .map(|hit| {
                let text = |name: &str| hit[name].as_str().unwrap_or_default().to_string();
                (text("machine"), text("snippet"))
            })
            .collect()
    }

    /// How many synced sessions `filters` accept.
    fn count(&self, filters: &[&str]) -> Value {
        let count = ["sessions", "--machine", "sync", "--count"];
        self.run(&[&count, filters, &["--format", "json"]].concat())[0]["total"].clone()
    }

    /// The total of a chart of all synced activity that `filters` accept.
    fn charted(&self, metric: &str, filters: &[&str]) -> u64 {
        let chart = ["activity", "--machine", "sync", "--range", "all"];
        let format = ["--metric", metric, "--format", "json"];
        let chart = self.run(&[&chart, filters, &format].concat());
        let points = chart[0]["points"].as_array();
        points
            .unwrap_or_else(|| panic!("{chart:?}"))
            .iter()
            .map(|point| point["value"].as_u64().unwrap())
            .sum()
    }

    fn push(&self) -> Value {
        self.run(&["sync", "push"]).remove(0)
    }

    /// Texts the depot returns for a query, and nothing from the local index.
    fn find(&self, query: &str) -> Vec<String> {
        self.run(&["search", query, "--machine", "sync", "--format", "jsonl"])
            .iter()
            .map(|hit| {
                hit["snippet"]
                    .as_str()
                    .unwrap_or_else(|| panic!("no snippet: {hit}"))
                    .to_string()
            })
            .collect()
    }
}

impl Drop for Machine {
    /// An external depot outlives the test, so leave nothing for the next run to find.
    fn drop(&mut self) {
        if std::env::var_os("MEMEX_TEST_DEPOT_URL").is_none() || !self.publishes {
            return;
        }
        // A test may have put a proxy in between, which is gone by now, or broken the settings.
        self.configure(|_| self.settings.clone());
        let removed = self.try_output(&["sync", "remove", &self.name]);
        if !std::thread::panicking() {
            removed.expect("remove the machine from the shared depot");
        }
    }
}

const UNREDACTED: &str = "[redaction]\nenabled = false\n";
const REDACTED: &str = "[redaction]\nenabled = true\n";

#[test]
fn a_machine_searches_and_reads_what_another_published() {
    let depot = Depot::start();
    let sandbox = Machine::new(&depot, "sandbox", "push", REDACTED);
    let laptop = Machine::new(&depot, "laptop", "full", REDACTED);
    sandbox.say(
        "alpha",
        1,
        "the quokka deadlock came from the connection pool",
    );
    laptop.say("beta", 1, "the wombat migration is unrelated");
    let first = sandbox.push();
    assert_eq!(first["generation"], 1);
    laptop.push();

    assert_eq!(
        laptop.find("quokka"),
        ["the quokka deadlock came from the connection pool"]
    );
    assert_eq!(laptop.find("wombat").len(), 1, "own history is there too");
    let everywhere = laptop.run(&["search", "wombat", "--format", "jsonl"]);
    assert_eq!(
        everywhere.len(),
        1,
        "own history is not duplicated: {everywhere:?}"
    );
    let session = laptop.run(&["session", "alpha", "--machine", "sync", "--format", "jsonl"]);
    assert!(
        session
            .iter()
            .any(|row| row.to_string().contains("quokka deadlock")),
        "{session:?}"
    );

    // Later pushes send only what is new, and an unchanged index sends nothing.
    assert_eq!(sandbox.push()["writes"], 0);
    sandbox.say("alpha", 2, "fixed the quokka by draining the pool");
    let second = sandbox.push();
    assert_eq!(second["generation"], 2);
    assert_eq!(second["writes"], 2, "one blob and one head: {second}");
    assert_eq!(laptop.find("quokka").len(), 2);

    // A push-only token cannot search, so the sandbox never lists the depot at all.
    let refused = sandbox
        .try_run(&["search", "wombat", "--machine", "sync"])
        .unwrap_err();
    assert!(refused.contains("unknown machine"), "{refused}");
    let refused = sandbox.try_run(&["sync", "status"]).unwrap_err();
    assert!(refused.contains("cannot read history"), "{refused}");
    let refused = sandbox
        .try_run(&["sync", "remove", &laptop.name])
        .unwrap_err();
    assert!(refused.contains("cannot publish that machine"), "{refused}");
}

#[test]
fn removed_and_rewritten_history_disappears_from_searches() {
    let depot = Depot::start();
    let author = Machine::new(&depot, "author", "push", REDACTED);
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    author.say("gamma", 1, "numbat plan before the rewrite");
    author.push();
    assert_eq!(reader.find("numbat").len(), 1);

    let transcript = author
        .home
        .path()
        .join(".claude/projects/-tmp-sync/gamma.jsonl");
    fs::remove_file(&transcript).unwrap();
    author.say(
        "gamma",
        1,
        "numbat plan after the rewrite, now longer than it was",
    );
    author.push();
    assert_eq!(
        reader.find("numbat"),
        ["numbat plan after the rewrite, now longer than it was"]
    );

    author.run(&["sync", "remove", &author.name]);
    assert!(reader.find("numbat").is_empty());
    author.push();
    assert_eq!(
        reader.find("numbat").len(),
        1,
        "a removed machine can publish again"
    );
}

#[test]
fn secrets_are_not_published() {
    let depot = Depot::start();
    // Assembled so that this file does not itself look like a leaked credential.
    let secret = format!("ghp_{}", "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8");
    let careless = Machine::new(&depot, "careless", "push", UNREDACTED);
    careless.say("delta", 1, "nothing sensitive");
    let refused = careless.try_run(&["sync", "push"]).unwrap_err();
    assert!(
        refused.contains("refusing to publish unredacted history"),
        "{refused}"
    );

    let careful = Machine::new(&depot, "careful", "push", REDACTED);
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    careful.say("epsilon", 1, &format!("bilby token {secret}"));
    careful.push();
    let found = reader.find("bilby");
    assert_eq!(found.len(), 1);
    assert!(
        found[0].starts_with("bilby token") && !found[0].contains(&secret),
        "{found:?}"
    );
    assert!(
        reader.find(&secret).is_empty(),
        "the secret is not a search term either"
    );
    if let Some((_, data)) = &depot.server {
        assert!(!contains(data.path(), secret.as_bytes()));
    }
}

/// A sandbox often has no settings at all.
#[test]
fn environment_variables_alone_set_up_a_sandbox() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let sandbox = Machine::new(&depot, "sandbox", "push", "");
    let token = depot.token(&sandbox.name, "push");
    let secret = format!("ghp_{}", "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8");
    sandbox.say("epsilon", 1, &format!("bilby token {secret}"));
    let push = |settings: &str, options: &[&str]| {
        sandbox.configure(|_| format!("embeddings = false\n{settings}"));
        let output = sandbox
            .command(&[&["sync", "push"], options].concat())
            .env("MEMEX_SYNC_URL", &depot.url)
            .env("MEMEX_SYNC_TOKEN", &token)
            .env("MEMEX_SYNC_MACHINE", &sandbox.name)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&output.stderr).into_owned();
        (output.status.success(), said)
    };
    // This index was built without redaction, and pushing it as it is would not change that.
    sandbox.configure(|_| "embeddings = false\n".into());
    sandbox.output(&["index"]);
    let (pushed, said) = push("", &["--no-index"]);
    assert!(!pushed && said.contains("--no-index"), "{said}");
    // Someone who turned redaction off still has to say that publishing is fine.
    let (pushed, said) = push(UNREDACTED, &[]);
    assert!(!pushed && said.contains("refusing to publish"), "{said}");
    assert!(reader.find("bilby").is_empty());

    // This only repeats the default.
    let (pushed, said) = push("[sync]\nallow_unredacted = false\n", &[]);
    assert!(pushed, "{said}");
    let found = reader.find("bilby");
    assert_eq!(found.len(), 1);
    assert!(!found[0].contains(&secret), "{found:?}");
    if let Some((_, data)) = &depot.server {
        assert!(!contains(data.path(), secret.as_bytes()));
    }
}

#[test]
fn a_depot_shows_this_machine_too_unless_its_local_history_is_there() {
    let depot = Depot::start();
    let usage = format!("token_usage = true\n{REDACTED}");
    let laptop = Machine::new(&depot, "laptop", "full", &usage);
    let sandbox = Machine::new(&depot, "sandbox", "push", &usage);
    for (machine, session, tokens) in [(&laptop, "mu", 90), (&sandbox, "nu", 990)] {
        machine.say(session, 1, &format!("a mulgara in {session}"));
        machine.reply(session, 2, "understood", tokens);
        machine.push();
    }
    let ids = |machines: &[&str]| {
        let mut args = vec!["mulgara"];
        args.extend(machines.iter().flat_map(|machine| ["--machine", machine]));
        let mut ids: Vec<_> = laptop.hits(&args).into_iter().map(|hit| hit.0).collect();
        ids.sort();
        ids
    };
    let (own, other, local) = (laptop.id(), sandbox.id(), "local".to_string());
    assert_eq!(ids(&["sync"]), [own.clone(), other.clone()]);
    assert_eq!(ids(&["sync/*"]), [other.clone()]);
    assert_eq!(ids(&[&own]), [own.clone()]);
    for machines in [&[][..], &["local", "sync"]] {
        assert_eq!(ids(machines), [local.clone(), other.clone()]);
    }
    for overlapping in ["sync/*", &own, &other] {
        assert_eq!(ids(&["sync", overlapping]), [own.clone(), other.clone()]);
    }
    let sessions = laptop.sessions(&[]);
    assert_eq!(sessions, [(own, "mu".into()), (other.clone(), "nu".into())]);
    assert_eq!(laptop.count(&[]), 2);
    assert_eq!(laptop.count(&["--query", "mulgara"]), 2);
    assert_eq!(laptop.charted("sessions", &[]), 2);
    assert_eq!(laptop.charted("tokens", &[]), 1100);

    // The depot can go by another name.
    laptop.configure(|config| {
        format!("{config}\n[[machines]]\nid = \"archive\"\nindex = {{ type = \"depot\" }}\n")
    });
    assert_eq!(ids(&[]), [local, other.clone()]);
    assert_eq!(ids(&["archive", "sync"]).len(), 2);
    assert_eq!(ids(&["archive/*"]), [other]);
}

#[test]
fn history_that_could_not_be_made_durable_is_not_published() {
    let depot = Depot::start_with(&["--persist-command", "false"]);
    let Some((_, data)) = &depot.server else {
        return; // Only the self-hosted server has a persist command.
    };
    let machine = Machine::new(&depot, "volatile", "push", REDACTED);
    machine.say("zeta", 1, "a potoroo that never reached the disk");
    let refused = machine.try_run(&["sync", "push"]).unwrap_err();
    assert!(refused.contains("persist command failed"), "{refused}");
    assert!(!data.path().join("heads").exists());
}

#[test]
fn a_push_that_loses_publishes_what_is_current_by_then() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Arc::new(Machine::new(&depot, "author", "push", REDACTED));
    author.say("rho", 1, "a potoroo from before the push");
    let (indexing, lost) = (author.clone(), Mutex::new(false));
    let proxy = Proxy::new(&depot, move |method, path| {
        let first = method == "PUT"
            && path.starts_with("/v1/heads/")
            && !std::mem::replace(&mut *lost.lock().unwrap(), true);
        first.then(|| {
            indexing.say("rho", 2, "a potoroo from during the push");
            indexing.output(&["index"]);
            409
        })
    });
    author.configure(|config| config.replace(&depot.url, &proxy.url));
    author.push();
    assert_eq!(reader.find("potoroo").len(), 2);
}

#[test]
fn pushes_of_one_index_take_turns() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.say("sigma", 1, "a bettong from the first push");
    let (stalled, is_stalled) = std::sync::mpsc::channel();
    let (go_on, may_go_on) = std::sync::mpsc::channel::<()>();
    let first = Mutex::new(Some((stalled, may_go_on)));
    let proxy = Proxy::new(&depot, move |method, path| {
        let commits = method == "PUT" && path.starts_with("/v1/heads/");
        // Taken out first, so that the second push does not wait for the lock.
        let hold = commits.then(|| first.lock().unwrap().take()).flatten();
        if let Some((stalled, may_go_on)) = hold {
            stalled.send(()).unwrap();
            let _ = may_go_on.recv();
        }
        None
    });
    author.configure(|config| config.replace(&depot.url, &proxy.url));
    let start = || {
        let mut push = author.command(&["sync", "push"]);
        push.stdout(Stdio::null()).stderr(Stdio::piped());
        push.spawn().unwrap()
    };
    let mut slow = start();
    is_stalled.recv().unwrap();
    author.say("sigma", 2, "a bettong from the second push");
    let mut fast = start();
    // Until it waits for the slow one, or is done because it did not.
    let mut said = BufReader::new(fast.stderr.take().unwrap()).lines();
    let waited = said.any(|line| line.unwrap().contains("waiting for another push"));
    go_on.send(()).unwrap();
    said.for_each(drop);
    assert!(slow.wait().unwrap().success() && fast.wait().unwrap().success());
    assert_eq!(reader.find("bettong").len(), 2);
    assert!(waited);
}

#[test]
fn a_push_with_nothing_new_deletes_what_the_last_one_stopped_using() {
    let depot = Depot::start();
    let Some((_, data)) = &depot.server else {
        return; // Time passes by editing the depot's files.
    };
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.say("tau", 1, "a dunnart plan");
    author.push();
    author.output(&["session", "tag", "add", "tau", "first"]);
    author.push();
    author.output(&["session", "tag", "add", "tau", "second"]);
    assert_eq!(author.push()["generation"], 3);
    let blobs = data.path().join("blobs").join(&author.name);
    let count = || fs::read_dir(&blobs).unwrap().count();
    let before = count();
    let heads = data.path().join("heads").join(&author.name);
    let newest = heads.join(format!("{:020}", 3));
    let mut head: Value = serde_json::from_slice(&fs::read(&newest).unwrap()).unwrap();
    let earlier = |at: &mut Value| *at = json!(at.as_u64().unwrap() - 2 * 60 * 60 * 1000);
    let retired = head["retired"].as_array().unwrap().len();
    assert!(retired > 0, "{head}");
    earlier(&mut head["committed_at_ms"]);
    for entry in head["retired"].as_array_mut().unwrap() {
        earlier(&mut entry["at_ms"]);
    }
    fs::write(&newest, head.to_string()).unwrap();

    let push = author.push();
    assert_eq!(
        (&push["writes"], &push["generation"]),
        (&json!(0), &json!(3))
    );
    assert_eq!(count(), before - retired);
    assert_eq!(fs::read_dir(&heads).unwrap().count(), 1);
}

#[test]
fn a_record_number_shared_by_two_machines_is_not_guessed() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let _machines = ["one", "two"].map(|name| {
        let machine = Machine::new(&depot, name, "push", REDACTED);
        machine.say(name, 1, &format!("bettong {name}"));
        machine.push();
        machine
    });
    let refused = reader
        .try_run(&["show", "1", "--machine", "sync"])
        .unwrap_err();
    assert!(refused.contains("ambiguous"), "{refused}");
    let hits = reader.run(&[
        "search",
        "bettong",
        "--machine",
        "sync",
        "--format",
        "jsonl",
    ]);
    for hit in hits {
        let id = hit["record_id"].as_str().unwrap();
        let shown = reader.run(&[
            "show",
            "--record-id",
            id,
            "--machine",
            "sync",
            "--format",
            "jsonl",
        ]);
        assert!(
            shown[0]
                .to_string()
                .contains(hit["snippet"].as_str().unwrap())
        );
    }
}

#[test]
fn results_name_their_machine_and_can_be_limited_to_it() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let [one, two] = ["one", "two"].map(|name| {
        let machine = Machine::new(&depot, name, "push", REDACTED);
        machine.say(name, 1, &format!("dunnart found on {name}"));
        machine.push();
        machine
    });
    let mut everywhere = reader.hits(&["dunnart", "--machine", "sync"]);
    everywhere.sort();
    let mut expected = vec![
        (one.id(), "dunnart found on one".to_string()),
        (two.id(), "dunnart found on two".to_string()),
    ];
    expected.sort();
    assert_eq!(everywhere, expected);
    let only = reader.hits(&["dunnart", "--machine", &two.id()]);
    assert_eq!(only, [(two.id(), "dunnart found on two".into())]);
    // The name in a result works wherever a machine is asked for.
    let session = reader.run(&[
        "session",
        "two",
        "--machine",
        &two.id(),
        "--format",
        "jsonl",
    ]);
    assert!(
        session
            .iter()
            .any(|row| row.to_string().contains("dunnart found on two"))
    );
    let missing = reader
        .try_run(&["session", "two", "--machine", &one.id()])
        .unwrap_err();
    assert!(missing.contains("not in the depot"), "{missing}");
    let unknown = reader
        .try_run(&["search", "dunnart", "--machine", "sync/nobody"])
        .unwrap_err();
    assert!(unknown.contains("no machine named 'nobody'"), "{unknown}");
}

/// Two machines with a session of the same id at the same path, but each with its own message,
/// directory and token usage.
fn namesakes(depot: &Depot, said: [&str; 2]) -> [Machine; 2] {
    namesakes_with(depot, said, REDACTED, |_| {})
}

/// As [`namesakes`], with something done on each machine before it publishes for the last time.
fn namesakes_with(
    depot: &Depot,
    said: [&str; 2],
    config: &str,
    prepare: impl Fn(&Machine),
) -> [Machine; 2] {
    let home = Arc::new(tempfile::tempdir().unwrap());
    let usage = format!("token_usage = true\n{config}");
    let mut tokens = 90;
    let mut said = said.iter();
    ["one", "two"].map(|name| {
        let transcript = home.path().join(".claude/projects/-tmp-sync/twin.jsonl");
        let _ = fs::remove_file(transcript);
        let machine = Machine::at(home.clone(), depot, name, "push", &usage);
        machine.record(
            "twin",
            json!({
                "type": "user",
                "uuid": "twin-1",
                "parentUuid": Value::Null,
                "sessionId": "twin",
                "isSidechain": false,
                "cwd": format!("/srv/{name}"),
                "timestamp": "2026-07-26T17:00:01Z",
                "message": { "content": said.next().unwrap() }
            }),
        );
        machine.reply("twin", 2, "understood", tokens);
        machine.push();
        prepare(&machine);
        machine.push();
        tokens += 900;
        machine
    })
}

#[test]
fn namesakes_on_two_machines_are_not_mixed_up() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let [one, two] = namesakes(&depot, ["koala alpha", "koala bravo"]);
    let alpha = (one.id(), "koala alpha".to_string());
    let bravo = (two.id(), "koala bravo".to_string());

    let mut hits = reader.hits(&["koala", "--machine", "sync"]);
    hits.sort();
    assert_eq!(hits, [alpha.clone(), bravo.clone()]);
    for (word, expected) in [("alpha", &alpha), ("bravo", &bravo)] {
        let hits = reader.hits(&[word, "--machine", "sync", "--limit", "1"]);
        assert_eq!(hits, [expected.clone()]);
    }
    // Only one of them ran there, although the index has both under the same name.
    for (directory, expected) in [("/srv/one", &alpha), ("/srv/two", &bravo)] {
        let hits = reader.hits(&["koala", "--machine", "sync", "--cwd", directory]);
        assert_eq!(hits, [expected.clone()], "{directory}");
    }
}

#[test]
fn a_session_on_two_machines_is_not_mixed_or_guessed() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let [one, two] = namesakes(&depot, ["koala alpha", "koala bravo"]);
    let solo = Machine::new(&depot, "solo", "push", REDACTED);
    solo.say("alone", 1, "koala charlie");
    solo.push();
    let search = ["search", "alpha", "--machine", "sync", "--format", "jsonl"];
    let hit = reader.run(&search).remove(0);
    let text = |name: &str| hit[name].as_str().unwrap();
    let (record, path) = (text("record_id"), text("source_path"));
    let on =
        |machine: &str, args: &[&str]| reader.try_output(&[args, &["--machine", machine]].concat());

    let reads: [&[&str]; 7] = [
        &["session", "twin"],
        &["session", "twin", "--source-path", path],
        &["session", "twin", "--full"],
        &["session", "twin", "--full", "--limit", "5", "--page-info"],
        &["show", "--record-id", record],
        &["context", "--record-id", record],
        &["transfer", "twin", "--to", "claude", "--dry-run"],
    ];
    for read in reads {
        let refused = on("sync", read).unwrap_err();
        assert!(
            refused.contains("is on several machines"),
            "{read:?}: {refused}"
        );
        for machine in [&one, &two] {
            assert!(refused.contains(&machine.id()), "{read:?}: {refused}");
        }
    }
    // A hit names its machine, so following one is never refused.
    assert_eq!(text("machine"), one.id());
    for read in &reads[..6] {
        let found = on(text("machine"), read).unwrap();
        assert!(found.contains("koala alpha"), "{read:?}: {found}");
        assert!(!found.contains("koala bravo"), "{read:?}: {found}");
    }
    let found = on("sync", &["session", "alone"]).unwrap();
    assert!(found.contains("koala charlie"), "{found}");

    // The others in a batch are still read.
    let mut batch = reader
        .command(&["session", "batch"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut requests = batch.stdin.take().unwrap();
    for session in ["twin", "alone"] {
        let request = json!({ "machine": "sync", "session_id": session, "limit": 5 });
        writeln!(requests, "{request}").unwrap();
    }
    drop(requests);
    let output = String::from_utf8(batch.wait_with_output().unwrap().stdout).unwrap();
    assert!(output.contains("is on several machines"), "{output}");
    assert!(output.contains("koala charlie"), "{output}");
    assert!(!output.contains("koala alpha"), "{output}");
}

#[test]
fn activity_is_counted_on_the_machine_it_happened_on() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let _machines = namesakes(&depot, ["an echidna and a brolga", "a second brolga"]);
    // (sessions counted, sessions charted, tokens charted)
    let seen = |query: &str| {
        let filters = ["--query", query];
        (
            reader.count(&filters),
            reader.charted("sessions", &filters),
            reader.charted("tokens", &filters),
        )
    };
    assert_eq!(seen("echidna"), (json!(1), 1, 100));
    assert_eq!(seen("brolga"), (json!(2), 2, 1100));
    assert_eq!(seen("second"), (json!(1), 1, 1000));
    assert_eq!(seen("cassowary"), (json!(0), 0, 0));
}

#[test]
fn memories_and_sql_are_not_asked_of_synced_machines() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.say("chi", 1, "a lyrebird elsewhere");
    author.push();
    // Everything else still includes them, without complaining about what they do not have.
    let everything = [
        "search",
        "lyrebird",
        "--content",
        "all",
        "--format",
        "jsonl",
    ];
    let output = reader.command(&everything).output().unwrap();
    let (found, warnings) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(found.contains("a lyrebird elsewhere"), "{found}{warnings}");
    assert!(!warnings.contains("unavailable"), "{warnings}");
    let only = [&everything[..], &["--machine", "sync"]].concat();
    assert_eq!(reader.run(&only).len(), 1);

    // An unreachable depot proves that nothing is requested from it.
    let config = fs::read_to_string(reader.root.join("config.toml")).unwrap();
    let unreachable = config.replace(&depot.url, "http://127.0.0.1:1");
    fs::write(reader.root.join("config.toml"), unreachable).unwrap();
    assert!(
        reader
            .try_run(&["search", "lyrebird", "--machine", "sync"])
            .is_err()
    );
    let memories = ["search", "lyrebird", "--content", "memories"];
    assert!(
        reader
            .run(&[&memories[..], &["--format", "jsonl"]].concat())
            .is_empty()
    );
    let refused = reader
        .try_run(&[&memories[..], &["--machine", "sync"]].concat())
        .unwrap_err();
    assert!(
        refused.contains("'sync' does not support memories"),
        "{refused}"
    );

    // Needs a DuckDB library, which not every machine that runs the tests has.
    let sql = |machine: &[&str]| reader.try_output(&[&["sql", "select 1"], machine].concat());
    match sql(&[]) {
        Err(error) if error.contains("DuckDB shared library") => {}
        result => {
            result.unwrap();
            let refused = sql(&["--machine", "sync"]).unwrap_err();
            assert!(refused.contains("'sync' does not support SQL"), "{refused}");
        }
    }
}

#[test]
fn a_moved_session_is_found_under_its_new_project_only() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "full", REDACTED);
    let usage = format!("token_usage = true\n{REDACTED}");
    let author = Machine::new(&depot, "author", "push", &usage);
    author.say("psi", 1, "the wombat that moves");
    author.reply("psi", 2, "moving", 90);
    author.say("omega", 1, "the wombat that stays");
    author.push();

    // (project, session) of every hit.
    let hits = |filters: &[&str]| {
        let search = ["search", "wombat", "--machine", "sync", "--format", "jsonl"];
        let mut hits: Vec<_> = reader
            .run(&[&search[..], filters].concat())
            .iter()
            .map(|hit| {
                let text = |name: &str| hit[name].as_str().unwrap().to_string();
                (text("project"), text("session_id"))
            })
            .collect();
        hits.sort();
        hits
    };
    let old = hits(&[])[0].0.clone();
    let stays = (old.clone(), "omega".to_string());
    assert_eq!(
        hits(&["--project", &old]),
        [stays.clone(), (old.clone(), "psi".into())]
    );

    let set_project = [
        "session",
        "set-project",
        "psi",
        "NewName",
        "--machine",
        "sync",
    ];
    reader.run(&set_project);
    let moved = ("NewName".to_string(), "psi".to_string());
    assert_eq!(hits(&["--project", "NewName"]), [moved.clone()]);
    assert_eq!(hits(&["--project", &old]), [stays.clone()]);
    assert_eq!(hits(&[]), [moved, stays]);

    let seen = |project: &str| {
        let filters = ["--project", project];
        let queried = [&filters[..], &["--query", "wombat"]].concat();
        (
            reader.count(&queried),
            reader.charted("sessions", &queried),
            reader.charted("tokens", &queried),
            reader.charted("tokens", &filters),
        )
    };
    assert_eq!(seen("NewName"), (json!(1), 1, 100, 100));
    assert_eq!(seen(&old), (json!(1), 1, 0, 0));
}

#[test]
fn session_lists_tags_and_usage_are_shared() {
    let depot = Depot::start();
    let usage = format!("token_usage = true\n{REDACTED}");
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", &usage);
    let secret = format!("ghp_{}", "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8");
    author.say("eta", 1, &format!("pademelon plan using {secret}"));
    author.reply("eta", 2, "the pademelon plan is ready", 700);
    author.say("theta", 1, "a different plan");
    author.push();
    author.output(&["session", "tag", "add", "eta", "marsupial"]);
    author.push();

    let both = [
        (author.id(), "eta".to_string()),
        (author.id(), "theta".to_string()),
    ];
    assert_eq!(reader.sessions(&[]), both);
    assert_eq!(reader.sessions(&["--tag", "marsupial"]), both[..1]);
    assert_eq!(
        reader
            .sessions(&["--cwd", "/srv/only-on-that-machine"])
            .len(),
        2
    );
    assert!(reader.sessions(&["--cwd", "/elsewhere"]).is_empty());
    let listed = reader.run(&["sessions", "--machine", &author.id(), "--format", "jsonl"]);
    assert!(
        !format!("{listed:?}").contains(&secret),
        "titles are redacted: {listed:?}"
    );
    assert!(
        listed.iter().all(|row| row.get("resume_cmd").is_none()),
        "{listed:?}"
    );
    let tagged = reader.hits(&["plan", "--machine", "sync", "--tag", "marsupial"]);
    assert_eq!(tagged.len(), 2, "{tagged:?}");

    let tokens = |machine: &str| {
        reader.run(&["usage", "--machine", machine, "--format", "json"])[0]["total_tokens"].clone()
    };
    assert_eq!(tokens(&author.id()), 710);
    let refused = reader
        .try_run(&["session", "tag", "add", "eta", "mine", "--machine", "sync"])
        .unwrap_err();
    assert!(refused.contains("`full` sync token"), "{refused}");
    // Costs were worked out on the other machine, from single requests.
    let report = |machine: &Machine, id: &str| {
        let mut report = machine
            .run(&["usage", "--machine", id, "--format", "json"])
            .remove(0);
        report["by_source"][0]["source"] = Value::Null;
        report["authority"] = Value::Null;
        report
    };
    let synced = report(&reader, &author.id());
    assert_eq!(synced, report(&author, "local"));
    assert!(synced["known_cost_usd"].as_f64().unwrap() > 0.0, "{synced}");
    author.reply("eta", 3, "and done", 90);
    assert_eq!(author.push()["writes"], 2, "one blob and one head");
    assert_eq!(tokens(&author.id()), 810);
    assert_eq!(author.push()["writes"], 0);

    assert_eq!(
        (reader.count(&[]), reader.count(&["--query", "pademelon"])),
        (json!(2), json!(1))
    );
    let charted = |metric: &str, query: &str| reader.charted(metric, &["--query", query]);
    assert_eq!((charted("sessions", ""), charted("tokens", "")), (2, 810));
    assert_eq!(
        (
            charted("sessions", "pademelon"),
            charted("tokens", "pademelon")
        ),
        (1, 810)
    );
    assert_eq!(charted("tokens", "different"), 0);

    author.run(&["sync", "remove", &author.name]);
    assert!(reader.sessions(&[]).is_empty());
}

#[test]
fn tags_and_projects_can_be_edited_from_any_trusted_machine() {
    let depot = Depot::start();
    let laptop = Machine::new(&depot, "laptop", "full", REDACTED);
    let desktop = Machine::new(&depot, "desktop", "full", REDACTED);
    laptop.say("rho", 1, "written on the laptop");
    desktop.say("sigma", 1, "written on the desktop");
    laptop.push();
    desktop.push();
    let own_tagged = |machine: &Machine, tag: &str| {
        let listed = ["sessions", "--machine", "local", "--tag", tag];
        machine
            .run(&[&listed[..], &["--format", "jsonl"]].concat())
            .len()
    };
    let project = |machine: &Machine, id: &str| {
        machine.run(&["session", "inspect", "rho", "--machine", id])[0]["project"].clone()
    };

    // Seen at once here, and on the other machine once both have pushed.
    let edit =
        |machine: &Machine, args: &[&str]| machine.run(&[&["session"], args].concat()).remove(0);
    let report = edit(
        &desktop,
        &["tag", "add", "rho", "urgent", "--machine", &laptop.id()],
    );
    assert_eq!(report["changed"], json!(["urgent"]));
    assert_eq!(report["machine"], laptop.id());
    assert_eq!(desktop.sessions(&["--tag", "urgent"]).len(), 1);
    assert_eq!(own_tagged(&laptop, "urgent"), 0);
    desktop.push();
    laptop.push();
    assert_eq!(own_tagged(&laptop, "urgent"), 1);

    // Removing it there does not bring it back from here.
    edit(&laptop, &["tag", "rm", "rho", "urgent"]);
    for machine in [&laptop, &desktop, &laptop, &desktop] {
        machine.push();
    }
    assert_eq!(own_tagged(&laptop, "urgent"), 0);
    assert!(desktop.sessions(&["--tag", "urgent"]).is_empty());

    // Both edit before either hears of the other: the later edit wins everywhere.
    edit(&laptop, &["set-project", "rho", "Earlier"]);
    std::thread::sleep(std::time::Duration::from_millis(5));
    edit(
        &desktop,
        &["set-project", "rho", "Later", "--machine", "sync"],
    );
    for machine in [&desktop, &laptop, &desktop] {
        machine.push();
    }
    assert_eq!(project(&laptop, "local"), "Later");
    assert_eq!(project(&desktop, "sync"), "Later");
    assert_eq!(laptop.push()["writes"], 0, "everyone agrees");
    assert_eq!(desktop.push()["writes"], 0, "everyone agrees");

    // An edit outlives the machine that made it, and a new machine gets it.
    edit(
        &laptop,
        &["tag", "add", "sigma", "kept", "--machine", "sync"],
    );
    laptop.push();
    desktop.push();
    laptop.run(&["sync", "remove", &laptop.name]);
    let replacement = Machine::new(&depot, "replacement", "full", REDACTED);
    replacement.say("tau", 1, "written on the replacement");
    replacement.push();
    let kept = [(desktop.id(), "sigma".to_string())];
    assert_eq!(replacement.sessions(&["--tag", "kept"]), kept);
    let tags = replacement.run(&["session", "tag", "ls"]);
    assert_eq!(tags, [json!({ "tag": "kept", "session_count": 1 })]);
}

#[test]
fn a_sandbox_can_only_edit_its_own_sessions() {
    let depot = Depot::start();
    let laptop = Machine::new(&depot, "laptop", "full", REDACTED);
    let desktop = Machine::new(&depot, "desktop", "full", REDACTED);
    let sandbox = Machine::new(&depot, "sandbox", "push", REDACTED);
    desktop.say("upsilon", 1, "written on the desktop");
    desktop.push();
    // The sandbox pretends to have the desktop's session.
    sandbox.say("upsilon", 1, "a forgery");
    sandbox.say("phi", 1, "written in the sandbox");
    sandbox.push();
    let secret = format!("ghp_{}", "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8");
    for session in ["upsilon", "phi"] {
        sandbox.run(&["session", "tag", "add", session, "boxed"]);
        sandbox.run(&["session", "set-project", session, &secret]);
    }
    sandbox.push();
    assert_eq!(
        laptop.sessions(&["--tag", "boxed"]),
        [(sandbox.id(), "phi".to_string())]
    );
    let listed = laptop.run(&["sessions", "--machine", "sync", "--format", "jsonl"]);
    assert!(!format!("{listed:?}").contains("ghp_"), "{listed:?}");
    laptop.push();
    desktop.push();
    assert!(desktop.run(&["session", "tag", "ls"]).is_empty());
    // A machine that gets a token to edit everything is believed from then on.
    let config = fs::read_to_string(sandbox.root.join("config.toml")).unwrap();
    let old = config
        .lines()
        .find(|line| line.starts_with("token ="))
        .unwrap();
    let new = format!("token = {:?}", depot.token(&sandbox.name, "full"));
    fs::write(sandbox.root.join("config.toml"), config.replace(old, &new)).unwrap();
    assert_eq!(sandbox.push()["writes"], 1);
    desktop.push();
    let tags = desktop.run(&["session", "tag", "ls"]);
    assert_eq!(tags, [json!({ "tag": "boxed", "session_count": 2 })]);
}

#[test]
fn readers_agree_on_tags_whatever_they_saw_before() {
    let depot = Depot::start();
    let author = Machine::new(&depot, "author", "push", REDACTED);
    let copy = Machine::new(&depot, "copy", "push", REDACTED);
    let laptop = Machine::new(&depot, "laptop", "full", REDACTED);
    let warm = Machine::new(&depot, "warm", "read", REDACTED);
    author.say("chi", 1, "written by the author");
    author.push();
    author.run(&["session", "tag", "add", "chi", "boxed"]);
    author.push();
    let of = |machine: &Machine| (machine.id(), "chi".to_string());
    let check = |tag: &str, expected: &[(String, String)]| {
        let fresh = Machine::new(&depot, "fresh", "read", REDACTED);
        for reader in [&warm, &fresh] {
            assert_eq!(reader.sessions(&["--tag", tag]), expected, "{tag}");
            // Asking for one machine does not change which tags count.
            let listed = ["sessions", "--machine", &author.id(), "--tag", tag];
            let listed = reader.run(&[&listed[..], &["--format", "jsonl"]].concat());
            assert_eq!(listed.len(), usize::from(!expected.is_empty()), "{tag}");
        }
    };
    check("boxed", &[of(&author)]);

    // Once another machine has the session, it may not be the author's to tag.
    copy.say("chi", 1, "the same session elsewhere");
    copy.push();
    check("boxed", &[]);

    // A trusted machine's tag stays, whoever has the session.
    laptop.push();
    let tag = ["session", "tag", "add", "chi", "kept", "--machine"];
    laptop.run(&[&tag[..], &[&author.id()]].concat());
    laptop.push();
    let mut both = [of(&author), of(&copy)];
    both.sort();
    check("kept", &both);
    check("boxed", &[]);

    copy.run(&["sync", "remove", &copy.name]);
    check("kept", &[of(&author)]);
    check("boxed", &[of(&author)]);
}

#[test]
fn a_session_two_machines_share_survives_the_removal_of_either() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let home = Arc::new(tempfile::tempdir().unwrap());
    let machines =
        ["one", "two"].map(|name| Machine::at(home.clone(), &depot, name, "push", REDACTED));
    machines[0].say("copied", 1, "a cuscus on both machines");
    machines.iter().for_each(|machine| drop(machine.push()));

    let mut found: Vec<_> = reader
        .hits(&["cuscus", "--machine", "sync"])
        .into_iter()
        .map(|(machine, _)| machine)
        .collect();
    found.sort();
    let mut both = machines.each_ref().map(Machine::id);
    both.sort();
    assert_eq!(found, both);
    let copies = both.map(|machine| (machine, "copied".to_string()));
    assert_eq!(
        reader.sessions(&[]),
        copies,
        "each machine's copy is listed"
    );
    machines[0].run(&["sync", "remove", &machines[0].name]);
    assert_eq!(reader.sessions(&[]), [(machines[1].id(), "copied".into())]);
}

#[test]
fn usage_adds_up_when_machines_use_the_same_paths() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let usage = format!("token_usage = true\n{REDACTED}");
    let home = Arc::new(tempfile::tempdir().unwrap());
    let [one, two] =
        ["one", "two"].map(|name| Machine::at(home.clone(), &depot, name, "push", &usage));
    one.say("nu", 1, "the same file");
    one.reply("nu", 2, "on one machine", 100);
    one.push();
    let transcript = home.path().join(".claude/projects/-tmp-sync/nu.jsonl");
    fs::remove_file(transcript).unwrap();
    two.say("nu", 1, "but different contents");
    two.reply("nu", 2, "on the other", 1000);
    two.push();
    let tokens = |machine: &str| {
        reader.run(&["usage", "--machine", machine, "--format", "json"])[0]["total_tokens"].clone()
    };
    assert_eq!(
        (tokens(&one.id()), tokens(&two.id())),
        (json!(110), json!(1010))
    );
    assert_eq!(tokens("sync"), 1120);
}

#[test]
fn corrected_usage_replaces_what_was_published() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.say("upsilon", 1, "how much was it");
    author.reply("upsilon", 2, "that much", 700);
    author.push();
    // By itself, so that it is not sent again just because files stored with it changed.
    author.configure(|config| format!("token_usage = true\n{config}"));
    author.push();
    let report = |machine: &Machine, id: &str| {
        let report = machine
            .run(&["usage", "--machine", id, "--format", "json"])
            .remove(0);
        ["total_tokens", "known_cost_usd"].map(|name| report[name].clone())
    };
    let before = report(&reader, &author.id());
    assert_eq!(before[0], 710);
    // Seven more tokens in and one less out, which weighted sums once took for the same.
    let transcript = author
        .home
        .path()
        .join(".claude/projects/-tmp-sync/upsilon.jsonl");
    let corrected = fs::read_to_string(&transcript)
        .unwrap()
        .replace("\"input_tokens\":10", "\"input_tokens\":17")
        .replace("\"output_tokens\":700", "\"output_tokens\":699");
    fs::write(&transcript, corrected).unwrap();
    author.push();
    let after = report(&reader, &author.id());
    assert_eq!(after[0], 716);
    assert_ne!(after[1], before[1]);
    assert_eq!(after, report(&author, "local"));
    assert_eq!(author.push()["writes"], 0);
}

#[test]
fn background_pushes_measure_usage_hourly_even_if_there_is_none() {
    let depot = Depot::start();
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.say("phi", 1, "nothing measured yet");
    author.push();
    author.configure(|config| format!("token_usage = true\n{config}"));
    let background = || author.run(&["sync", "push", "--no-index"]).remove(0);
    assert_eq!(background()["writes"], 0, "measured, but found nothing");
    author.reply("phi", 2, "some usage", 700);
    assert_eq!(background()["writes"], 0, "not measured again so soon");
    assert_eq!(author.push()["writes"], 2, "unless someone is waiting");
}

#[test]
fn a_machine_whose_head_outlived_a_merge_is_not_merged_again() {
    let depot = Depot::start();
    let Some((_, data)) = &depot.server else {
        return; // The failure is made by restoring the depot's files.
    };
    let laptop = Machine::new(&depot, "laptop", "full", REDACTED);
    let sandbox = |session: &str| {
        let sandbox = Machine::new(&depot, "box", "push", REDACTED);
        sandbox.say(session, 1, &format!("a quoll in {session}"));
        sandbox.push();
        sandbox
    };
    let (first, _second) = (sandbox("chi"), sandbox("psi"));
    let fold = |least: &str| {
        let args = ["sync", "fold", "--idle-minutes", "0", "--min-machines"];
        laptop.run(&[&args[..], &[least]].concat()).remove(0)
    };
    let heads = data.path().join("heads").join(&first.name);
    let [head, mark] = [1, 2].map(|generation| heads.join(format!("{generation:020}")));
    let published = fs::read(&head).unwrap();
    assert_eq!(fold("2")["folded"], 2);
    assert!(!head.exists() && mark.exists());
    let deletion_failed = || {
        fs::write(&head, &published).unwrap();
        fs::remove_file(&mark).unwrap();
    };
    deletion_failed();
    assert_eq!(laptop.find("quoll").len(), 2);
    let report = fold("1");
    assert_eq!(
        (&report["folded"], &report["writes"]),
        (&json!(0), &json!(0))
    );
    assert!(!head.exists() && mark.exists(), "deleted after all");

    deletion_failed();
    let _third = sandbox("omega");
    assert_eq!(fold("1")["folded"], 1);
    assert!(!head.exists() && mark.exists(), "deleted after all");
    assert_eq!(laptop.find("quoll").len(), 3);
    assert_eq!(laptop.sessions(&[]).len(), 3);
}

#[test]
fn merging_sandboxes_changes_nothing_a_search_can_see() {
    let depot = Depot::start();
    let laptop = Machine::new(&depot, "laptop", "full", REDACTED);
    let sandboxes: Vec<_> = (0..5)
        .map(|number| {
            let sandbox = Machine::new(&depot, "box", "push", REDACTED);
            let session = format!("s{number}");
            for turn in 1..=number + 1 {
                sandbox.say(
                    &session,
                    turn,
                    &format!("bandicoot {}note {turn} of {number}", "very ".repeat(turn)),
                );
            }
            sandbox.push();
            sandbox.run(&["session", "tag", "add", &session, "boxed"]);
            sandbox.push();
            sandbox
        })
        .collect();
    let see = || {
        let mut hits = laptop.run(&[
            "search",
            "bandicoot",
            "--machine",
            "sync",
            "--format",
            "jsonl",
        ]);
        hits.sort_by_key(|hit| (hit["machine"].to_string(), hit["record_id"].to_string()));
        let tagged = laptop.sessions(&["--tag", "boxed"]);
        assert_eq!(tagged, laptop.sessions(&[]));
        (hits, tagged)
    };
    let fold = |least: &str| {
        laptop
            .run(&[
                "sync",
                "fold",
                "--min-machines",
                least,
                "--idle-minutes",
                "0",
            ])
            .remove(0)
    };
    let merged = || {
        let status = laptop.run(&["sync", "status", "--format", "jsonl"]);
        status.iter().filter(|row| row["merged"] == true).count()
    };
    let before = see();
    assert_eq!(before.0.len(), 15);
    let refused = sandboxes[0]
        .try_run(&["sync", "fold", "--min-machines", "1"])
        .unwrap_err();
    assert!(refused.contains("cannot read history"), "{refused}");
    assert_eq!(fold("6")["folded"], 0, "too few to be worth it");
    assert_eq!(fold("5")["folded"], 5);
    assert_eq!(merged(), 5);
    assert!(see() == before, "merging changed the results");
    assert_eq!(fold("1")["writes"], 0, "nothing left to merge");

    // One comes back, one goes away.
    sandboxes[1].say("s1", 9, "bandicoot again");
    sandboxes[1].push();
    laptop.run(&["sync", "remove", &sandboxes[2].name]);
    assert_eq!(merged(), 3);
    let changed = see();
    assert_eq!(changed.0.len(), 15 + 1 - 3);
    assert_eq!(changed.1.len(), 4);
    let only = laptop.hits(&["bandicoot", "--machine", &sandboxes[3].id()]);
    assert_eq!(only.len(), 4);
    assert!(
        only.iter()
            .all(|(machine, _)| *machine == sandboxes[3].id())
    );

    // Merging again picks both changes up, and drops the removed records for good.
    assert_eq!(fold("1")["folded"], 1);
    assert_eq!(merged(), 4);
    // Until then the removed records still counted towards how rare each word is.
    let unscored = |(mut hits, sessions): (Vec<Value>, Vec<_>)| {
        for hit in &mut hits {
            hit["score"] = Value::Null;
        }
        (hits, sessions)
    };
    assert!(
        unscored(see()) == unscored(changed),
        "merging changed the results"
    );
    let session = laptop.run(&[
        "session",
        "s1",
        "--machine",
        &sandboxes[1].id(),
        "--format",
        "jsonl",
    ]);
    assert!(
        session
            .iter()
            .any(|row| row.to_string().contains("bandicoot again"))
    );
}

#[test]
fn machines_that_compress_records_differently_share_one_index() {
    let depot = Depot::start();
    let laptop = Machine::new(&depot, "laptop", "full", REDACTED);
    let boxes: Vec<_> = (0..2)
        .map(|number| {
            let machine = Machine::new(&depot, "box", "push", REDACTED);
            let session = format!("s{number}");
            machine.say(&session, 1, "bandicoot");
            machine.output(&["index"]);
            if number == 1 {
                // Only affects what is written from now on.
                let mut generations = fs::read_dir(machine.root.join("index/generations")).unwrap();
                let path = generations
                    .next()
                    .unwrap()
                    .unwrap()
                    .path()
                    .join("meta.json");
                assert!(generations.next().is_none());
                let mut meta: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
                meta["index_settings"]["docstore_compression"] = "lz4".into();
                fs::write(&path, meta.to_string()).unwrap();
            }
            machine.say(
                &session,
                2,
                &format!("bandicoot {}", "very ".repeat(number)),
            );
            let suggests_recompression = || {
                let push = machine.command(&["sync", "push"]).output().unwrap();
                assert!(push.status.success());
                String::from_utf8_lossy(&push.stderr).contains("--recompress")
            };
            assert_eq!(suggests_recompression(), number == 1);
            assert!(!suggests_recompression(), "only before the first upload");
            machine
        })
        .collect();
    let see = || {
        let mut hits = laptop.run(&[
            "search",
            "bandicoot",
            "--machine",
            "sync",
            "--format",
            "jsonl",
        ]);
        hits.sort_by_key(|hit| (hit["machine"].to_string(), hit["record_id"].to_string()));
        hits
    };
    let before = see();
    assert_eq!(before.len(), 4);
    let folded = laptop.run(&["sync", "fold", "--min-machines", "2", "--idle-minutes", "0"]);
    assert_eq!(folded[0]["folded"], boxes.len());
    assert!(see() == before, "merging changed the results");
}

#[test]
fn a_synced_session_can_be_continued_here() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.say("iota", 1, "why does the kultarr test hang");
    author.reply("iota", 2, "it waits for a lock", 5);
    author.push();
    // The other machine's directory does not exist here, so the session continues in this one.
    let output = reader.output(&[
        "transfer",
        "iota",
        "--machine",
        &author.id(),
        "--to",
        "claude",
    ]);
    let generated = output
        .lines()
        .find_map(|line| line.strip_prefix("generated: "))
        .unwrap_or_else(|| panic!("no transcript in {output}"));
    let transcript = fs::read_to_string(generated).unwrap();
    assert!(
        transcript.contains("why does the kultarr test hang"),
        "{transcript}"
    );
    assert!(transcript.contains("it waits for a lock"), "{transcript}");
    assert!(
        !transcript.contains("/srv/only-on-that-machine"),
        "{transcript}"
    );
}

/// An embedding server that knows two topics.
fn embedding_server() -> String {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let url = format!("http://{}/v1", server.server_addr());
    std::thread::spawn(move || {
        for mut request in server.incoming_requests() {
            let mut body = String::new();
            request.as_reader().read_to_string(&mut body).unwrap();
            let body: Value = serde_json::from_str(&body).unwrap();
            let inputs = match &body["input"] {
                Value::Array(inputs) => inputs.clone(),
                input => vec![input.clone()],
            };
            let data: Vec<_> = inputs
                .iter()
                .enumerate()
                .map(|(index, input)| {
                    let text = input.as_str().unwrap();
                    let about = |words: &[&str]| words.iter().any(|word| text.contains(word));
                    let embedding = [
                        if about(&["database", "postgres"]) {
                            1.0
                        } else {
                            0.1
                        },
                        if about(&["colour", "palette"]) {
                            1.0
                        } else {
                            0.1
                        },
                        0.2,
                    ];
                    json!({ "index": index, "embedding": embedding })
                })
                .collect();
            let response = json!({ "data": data, "model": body["model"] }).to_string();
            let _ = request.respond(tiny_http::Response::from_string(response));
        }
    });
    url
}

#[test]
fn searches_by_meaning_cover_other_machines() {
    let depot = Depot::start();
    let model = format!(
        "embeddings = \"remote\"\nmodel = \"topics\"\nembedding_base_url = {:?}\n{REDACTED}",
        embedding_server()
    );
    let reader = Machine::new(&depot, "reader", "full", &model);
    let [one, two] = ["one", "two"].map(|name| Machine::new(&depot, name, "push", &model));
    // Both records have the same number, on different machines.
    one.say("kappa", 1, "tuning the postgres pool");
    two.say("lambda", 1, "choosing a palette for the chart");
    for machine in [&one, &two] {
        machine.push();
        machine.output(&["index", "embed"]);
        machine.push();
        assert_eq!(machine.push()["writes"], 0);
    }
    let check = || {
        for mode in ["--semantic", "--hybrid"] {
            let hits = reader.hits(&["database", mode, "--machine", "sync"]);
            assert_eq!(
                hits[0],
                (one.id(), "tuning the postgres pool".into()),
                "{mode}"
            );
            let hits = reader.hits(&["colour", mode, "--machine", "sync"]);
            assert_eq!(hits[0].0, two.id(), "{mode}");
        }
        let only = reader.hits(&["database", "--semantic", "--machine", &two.id()]);
        assert!(only.iter().all(|(machine, _)| *machine == two.id()));
    };
    check();
    reader.run(&["sync", "fold", "--min-machines", "2", "--idle-minutes", "0"]);
    check();
}

#[test]
fn a_search_by_meaning_filters_each_machine_before_it_ranks() {
    let depot = Depot::start();
    let model = format!(
        "embeddings = \"remote\"\nmodel = \"topics\"\nembedding_base_url = {:?}\n{REDACTED}",
        embedding_server()
    );
    let reader = Machine::new(&depot, "reader", "read", &model);
    let said = [
        "tuning the postgres pool",
        "choosing a palette for the chart",
    ];
    let [one, two] = namesakes_with(&depot, said, &model, |machine| {
        machine.output(&["index", "embed"]);
    });
    // The session of the same name in the other directory is nearer, and must not take the place.
    for mode in ["--semantic", "--hybrid"] {
        for (directory, machine, text) in [("/srv/one", &one, said[0]), ("/srv/two", &two, said[1])]
        {
            let filters = ["--cwd", directory, "--role", "user", "--limit", "1"];
            let search = [&["database", mode, "--machine", "sync"][..], &filters].concat();
            assert_eq!(
                reader.hits(&search),
                [(machine.id(), text.to_string())],
                "{search:?}"
            );
        }
    }
}

#[test]
fn a_search_by_meaning_finds_what_its_filters_leave_and_downloads_it_once() {
    let depot = Depot::start();
    let model = format!(
        "embeddings = \"remote\"\nmodel = \"topics\"\nembedding_base_url = {:?}\n{REDACTED}",
        embedding_server()
    );
    let proxy = Proxy::new(&depot, |_, _| None);
    let reader = Machine::new(&depot, "reader", "read", &model);
    reader.configure(|config| config.replace(&depot.url, &proxy.url));
    let author = Machine::new(&depot, "author", "push", &model);
    // More records than any fixed number of candidates are nearer than the one asked for.
    for number in 0..2100 {
        author.record(
            "omicron",
            json!({
                "type": "user",
                "uuid": format!("omicron-{number}"),
                "parentUuid": Value::Null,
                "sessionId": "omicron",
                "isSidechain": false,
                "cwd": "/srv/only-on-that-machine",
                "timestamp": format!("2026-07-26T17:{:02}:{:02}Z", number / 60, number % 60),
                "message": { "content": format!("postgres note {number}") }
            }),
        );
    }
    author.reply("pi", 2, "choosing a palette", 5);
    author.output(&["index"]);
    author.output(&["index", "embed"]);
    author.push();
    let search = ["database", "--semantic", "--machine", "sync"];
    let assistant = [&search[..], &["--role", "assistant"]].concat();
    let expected = [(author.id(), "choosing a palette".to_string())];
    let measure = |args: &[&str]| {
        *proxy.sent.lock().unwrap() = (0, 0);
        let hits = reader.hits(args);
        (hits, *proxy.sent.lock().unwrap())
    };
    let (_, first) = measure(&search);
    let (_, repeated) = measure(&search);
    eprintln!("(blob, other) bytes: first {first:?}, repeated {repeated:?}");
    let (found, _) = measure(&assistant);
    assert_eq!((found, repeated.0), (expected.to_vec(), 0));
    assert!(first.0 > 2100 * 3, "{first:?}");
}

#[test]
fn searches_download_little_and_find_what_the_author_finds() {
    let depot = Depot::start();
    let proxy = Proxy::new(&depot, |_, _| None);
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    reader.configure(|config| config.replace(&depot.url, &proxy.url));
    let author = Machine::new(&depot, "author", "push", REDACTED);
    // Enough different text that the index is not small enough to be fetched whole.
    let mut random: u64 = 1;
    let mut noise = |words: usize| -> String {
        (0..words)
            .map(|_| {
                random = random
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                format!(" {:x}", random >> 24)
            })
            .collect()
    };
    for number in 0..1500 {
        // All of these are as good a match, and many are from the same second.
        let mut text = format!("note {number} on the quokka");
        text += &noise(150);
        if number % 100 == 0 {
            text += " numbat";
        }
        author.say(&format!("notes-{}", number / 50), number % 50, &text);
    }
    author.output(&["index"]);
    author.push();
    let search = |machine: &str, query: &str, limit: &str| {
        *proxy.sent.lock().unwrap() = (0, 0);
        let asked = if machine == "sync" { &reader } else { &author };
        let args = [query, "--machine", machine, "--limit", limit];
        let hits: Vec<String> = asked.hits(&args).into_iter().map(|hit| hit.1).collect();
        (hits, proxy.sent.lock().unwrap().0)
    };
    for (query, limit, found) in [
        ("numbat", "20", 15),
        ("quokka note", "20", 20),
        ("a note on the quokka", "20", 20),
        ("quokka numbat", "300", 300),
        ("note 700", "20", 20),
    ] {
        let (expected, _) = search("local", query, limit);
        assert_eq!(expected.len(), found, "{query}");
        let (hits, downloaded) = search("sync", query, limit);
        assert_eq!(hits, expected, "{query}");
        assert!(
            downloaded > 0 && downloaded < 1_500_000,
            "{query}: {downloaded}"
        );
        assert_eq!(search("sync", query, limit), (expected, 0), "{query}");
    }
}

#[test]
fn the_daemon_publishes_by_itself() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.say("mu", 1, "a mulgara nobody pushed");
    let mut daemon = author
        .command(&[
            "daemon",
            "run",
            "--watch-mode",
            "poll",
            "--poll-interval",
            "1",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let found = loop {
        let found = reader.find("mulgara").len();
        if found > 0 || std::time::Instant::now() > deadline {
            break found;
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    };
    let _ = daemon.kill();
    let _ = daemon.wait();
    assert_eq!(found, 1);
}

#[cfg(unix)]
#[test]
fn the_daemon_uploads_when_things_go_quiet_and_when_it_stops() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    let config = author.root.join("config.toml");
    let mut settings = fs::read_to_string(&config).unwrap();
    settings.push_str("flush_interval = \"1h\"\nflush_idle = \"10s\"\nflush_on_shutdown = true\n");
    fs::write(&config, settings).unwrap();
    author.say("mu", 1, "a mulgara from before");
    let mut daemon = author
        .command(&["daemon", "run", "--watch-mode", "poll"])
        .args(["--poll-interval", "1"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let appears = |machine: &Machine, place: &str, query: &str| {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let search = ["search", query, "--machine", place, "--format", "jsonl"];
        while machine.run(&search).is_empty() {
            if std::time::Instant::now() > deadline {
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        true
    };
    let at_start = appears(&reader, "sync", "mulgara");
    author.say("mu", 2, "a bilby long before the hour is over");
    let when_quiet = appears(&reader, "sync", "bilby");
    author.say("mu", 3, "a quokka just before the end");
    let indexed = appears(&author, "local", "quokka");
    let stopped = Command::new("kill")
        .arg(daemon.id().to_string())
        .status()
        .unwrap();
    let exit = daemon.wait().unwrap();
    assert!(at_start && when_quiet && indexed);
    assert!(stopped.success() && exit.success(), "{exit}");
    assert_eq!(reader.find("quokka").len(), 1);
}

/// A sandbox is often stopped right after the last message.
#[cfg(unix)]
#[test]
fn the_daemon_indexes_what_is_left_before_it_stops() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author
        .configure(|config| format!("{config}flush_interval = \"1h\"\nflush_on_shutdown = true\n"));
    author.say("mu", 1, "a mulgara from before");
    // It would not look again by itself during this test.
    let mut daemon = author
        .command(&["daemon", "run", "--watch-mode", "poll"])
        .args(["--poll-interval", "3600"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while reader.find("mulgara").is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    author.say("mu", 2, "a quokka at the very end");
    let stopped = Command::new("kill")
        .arg(daemon.id().to_string())
        .status()
        .unwrap();
    assert!(stopped.success() && daemon.wait().unwrap().success());
    assert_eq!(reader.find("quokka").len(), 1);
}

#[cfg(unix)]
#[test]
fn the_daemon_uploads_new_tags_when_it_stops() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author
        .configure(|config| format!("{config}flush_interval = \"1h\"\nflush_on_shutdown = true\n"));
    author.say("mu", 1, "a mulgara from before");
    let mut daemon = author
        .command(&["daemon", "run", "--watch-mode", "poll"])
        .args(["--poll-interval", "1"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while reader.find("mulgara").is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    author.output(&["session", "tag", "add", "mu", "late"]);
    let stopped = Command::new("kill")
        .arg(daemon.id().to_string())
        .status()
        .unwrap();
    assert!(stopped.success() && daemon.wait().unwrap().success());
    assert_eq!(reader.sessions(&["--tag", "late"]).len(), 1);
}

fn contains(directory: &Path, needle: &[u8]) -> bool {
    fs::read_dir(directory).unwrap().flatten().any(|entry| {
        let path = entry.path();
        if path.is_dir() {
            contains(&path, needle)
        } else {
            fs::read(&path)
                .unwrap()
                .windows(needle.len())
                .any(|window| window == needle)
        }
    })
}

/// Everything the files of a depot say, compressed or not: the files themselves, every zstd
/// frame in them, and every dictionary entry and stored record of the indexes.
fn everything_in(data: &Path) -> Vec<u8> {
    let mut blobs = std::collections::HashMap::new();
    let mut said = Vec::new();
    let folders = |path: PathBuf| {
        let entries = fs::read_dir(path).into_iter().flatten();
        let mut paths: Vec<_> = entries.map(|entry| entry.unwrap().path()).collect();
        paths.sort();
        paths
    };
    for machine in folders(data.join("blobs")) {
        for blob in folders(machine.clone()) {
            let parts = folders(blob.clone()).into_iter();
            let bytes: Vec<u8> = parts.flat_map(|part| fs::read(part).unwrap()).collect();
            said.extend_from_slice(&bytes);
            said.push(b'\n');
            for at in 0..bytes.len().saturating_sub(4) {
                if bytes[at..at + 4] == [0x28, 0xB5, 0x2F, 0xFD]
                    && let Ok(frame) = zstd::stream::read::Decoder::with_buffer(&bytes[at..])
                {
                    let _ = std::io::Read::read_to_end(&mut frame.single_frame(), &mut said);
                    said.push(b'\n');
                }
            }
            blobs.insert(blob.file_name().unwrap().to_owned(), bytes);
        }
    }
    for machine in folders(data.join("heads")) {
        for head in folders(machine) {
            let head = fs::read(head).unwrap();
            said.extend_from_slice(&head);
            let head: Value = serde_json::from_slice(&head).unwrap();
            let index = tempfile::tempdir().unwrap();
            for (name, span) in head["files"].as_object().into_iter().flatten() {
                let number = |field: &str| span[field].as_u64().unwrap() as usize;
                let blob = &blobs[std::ffi::OsStr::new(span["blob"].as_str().unwrap())];
                let bytes = &blob[number("offset")..number("offset") + number("bytes")];
                fs::write(index.path().join(name), bytes).unwrap();
            }
            if head["files"]
                .as_object()
                .is_none_or(|files| files.is_empty())
            {
                continue;
            }
            fs::write(index.path().join("meta.json"), head["meta"].to_string()).unwrap();
            read_index(index.path(), &mut said);
        }
    }
    said
}

fn read_index(directory: &Path, said: &mut Vec<u8>) {
    use tantivy::{Document, TantivyDocument, index::SegmentReader};
    let index = tantivy::Index::open_in_dir(directory).unwrap();
    let schema = index.schema();
    for segment in index.searchable_segments().unwrap() {
        let segment = SegmentReader::open(&segment).unwrap();
        for (field, entry) in schema.fields() {
            if entry.is_indexed() {
                let terms = segment.inverted_index(field).unwrap();
                let mut terms = terms.terms().stream().unwrap();
                while terms.advance() {
                    said.extend_from_slice(terms.key());
                    said.push(b'\n');
                }
            }
            if entry.is_fast()
                && let Some(column) = segment.fast_fields().str(entry.name()).unwrap()
            {
                let mut terms = column.dictionary().stream().unwrap();
                while terms.advance() {
                    said.extend_from_slice(terms.key());
                    said.push(b'\n');
                }
            }
        }
        let store = segment.get_store_reader(1).unwrap();
        for document in store.iter::<TantivyDocument>(None) {
            said.extend_from_slice(document.unwrap().to_json(&schema).as_bytes());
            said.push(b'\n');
        }
    }
}

fn says(everything: &[u8], word: &str) -> bool {
    let wanted = word.to_lowercase().into_bytes();
    let mut windows = everything.windows(wanted.len());
    windows.any(|window| window.eq_ignore_ascii_case(&wanted))
}

/// What only sessions say that are to be held back.
const PRIVATE: [&str; 14] = [
    "private-folder",
    "private-name",
    "private-child",
    "private-parent",
    "private-nowhere",
    "acme-backend",
    "wallabyword",
    "wallabytitle",
    "wallabytag",
    "wallabyproject",
    "bettongword",
    "potorooword",
    "quollword",
    "dibblerword",
];

const EXCLUDE: &str = "exclude = [\"~/Code/acme-*\", \"*-Tools\"]";

/// An ordinary session, and one for each reason to hold a session back.
fn mixed_history(author: &Machine) {
    author.say("public-one", 1, "an ordinary numbat plan");
    author.reply("public-one", 2, "the numbat plan is ready", 700);
    let work = || author.folder("Code/acme-backend/.claude/worktrees/fix/src");
    author.say_in(work(), "private-folder", 1, json!("the wallabyword plan"));
    author.reply("private-folder", 2, "a wallabyword reply", 90);
    author.record(
        "private-folder",
        json!({"type": "custom-title", "sessionId": "private-folder", "customTitle": "Wallabytitle"}),
    );
    let open = || json!("/srv/only-on-that-machine");
    let tools = json!("/srv/secret-tools/src");
    author.say_in(tools, "private-name", 1, json!("the potorooword plan"));
    // One was forked from a session that is held back, the other had one forked from it.
    let fork = |id: &str, from: &str, directory: Value, text: &str| {
        author.record(
            id,
            json!({
                "type": "user", "uuid": format!("{id}-0"), "sessionId": id, "cwd": directory,
                "timestamp": "2026-07-26T17:00:00Z",
                "forkedFrom": {"sessionId": from, "messageUuid": format!("{id}-0")},
                "message": {"content": "the message it was forked at"}
            }),
        );
        author.say_in(directory, id, 1, json!(text));
    };
    fork(
        "private-child",
        "private-folder",
        open(),
        "the bettongword idea",
    );
    author.say("private-parent", 1, "the quollword idea");
    fork(
        "private-folder-2",
        "private-parent",
        work(),
        "more wallabyword",
    );
    author.say_in(
        Value::Null,
        "private-nowhere",
        1,
        json!("the dibblerword idea"),
    );
}

#[test]
fn nothing_of_a_held_back_session_reaches_the_depot() {
    let depot = Depot::start();
    let Some((_, data)) = &depot.server else {
        return; // Reads the depot's files.
    };
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let usage = format!("token_usage = true\n{REDACTED}");
    let author = Machine::new(&depot, "author", "push", &usage);
    author.exclude(EXCLUDE);
    mixed_history(&author);
    author.output(&["index"]);
    author.output(&["session", "tag", "add", "public-one", "marsupial"]);
    author.output(&["session", "tag", "add", "private-folder", "wallabytag"]);
    author.output(&["session", "set-project", "private-folder", "wallabyproject"]);
    let push = author.push();
    assert_eq!(push["segments"], 1, "{push}");

    let everything = everything_in(data.path());
    assert!(says(&everything, "numbat") && says(&everything, "marsupial"));
    for word in PRIVATE {
        assert!(!says(&everything, word), "{word}");
    }
    assert_eq!(reader.find("numbat").len(), 2);
    let public = [(author.id(), "public-one".to_string())];
    assert_eq!(reader.sessions(&[]), public);
    assert_eq!(reader.sessions(&["--tag", "marsupial"]), public);
    let used = reader.run(&["usage", "--machine", &author.id(), "--format", "json"]);
    assert_eq!(used[0]["total_tokens"], 710);

    assert_eq!(author.push()["writes"], 0);
    // The author still finds everything itself.
    let local = [
        "search",
        "wallabyword",
        "--machine",
        "local",
        "--format",
        "jsonl",
    ];
    assert_eq!(author.run(&local).len(), 3);
}

#[test]
fn sessions_without_a_folder_are_published_if_that_is_allowed() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    mixed_history(&author);
    author.exclude(EXCLUDE);
    author.push();
    assert!(reader.find("dibblerword").is_empty());
    author.exclude(&format!("{EXCLUDE}\nallow_unknown_folders = true"));
    author.push();
    assert_eq!(reader.find("dibblerword").len(), 1);
    assert_eq!(reader.find("numbat").len(), 2);
    assert_eq!(reader.sessions(&[]).len(), 2);
    if let Some((_, data)) = &depot.server {
        let everything = everything_in(data.path());
        let allowed = ["private-nowhere", "dibblerword"];
        for word in PRIVATE.iter().filter(|word| !allowed.contains(word)) {
            assert!(!says(&everything, word), "{word}");
        }
    }
}

#[test]
fn excluding_later_removes_what_was_published() {
    let depot = Depot::start();
    let Some((_, data)) = &depot.server else {
        return; // Reads the depot's files, and time passes by editing them.
    };
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let usage = format!("token_usage = true\n{REDACTED}");
    let author = Machine::new(&depot, "author", "push", &usage);
    mixed_history(&author);
    author.output(&["index"]);
    author.output(&["session", "tag", "add", "private-folder", "wallabytag"]);
    author.output(&["session", "set-project", "private-folder", "wallabyproject"]);
    author.push();
    // Nothing is held back yet. This also shows that the check would notice each of the words.
    let everything = everything_in(data.path());
    for word in PRIVATE {
        assert!(says(&everything, word), "{word}");
    }
    assert!(!author.root.join("sync/filtered").exists());
    assert_eq!(reader.find("wallabyword").len(), 3);

    author.exclude(EXCLUDE);
    author.push();
    for word in [
        "wallabyword",
        "bettongword",
        "potorooword",
        "quollword",
        "dibblerword",
    ] {
        assert!(reader.find(word).is_empty(), "{word}");
    }
    assert_eq!(reader.sessions(&[]).len(), 1);
    assert_eq!(reader.find("numbat").len(), 2);

    // The depot cleans up an hour later.
    let (_, mut head) = author.head(data.path());
    let earlier = |at: &mut Value| *at = json!(at.as_u64().unwrap() - 2 * 60 * 60 * 1000);
    earlier(&mut head["committed_at_ms"]);
    for entry in head["retired"].as_array_mut().unwrap() {
        earlier(&mut entry["at_ms"]);
    }
    let newest = format!(
        "heads/{}/{:020}",
        author.name,
        head["generation"].as_u64().unwrap()
    );
    fs::write(data.path().join(newest), head.to_string()).unwrap();
    assert_eq!(author.push()["writes"], 0);
    let everything = everything_in(data.path());
    assert!(says(&everything, "numbat"));
    for word in PRIVATE {
        assert!(!says(&everything, word), "{word}");
    }

    // Allowing them again publishes them again.
    author.exclude("");
    author.push();
    assert_eq!(reader.find("wallabyword").len(), 3);
    assert!(!author.root.join("sync/filtered").exists());
}

#[test]
fn a_copy_is_neither_written_nor_uploaded_twice() {
    let depot = Depot::start();
    let Some((_, data)) = &depot.server else {
        return; // Reads the depot's files.
    };
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.exclude(EXCLUDE);
    mixed_history(&author);
    for session in 0..40 {
        for turn in 1..20 {
            let text = format!("bilby note {session} {turn} {}", "padding ".repeat(20));
            author.say(&format!("public-many-{session}"), turn, &text);
        }
    }
    author.say("public-deleted", 1, "a kowari nobody wants to keep");
    author.say("public-rewritten", 1, "a mulgara before the rewrite");
    let first = author.push();
    let (segments, _) = author.head(data.path());
    let [copy] = &segments[..] else {
        panic!("{segments:?}")
    };
    // Only what the next push needs to know stays on disk.
    let kept = || {
        let filtered = fs::read_dir(author.root.join("sync/filtered")).unwrap();
        let folders = filtered.map(|entry| entry.unwrap().path());
        let folders = folders.filter(|folder| folder.is_dir());
        let files = folders.flat_map(|folder| fs::read_dir(folder).unwrap());
        let mut names: Vec<_> = files.map(|file| file.unwrap().file_name()).collect();
        names.sort();
        names
    };
    assert_eq!(kept(), ["findings", "version"]);

    // As if earlier pushes had been killed while they wrote a copy.
    let filtered = author.root.join("sync/filtered");
    let current = fs::read_dir(&filtered)
        .unwrap()
        .map(|entry| entry.unwrap().path());
    let current = current.filter(|path| path.is_dir()).last().unwrap();
    let abandoned = [current.join("copy"), filtered.join("0123abcd/copy")];
    for copy in &abandoned {
        fs::create_dir_all(copy).unwrap();
        fs::write(copy.join("half.store"), "half").unwrap();
    }
    author.say("public-new", 1, "a dunnart from later");
    let second = author.push();
    assert_eq!(reader.find("dunnart").len(), 1);
    assert!(abandoned.iter().all(|copy| !copy.exists()));
    let (segments, _) = author.head(data.path());
    assert!(
        segments.len() == 2 && segments.contains(copy),
        "{segments:?}"
    );
    let sent = |push: &Value| push["uploaded_bytes"].as_u64().unwrap();
    assert!(sent(&second) < sent(&first) / 2, "{first} {second}");

    // One session loses its records, another disappears altogether.
    let transcripts = author.home.path().join(".claude/projects/-tmp-sync");
    fs::write(transcripts.join("public-rewritten.jsonl"), "").unwrap();
    author.say(
        "public-rewritten",
        1,
        "a phascogale after the rewrite, which is longer",
    );
    fs::write(transcripts.join("public-deleted.jsonl"), "").unwrap();
    let other = json!({
        "type": "user", "uuid": "other-1", "sessionId": "public-other",
        "cwd": "/srv/only-on-that-machine", "timestamp": "2026-07-26T17:02:00Z",
        "message": {"content": "an antechinus in the transcript of the other one"}
    });
    author.record("public-deleted", other);
    author.push();
    assert_eq!(reader.find("phascogale").len(), 1);
    assert_eq!(reader.find("antechinus").len(), 1);
    assert!(reader.find("mulgara").is_empty() && reader.find("kowari").is_empty());
    let (segments, head) = author.head(data.path());
    assert!(segments.contains(copy), "{segments:?}");
    let files = head["files"].as_object().unwrap();
    let marks = files.keys().filter(|name| name.ends_with(".del"));
    let marks: Vec<_> = marks
        .filter(|name| name.starts_with(copy.as_str()))
        .collect();
    assert_eq!(marks.len(), 1, "{:?}", files.keys());
    assert_eq!(author.push()["writes"], 0);

    // A session of the copy moves to an excluded project.
    author.output(&["session", "set-project", "public-many-7", "secret-tools"]);
    author.push();
    assert_eq!(reader.count(&[]), json!(43));
    let (segments, _) = author.head(data.path());
    assert!(!segments.contains(copy), "{segments:?}");
    assert!(!says(
        &everything_in_newest(data.path(), &author),
        "bilby note 7 "
    ));
}

#[test]
fn allowing_sessions_later_adds_only_those() {
    let depot = Depot::start();
    let Some((_, data)) = &depot.server else {
        return; // Reads the depot's files.
    };
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.exclude(EXCLUDE);
    mixed_history(&author);
    for turn in 1..200 {
        let digest = Sha256::digest(turn.to_string());
        author.say("public-many", turn, &format!("bilby {digest:x} ").repeat(3));
    }
    let first = author.push();
    let segments = || author.head(data.path()).0;
    let [copy] = &segments()[..] else {
        panic!("{:?}", segments())
    };

    author.exclude("exclude = [\"~/Code/acme-*\"]");
    let second = author.push();
    assert_eq!(reader.find("potorooword").len(), 1);
    assert!(reader.find("wallabyword").is_empty());
    assert!(segments().len() == 2 && segments().contains(copy));
    let sent = |push: &Value| push["uploaded_bytes"].as_u64().unwrap();
    assert!(sent(&second) < sent(&first) / 2, "{first} {second}");
    assert_eq!(author.push()["writes"], 0);

    // Now others, and the first of them not any more.
    author.exclude("exclude = [\"*-tools\"]");
    author.push();
    assert_eq!(reader.find("wallabyword").len(), 3);
    assert!(reader.find("potorooword").is_empty());
    assert_eq!(segments().len(), 2);
    let everything = everything_in_newest(data.path(), &author);
    assert!(says(&everything, "wallabyword") && !says(&everything, "potorooword"));

    author.exclude(EXCLUDE);
    author.push();
    assert_eq!(segments().len(), 1);
    let everything = everything_in_newest(data.path(), &author);
    assert!(says(&everything, "bilby"));
    for word in PRIVATE {
        assert!(!says(&everything, word), "{word}");
    }
}

/// Leaves out what the depot keeps only for readers that are not done with it.
fn everything_in_newest(data: &Path, author: &Machine) -> Vec<u8> {
    let (_, head) = author.head(data);
    let copy = tempfile::tempdir().unwrap();
    let heads = copy.path().join("heads").join(&author.name);
    fs::create_dir_all(&heads).unwrap();
    let mut said = head.clone();
    said["retired"] = json!([]);
    fs::write(heads.join("1"), said.to_string()).unwrap();
    for blob in head["blobs"].as_object().unwrap().keys() {
        let path = Path::new("blobs").join(&author.name).join(blob);
        fs::create_dir_all(copy.path().join(&path)).unwrap();
        for part in fs::read_dir(data.join(&path)).unwrap() {
            let part = part.unwrap();
            fs::copy(part.path(), copy.path().join(&path).join(part.file_name())).unwrap();
        }
    }
    everything_in(copy.path())
}

#[test]
fn a_copy_is_written_again_for_another_depot() {
    let first = Depot::start();
    if first.server.is_none() {
        return; // There is only one external depot, and starting it again would wait forever.
    }
    let depots = [first, Depot::start()];
    let author = Machine::new(&depots[0], "author", "push", REDACTED);
    author.exclude(EXCLUDE);
    mixed_history(&author);
    author.push();
    author.configure(|config| config.replace(&depots[0].url, &depots[1].url));
    author.push();
    let reader = Machine::new(&depots[1], "reader", "read", REDACTED);
    assert_eq!(reader.find("numbat").len(), 2);
    assert!(reader.find("wallabyword").is_empty());
    let (_, data) = depots[1].server.as_ref().unwrap();
    let everything = everything_in(data.path());
    for word in PRIVATE {
        assert!(!says(&everything, word), "{word}");
    }
}

#[test]
fn a_session_missing_from_the_list_is_held_back() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.exclude("exclude = [\"nothing-like-this\"]");
    author.say("listed", 1, "a numbat in the list");
    author.say("forgotten", 1, "a numbat nobody listed");
    author.output(&["index"]);
    let list = rusqlite::Connection::open(author.root.join("state/analytics.sqlite")).unwrap();
    let delete = "delete from sessions where session_id = 'forgotten'";
    assert_eq!(list.execute(delete, []).unwrap(), 1);
    author.output(&["sync", "push", "--no-index"]);
    assert_eq!(reader.find("numbat"), ["a numbat in the list"]);
    let held = ["sync", "preview", "--no-index", "--list", "held"];
    let held = author.run(&held);
    assert_eq!(
        (&held[0]["session_id"], &held[0]["reason"]),
        (&json!("forgotten"), &json!("unknown"))
    );

    // Without the list nobody can tell, so nothing changes.
    list.execute("delete from meta where key = 'analytics_complete'", [])
        .unwrap();
    let refused = author.try_run(&["sync", "push", "--no-index"]).unwrap_err();
    assert!(refused.contains("session list is incomplete"), "{refused}");
    assert_eq!(reader.find("numbat").len(), 1);
}

#[test]
fn invalid_exclusions_stop_the_push() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.say("chi", 1, "a numbat that must wait");
    for (settings, complaint) in [
        ("exclude = [\"~/Code/[acme\"]", "invalid glob"),
        ("exclude = [\"memex\", \"\"]", "invalid glob"),
        ("exclude = \"memex\"", "invalid type"),
    ] {
        author.exclude(settings);
        for command in ["push", "preview"] {
            let refused = author.try_run(&["sync", command]).unwrap_err();
            assert!(refused.contains(complaint), "{settings}: {refused}");
        }
    }
    assert!(reader.find("numbat").is_empty());
}

#[test]
fn a_preview_says_what_would_be_held_back_and_why() {
    let depot = Depot::start();
    let author = Machine::new(&depot, "author", "push", REDACTED);
    mixed_history(&author);
    // Neither a depot nor a token.
    author.configure(|config| config.split("[sync]").next().unwrap().to_string() + "[sync]\n");
    let all = author.run(&["sync", "preview"]).remove(0);
    assert_eq!(all["published"], json!({"sessions": 7, "records": 9}));
    assert_eq!(all["held"], json!({"sessions": 0, "records": 0}));

    author.exclude(EXCLUDE);
    let counts = author.run(&["sync", "preview"]).remove(0);
    assert_eq!(
        counts,
        json!({
            "published": {"sessions": 1, "records": 2},
            "held": {"sessions": 6, "records": 7},
            "held_by_reason": {
                "folder": {"sessions": 3, "records": 4},
                "related": {"sessions": 2, "records": 2},
                "unknown": {"sessions": 1, "records": 1}
            }
        })
    );
    let listed = |which: &str| author.run(&["sync", "preview", "--list", which]);
    let published = listed("published");
    assert_eq!(published.len(), 1);
    assert_eq!(published[0]["session_id"], "public-one");
    assert_eq!(published[0]["directory"], "/srv/only-on-that-machine");
    let held = listed("held");
    let folder = held
        .iter()
        .find(|row| row["session_id"] == "private-folder");
    let folder = folder.unwrap();
    assert_eq!(
        (&folder["reason"], &folder["title"]),
        (&json!("folder"), &json!("Wallabytitle"))
    );
}

#[test]
fn embeddings_of_held_back_sessions_are_not_published() {
    let depot = Depot::start();
    let Some((_, data)) = &depot.server else {
        return; // Reads the depot's files.
    };
    let model = format!(
        "embeddings = \"remote\"\nmodel = \"topics\"\nembedding_base_url = {:?}\n{REDACTED}",
        embedding_server()
    );
    let reader = Machine::new(&depot, "reader", "read", &model);
    let author = Machine::new(&depot, "author", "push", &model);
    author.exclude(EXCLUDE);
    author.say("public-one", 1, "choosing a palette for the chart");
    let work = author.folder("Code/acme-backend");
    author.say_in(work, "private-folder", 1, json!("tuning the postgres pool"));
    author.push();
    author.output(&["index", "embed"]);
    author.push();
    let numbers = || -> Vec<u64> {
        let (_, head) = author.head(data.path());
        let span = &head["data"]["vectors/0"];
        let blob = data.path().join("blobs").join(&author.name);
        let blob = blob.join(span["blob"].as_str().unwrap()).join("00000000");
        let start = span["offset"].as_u64().unwrap() as usize;
        let bytes = fs::read(blob).unwrap();
        let (header, _) =
            postcard::take_from_bytes::<(Option<String>, usize, Vec<u64>)>(&bytes[start..])
                .unwrap();
        header.2
    };
    assert_eq!(numbers().len(), 1);
    let hits = reader.hits(&["database", "--semantic", "--machine", "sync"]);
    assert_eq!(
        hits,
        [(author.id(), "choosing a palette for the chart".into())]
    );
    assert_eq!(author.push()["writes"], 0);
    author.exclude("");
    author.push();
    assert_eq!(numbers().len(), 2);
}

#[test]
fn tags_of_other_machines_sessions_are_still_shared() {
    let depot = Depot::start();
    let sandbox = Machine::new(&depot, "sandbox", "push", REDACTED);
    let laptop = Machine::new(&depot, "laptop", "full", REDACTED);
    let desktop = Machine::new(&depot, "desktop", "full", REDACTED);
    laptop.exclude(EXCLUDE);
    sandbox.say("public-there", 1, "a numbat plan");
    sandbox.push();
    laptop.say("public-here", 1, "another numbat plan");
    let work = laptop.folder("Code/acme-backend");
    laptop.say_in(work, "private-folder", 1, json!("the wallabyword plan"));
    laptop.push();
    for tag in ["marsupial", "secret-tools"] {
        let tag = [
            "session",
            "tag",
            "add",
            "public-there",
            tag,
            "--machine",
            "sync",
        ];
        laptop.run(&tag);
    }
    laptop.output(&["session", "tag", "add", "private-folder", "wallabytag"]);
    laptop.push();
    let there = [(sandbox.id(), "public-there".to_string())];
    assert_eq!(desktop.sessions(&["--tag", "marsupial"]), there);
    assert!(desktop.sessions(&["--tag", "secret-tools"]).is_empty());
    if let Some((_, data)) = &depot.server {
        let everything = everything_in(data.path());
        assert!(says(&everything, "marsupial"));
        assert!(!says(&everything, "secret-tools") && !says(&everything, "wallabytag"));
    }
}

#[test]
fn the_daemon_holds_back_the_same_sessions() {
    let depot = Depot::start();
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    let author = Machine::new(&depot, "author", "push", REDACTED);
    author.exclude(EXCLUDE);
    mixed_history(&author);
    let mut daemon = author
        .command(&["daemon", "run", "--watch-mode", "poll"])
        .args(["--poll-interval", "1"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while reader.find("numbat").is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    let _ = daemon.kill();
    let _ = daemon.wait();
    assert_eq!(reader.find("numbat").len(), 2);
    assert_eq!(reader.sessions(&[]).len(), 1);
    if let Some((_, data)) = &depot.server {
        let everything = everything_in(data.path());
        for word in PRIVATE {
            assert!(!says(&everything, word), "{word}");
        }
    }
}

fn keygen() -> (String, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_memex"))
        .args(["sync", "keygen"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let row: Value = serde_json::from_slice(&output.stdout).unwrap();
    (
        row["private_key"].as_str().unwrap().to_string(),
        row["public_key"].as_str().unwrap().to_string(),
        row["key_id"].as_str().unwrap().to_string(),
    )
}

fn raw_depot_bytes(data: &Path) -> Vec<u8> {
    let mut said = Vec::new();
    for entry in walkdir::WalkDir::new(data).into_iter().flatten() {
        if !entry.file_type().is_file() {
            continue;
        }
        let bytes = fs::read(entry.path()).unwrap();
        said.extend_from_slice(&bytes);
        said.push(b'\n');
        for at in 0..bytes.len().saturating_sub(4) {
            if bytes[at..at + 4] == [0x28, 0xB5, 0x2F, 0xFD]
                && let Ok(frame) = zstd::stream::read::Decoder::with_buffer(&bytes[at..])
            {
                let _ = std::io::Read::read_to_end(&mut frame.single_frame(), &mut said);
                said.push(b'\n');
            }
        }
    }
    said
}

#[test]
fn encrypted_sandbox_push_and_search_hides_all_plaintext_from_depot() {
    let depot = Depot::start();
    let (private_key, public_key, _) = keygen();
    let model = format!(
        "embeddings = \"remote\"\nmodel = \"topics\"\nembedding_base_url = {:?}\n{REDACTED}",
        embedding_server()
    );
    // Write-only sandbox only receives the public key (mxp1).
    let sandbox = Machine::new(&depot, "sandbox", "push", &model);
    sandbox.configure(|config| format!("{config}encryption_key = {public_key:?}\n"));

    // Reader receives the private key (mxk1).
    let reader = Machine::new(&depot, "reader", "read", &model);
    reader.configure(|config| format!("{config}encryption_key = {private_key:?}\n"));

    // A reader with only the public key or no key cannot decrypt.
    let public_only_reader = Machine::new(&depot, "pubreader", "read", REDACTED);
    public_only_reader.configure(|config| format!("{config}encryption_key = {public_key:?}\n"));
    let keyless_reader = Machine::new(&depot, "keyless", "read", REDACTED);

    sandbox.say(
        "secret-session-42",
        1,
        "tuning the postgres pool for quokka deployment",
    );
    sandbox.output(&["index"]);
    sandbox.output(&["session", "tag", "add", "secret-session-42", "platypus"]);
    sandbox.output(&["index", "embed"]);
    let first = sandbox.push();
    assert!(first["writes"].as_u64().unwrap() > 0);
    // A second push with no changes writes nothing, even though the sandbox lacks the private key.
    assert_eq!(sandbox.push()["writes"], 0);

    // Nothing sensitive—not even file names, sessions/vectors/edits keys, or Tantivy meta—appears
    // anywhere in the depot's raw files (heads or blobs).
    if let Some((_, data)) = &depot.server {
        let everything = raw_depot_bytes(data.path());
        for secret in [
            "quokka",
            "postgres",
            "platypus",
            "secret-session-42",
            "only-on-that-machine",
            ".store",
            ".term",
            "sessions/",
            "vectors/",
            "edits/",
        ] {
            assert!(
                !says(&everything, secret),
                "depot leaked plaintext '{secret}'"
            );
        }
        let heads = fs::read_dir(data.path().join("heads").join(&sandbox.name)).unwrap();
        let newest = heads.map(|head| head.unwrap().path()).max().unwrap();
        let head: Value = serde_json::from_slice(&fs::read(newest).unwrap()).unwrap();
        assert!(head["manifest"].as_str().unwrap().starts_with("mxm1."));
        assert!(head.get("meta").is_none());
        assert!(head.get("files").is_none());
        assert!(head.get("data").is_none());
        assert!(head.get("folds").is_none());
    }

    // Lexical search, semantic search, sessions, tags, and status all work for the private reader.
    let hits = reader.hits(&["quokka", "--machine", "sync"]);
    assert_eq!(
        hits,
        [(
            sandbox.id(),
            "tuning the postgres pool for quokka deployment".into()
        )]
    );
    let semantic = reader.hits(&["database", "--semantic", "--machine", "sync"]);
    assert!(
        semantic.contains(&(
            sandbox.id(),
            "tuning the postgres pool for quokka deployment".into()
        )),
        "got: {semantic:?}"
    );
    assert_eq!(
        reader.sessions(&["--tag", "platypus"]),
        [(sandbox.id(), "secret-session-42".into())]
    );
    let status = reader.run(&["sync", "status"]);
    let row = status
        .iter()
        .find(|row| row["machine"] == sandbox.name)
        .unwrap();
    assert_eq!(row["encrypted"], true);
    assert_eq!(row["records"], 1);

    // If a push-only sandbox loses its local `self.key`, the next push gracefully republishes
    // without getting wedged, and the reader still sees the history.
    fs::remove_file(sandbox.root.join("sync/self.key")).unwrap();
    sandbox.say("secret-session-43", 2, "wombat recovery check");
    assert!(sandbox.push()["writes"].as_u64().unwrap() > 0);
    assert_eq!(sandbox.push()["writes"], 0);
    assert_eq!(reader.find("wombat").len(), 1);

    // Readers without the private key are rejected cleanly.
    let pub_err = public_only_reader
        .try_output(&["search", "quokka", "--machine", "sync"])
        .unwrap_err();
    assert!(pub_err.contains("public (mxp1)"), "stderr: {pub_err}");

    let keyless_err = keyless_reader
        .try_output(&["search", "quokka", "--machine", "sync"])
        .unwrap_err();
    assert!(
        keyless_err.contains("cannot decrypt"),
        "stderr: {keyless_err}"
    );

    // Tampering with a single ciphertext byte on the depot is caught by AEAD authentication.
    if let Some((_, data)) = &depot.server {
        let blobs_dir = data.path().join("blobs").join(&sandbox.name);
        for blob in fs::read_dir(blobs_dir).unwrap() {
            let part = blob.unwrap().path().join("00000000");
            let mut bytes = fs::read(&part).unwrap();
            bytes[0] ^= 0xff;
            fs::write(&part, bytes).unwrap();
        }
        // Clear the reader's local cache so it must fetch the tampered ciphertext.
        let _ = fs::remove_dir_all(reader.root.join("sync"));
        let tampered = reader
            .try_output(&["search", "quokka", "--machine", "sync"])
            .unwrap_err();
        assert!(
            tampered.contains("authenticate and decrypt") || tampered.contains("decryption failed"),
            "stderr: {tampered}"
        );
    }
}

#[test]
fn encrypted_sandboxes_fold_rotate_keys_and_refuse_downgrade() {
    let depot = Depot::start();
    let (old_sk, old_pk, _) = keygen();
    let (new_sk, new_pk, _) = keygen();

    let box1 = Machine::new(&depot, "box1", "push", REDACTED);
    box1.configure(|config| format!("{config}encryption_key = {old_pk:?}\n"));
    box1.say("s-box1", 1, "axolotl diagnostic report");
    box1.push();

    let box2 = Machine::new(&depot, "box2", "push", REDACTED);
    box2.configure(|config| format!("{config}encryption_key = {old_pk:?}\n"));
    box2.say("s-box2", 1, "capybara benchmark trace");
    box2.push();

    // Trusted laptop folds both encrypted sandboxes into a Tier 2 encrypted fold.
    // Guarded on `depot.server` because `heads/folds` cannot be deleted on a shared external depot
    // and would otherwise leave an encrypted fold head for later unencrypted fold tests.
    if let Some((_, data)) = &depot.server {
        let laptop = Machine::new(&depot, "laptop", "full", REDACTED);
        laptop.configure(|config| format!("{config}encryption_key = {old_sk:?}\n"));
        let folded = laptop.run(&["sync", "fold", "--min-machines", "2", "--idle-minutes", "0"]);
        assert_eq!(folded[0]["folded"], 2);

        let everything = raw_depot_bytes(data.path());
        for secret in ["axolotl", "capybara", ".store", "sessions/"] {
            assert!(!says(&everything, secret), "leaked '{secret}'");
        }
        let heads = fs::read_dir(data.path().join("heads/folds")).unwrap();
        let newest = heads.map(|head| head.unwrap().path()).max().unwrap();
        let fold_head: Value = serde_json::from_slice(&fs::read(newest).unwrap()).unwrap();
        assert!(fold_head["manifest"].as_str().unwrap().starts_with("mxm1."));
        assert!(fold_head.get("folds").is_none());
        assert_eq!(fold_head["folded_origins"].as_array().unwrap().len(), 2);
    }

    // Key rotation: box1 switches to the new public key and pushes again.
    box1.configure(|config| config.replace(&old_pk, &new_pk));
    box1.say("s-box1-new", 2, "narwhal migration complete");
    let rotated = box1.push();
    assert!(rotated["writes"].as_u64().unwrap() > 0);

    // Reader with new private key + old decryption_keys searches both rotated and old-key folds.
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    reader.configure(|config| {
        format!("{config}encryption_key = {new_sk:?}\ndecryption_keys = [{old_sk:?}]\n")
    });
    assert_eq!(reader.find("narwhal").len(), 1);
    assert_eq!(reader.find("axolotl").len(), 1);
    assert_eq!(reader.find("capybara").len(), 1);

    // Downgrade guard: removing encryption_key from box1 refuses to overwrite encrypted history.
    box1.configure(|config| {
        config
            .lines()
            .filter(|line| !line.starts_with("encryption_key"))
            .map(|line| format!("{line}\n"))
            .collect()
    });
    let downgrade = box1.try_output(&["sync", "push"]).unwrap_err();
    assert!(
        downgrade.contains("refusing to replace encrypted history"),
        "stderr: {downgrade}"
    );
}

#[test]
fn mixed_plaintext_and_encrypted_machines_coexist_on_one_depot() {
    let depot = Depot::start();
    let (sk, pk, _) = keygen();

    let plain = Machine::new(&depot, "plain", "push", REDACTED);
    plain.say("s-plain", 1, "echidna legacy note");
    plain.push();

    let secret = Machine::new(&depot, "secret", "push", REDACTED);
    secret.configure(|config| format!("{config}encryption_key = {pk:?}\n"));
    secret.say("s-secret", 1, "pangolin encrypted note");
    secret.push();

    // Reader with the private key searches both plaintext and encrypted machines together.
    let reader = Machine::new(&depot, "reader", "read", REDACTED);
    reader.configure(|config| format!("{config}encryption_key = {sk:?}\n"));
    assert_eq!(reader.find("echidna").len(), 1);
    assert_eq!(reader.find("pangolin").len(), 1);

    // A reader without any key can still query the plaintext machine specifically.
    let keyless = Machine::new(&depot, "keyless", "read", REDACTED);
    let hits = keyless.hits(&["echidna", "--machine", &plain.id()]);
    assert_eq!(hits, [(plain.id(), "echidna legacy note".into())]);
}
