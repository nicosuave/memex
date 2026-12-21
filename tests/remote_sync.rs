//! End-to-end integration tests for hub-first `memex sync`:
//! - Running `memex sync serve` hub + per-sandbox scoped bearer tokens + instant revocation + `--mirror`
//! - Native federation (`memex search`/`sessions`/`session`/`show`/`context`) + 8-sandbox concurrent burst
//! - Append-only byte-chunk deltas + incremental record indexing + chunked byte-exact restore + rewrite blob reclamation + zero-write idle push
//! - Offline workstation `memex sync pull-replica` (`GET /v1/records?since=<seq>`) + offline search after hub shutdown + no echo loop
//! - Exclude patterns + `memex sync status` + `memex sync pull --fork` + orphan sweep

use serde_json::Value;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

fn memex_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_memex"))
}

fn memex_cmd(home: &Path, claude_dir: &Path, codex_dir: &Path) -> Command {
    let mut cmd = Command::new(memex_bin());
    cmd.env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env("XDG_DATA_HOME", home.join(".local").join("share"))
        .env("XDG_CACHE_HOME", home.join(".cache"))
        .env("CLAUDE_CONFIG_DIR", claude_dir)
        .env("CODEX_HOME", codex_dir)
        .env("MEMEX_DISABLE_KEYCHAIN", "1")
        .env_remove("MEMEX_SYNC_URL")
        .env_remove("MEMEX_SYNC_REPO")
        .env_remove("MEMEX_SYNC_TOKEN")
        .env_remove("MEMEX_SYNC_LABEL")
        .env_remove("MEMEX_SYNC_GROUP")
        .env_remove("MEMEX_SYNC_EPHEMERAL")
        .env_remove("MEMEX_SYNC_PULL_REPLICA")
        .env_remove("MEMEX_SYNC_AUTO_FEDERATE")
        .env_remove("MEMEX_SYNC_MACHINE_ID");
    cmd
}

fn run_ok(cmd: &mut Command) -> String {
    let output = cmd.output().expect("spawn memex");
    assert!(
        output.status.success(),
        "command failed ({:?})\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("utf-8 stdout")
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct TestHub {
    url: String,
    _home: tempfile::TempDir,
    root: PathBuf,
    claude: PathBuf,
    codex: PathBuf,
    admin_token: String,
    _guard: Option<ChildGuard>,
    addr: String,
    mirror_url: Option<String>,
}

impl TestHub {
    fn start(mirror_url: Option<String>) -> Self {
        let probe = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap().to_string();
        drop(probe);
        let url = format!("http://{addr}");

        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("hub-memex");
        let claude = home.path().join("claude");
        let codex = home.path().join("codex");

        let admin_tok: Value =
            serde_json::from_str(&run_ok(memex_cmd(home.path(), &claude, &codex).args([
                "sync",
                "token",
                "create",
                "--name",
                "admin",
                "--role",
                "admin",
                "--root",
                root.to_str().unwrap(),
                "--json",
            ])))
            .unwrap();
        let admin_token = admin_tok["secret"].as_str().unwrap().to_string();

        let mut hub = Self {
            url,
            _home: home,
            root,
            claude,
            codex,
            admin_token,
            _guard: None,
            addr,
            mirror_url,
        };
        hub.spawn();
        hub
    }

    fn spawn(&mut self) {
        let mut cmd = memex_cmd(self._home.path(), &self.claude, &self.codex);
        cmd.args([
            "sync",
            "serve",
            "--listen",
            &self.addr,
            "--root",
            self.root.to_str().unwrap(),
        ]);
        if let Some(mirror) = &self.mirror_url {
            cmd.args(["--mirror", mirror]);
        }
        let child = cmd
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn memex sync serve");
        self._guard = Some(ChildGuard(child));

        let client =
            memex::sync::client::HubClient::new(&self.url, Some(self.admin_token.clone())).unwrap();
        let mut ready = false;
        for _ in 0..40 {
            if client.health().is_ok() {
                ready = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(ready, "memex sync serve did not become healthy in time");
    }

    fn stop(&mut self) {
        self._guard = None;
    }
}

/// Runs the ACTUAL TypeScript Cloudflare Worker (`deploy/cloudflare/src/index.ts`) over real
/// HTTP using Node 26's native `node:sqlite` + in-memory R2 bucket (`test_harness.mjs`).
struct TestCloudWorker {
    url: String,
    admin_token: String,
    _guard: ChildGuard,
}

impl TestCloudWorker {
    fn start() -> Self {
        use std::io::{BufRead, BufReader};
        let admin_token = "mmx_cf_test_bootstrap_admin".to_string();
        let harness = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("deploy")
            .join("cloudflare")
            .join("test_harness.mjs");
        let mut child = Command::new("node")
            .arg(&harness)
            .env("PORT", "0")
            .env("BOOTSTRAP_ADMIN_TOKEN", &admin_token)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn node deploy/cloudflare/test_harness.mjs");
        let stdout = child.stdout.take().expect("harness stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader.read_line(&mut line).expect("read READY line");
        let port = line
            .trim()
            .strip_prefix("READY ")
            .unwrap_or_else(|| panic!("unexpected harness banner: {line:?}"));
        let url = format!("http://127.0.0.1:{port}");
        Self {
            url,
            admin_token,
            _guard: ChildGuard(child),
        }
    }
}

impl TestHub {
    fn create_token(&self, name: &str, role: &str, group: Option<&str>) -> String {
        let mut cmd = memex_cmd(self._home.path(), &self.claude, &self.codex);
        cmd.args([
            "sync",
            "token",
            "create",
            "--name",
            name,
            "--role",
            role,
            "--root",
            self.root.to_str().unwrap(),
            "--json",
        ]);
        if let Some(g) = group {
            cmd.args(["--group", g]);
        }
        let tok: Value = serde_json::from_str(&run_ok(&mut cmd)).unwrap();
        tok["secret"].as_str().unwrap().to_string()
    }

    fn revoke_token(&self, target: &str) {
        run_ok(
            memex_cmd(self._home.path(), &self.claude, &self.codex).args([
                "sync",
                "token",
                "revoke",
                target,
                "--root",
                self.root.to_str().unwrap(),
            ]),
        );
    }
}

fn write_claude_session(
    claude_dir: &Path,
    project_slug: &str,
    session_id: &str,
    cwd: &str,
    user_text: &str,
    assistant_text: &str,
) -> PathBuf {
    let dir = claude_dir.join("projects").join(project_slug);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{session_id}.jsonl"));
    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": format!("{session_id}-u1"),
            "sessionId": session_id,
            "cwd": cwd,
            "timestamp": "2026-04-12T10:00:00Z",
            "message": { "role": "user", "content": user_text }
        })
        .to_string(),
        serde_json::json!({
            "type": "assistant",
            "uuid": format!("{session_id}-a1"),
            "sessionId": session_id,
            "cwd": cwd,
            "timestamp": "2026-04-12T10:00:05Z",
            "message": {
                "role": "assistant",
                "content": [{ "type": "text", "text": assistant_text }]
            }
        })
        .to_string(),
    ];
    fs::write(&path, format!("{}\n", lines.join("\n"))).unwrap();
    path
}

fn list_blob_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                out.extend(list_blob_files(&p));
            } else if p.extension().and_then(|e| e.to_str()) == Some("zst") {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

#[test]
fn hub_serve_tokens_revocation_search_pull_fork_restore_mirror_and_prune() {
    let mirror_dir = tempfile::tempdir().unwrap();
    let mirror_url = format!("file://{}", mirror_dir.path().display());
    let hub = TestHub::start(Some(mirror_url));

    let sb_secret = hub.create_token("runner-42", "sandbox", Some("sandboxes"));
    let ro_secret = hub.create_token("reader-ci", "read", None);

    // 1. Workstation pushes with admin token.
    let mac_home = tempfile::tempdir().unwrap();
    let mac_root = mac_home.path().join("memex");
    let mac_claude = mac_home.path().join("claude");
    let mac_codex = mac_home.path().join("codex");
    let mac_sid = "10101010-2222-3333-4444-555555555555";
    let mac_file = write_claude_session(
        &mac_claude,
        "-Users-dev-core",
        mac_sid,
        "/Users/dev/core",
        "Investigate hub_aurora_lockstep deadlock",
        "Fixed hub_aurora_lockstep by releasing mutex before commit.",
    );
    let mac_bytes = fs::read(&mac_file).unwrap();

    let mac_push: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-pro")
            .env("MEMEX_SYNC_GROUP", "workstations")
            .args([
                "sync",
                "push",
                "--root",
                mac_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(mac_push["sessions_total"].as_u64(), Some(1));
    assert_eq!(mac_push["files_uploaded"].as_u64(), Some(1));
    assert!(mac_push["records_indexed"].as_u64().unwrap() >= 2);

    // 2. Ephemeral sandbox pushes with scoped sandbox token (zero config.toml).
    let sb_home = tempfile::tempdir().unwrap();
    let sb_root = sb_home.path().join("memex");
    let sb_claude = sb_home.path().join("claude");
    let sb_codex = sb_home.path().join("codex");
    let sb_sid = "20202020-2222-3333-4444-555555555555";
    write_claude_session(
        &sb_claude,
        "-workspace-svc",
        sb_sid,
        "/workspace/svc",
        "Fix sandbox_pegasus_timeout in worker",
        "Resolved sandbox_pegasus_timeout with bounded retry.",
    );
    let sb_push: Value = serde_json::from_str(&run_ok(
        memex_cmd(sb_home.path(), &sb_claude, &sb_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &sb_secret)
            .env("MEMEX_SYNC_GROUP", "sandboxes")
            .env("MEMEX_SYNC_LABEL", "runner-42")
            .env("MEMEX_SYNC_EPHEMERAL", "1")
            .args([
                "sync",
                "push",
                "--root",
                sb_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(sb_push["sessions_total"].as_u64(), Some(1));
    assert!(sb_push["records_indexed"].as_u64().unwrap() >= 2);

    // Scoped sandbox token cannot push to another group ("workstations").
    let wrong_group = memex_cmd(sb_home.path(), &sb_claude, &sb_codex)
        .env("MEMEX_SYNC_URL", &hub.url)
        .env("MEMEX_SYNC_TOKEN", &sb_secret)
        .env("MEMEX_SYNC_GROUP", "workstations")
        .env("MEMEX_SYNC_EPHEMERAL", "1")
        .args([
            "sync",
            "push",
            "--no-index",
            "--root",
            sb_root.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!wrong_group.status.success());

    // Read-only token cannot push, but CAN query via `memex search --remote`.
    let ro_push = memex_cmd(sb_home.path(), &sb_claude, &sb_codex)
        .env("MEMEX_SYNC_URL", &hub.url)
        .env("MEMEX_SYNC_TOKEN", &ro_secret)
        .args([
            "sync",
            "push",
            "--no-index",
            "--root",
            sb_root.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!ro_push.status.success());

    let fresh_home = tempfile::tempdir().unwrap();
    let fresh_root = fresh_home.path().join("memex");
    let fresh_claude = fresh_home.path().join("claude");
    let fresh_codex = fresh_home.path().join("codex");

    let mac_hits: Value = serde_json::from_str(&run_ok(
        memex_cmd(fresh_home.path(), &fresh_claude, &fresh_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &ro_secret)
            .args([
                "search",
                "hub_aurora_lockstep",
                "--remote",
                "--format",
                "json",
                "--root",
                fresh_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert_eq!(mac_hits.as_array().unwrap().len(), 2);
    assert_eq!(mac_hits[0]["machine_label"], "mac-pro");

    let sb_hits: Value = serde_json::from_str(&run_ok(
        memex_cmd(fresh_home.path(), &fresh_claude, &fresh_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &ro_secret)
            .args([
                "search",
                "sandbox_pegasus_timeout",
                "--remote",
                "--remote-group",
                "sandboxes",
                "--format",
                "json",
                "--root",
                fresh_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert_eq!(sb_hits.as_array().unwrap().len(), 2);
    assert_eq!(sb_hits[0]["machine_label"], "runner-42");

    // Restore to fresh dir (byte-identical).
    let restore_dir = tempfile::tempdir().unwrap();
    let restore_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(fresh_home.path(), &fresh_claude, &fresh_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &ro_secret)
            .args([
                "sync",
                "restore",
                mac_sid,
                "--to",
                restore_dir.path().to_str().unwrap(),
                "--root",
                fresh_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(restore_out["files_restored"].as_u64(), Some(1));
    assert_eq!(
        fs::read(restore_out["paths"][0].as_str().unwrap()).unwrap(),
        mac_bytes
    );

    // Pull into Claude store + up_to_date + divergent fork with sessionId rewrite.
    let pulled: Value = serde_json::from_str(&run_ok(
        memex_cmd(fresh_home.path(), &fresh_claude, &fresh_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &ro_secret)
            .args([
                "sync",
                "pull",
                mac_sid,
                "--root",
                fresh_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(pulled["action"], "created");
    let pulled_path = PathBuf::from(pulled["files"][0].as_str().unwrap());
    assert_eq!(fs::read(&pulled_path).unwrap(), mac_bytes);

    let pull_again: Value = serde_json::from_str(&run_ok(
        memex_cmd(fresh_home.path(), &fresh_claude, &fresh_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &ro_secret)
            .args([
                "sync",
                "pull",
                mac_sid,
                "--root",
                fresh_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(pull_again["action"], "up_to_date");

    fs::write(&pulled_path, b"divergent local edit\n").unwrap();
    let pull_fork: Value = serde_json::from_str(&run_ok(
        memex_cmd(fresh_home.path(), &fresh_claude, &fresh_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &ro_secret)
            .args([
                "sync",
                "pull",
                mac_sid,
                "--fork",
                "--root",
                fresh_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(pull_fork["action"], "forked");
    let forked_id = pull_fork["forked_session_id"].as_str().unwrap();
    assert_ne!(forked_id, mac_sid);
    let forked_text = fs::read_to_string(pull_fork["files"][0].as_str().unwrap()).unwrap();
    assert!(forked_text.contains(forked_id));
    assert!(!forked_text.contains(&format!("\"sessionId\":\"{mac_sid}\"")));

    // Instant token revocation.
    hub.revoke_token("runner-42");
    let revoked_call = memex_cmd(sb_home.path(), &sb_claude, &sb_codex)
        .env("MEMEX_SYNC_URL", &hub.url)
        .env("MEMEX_SYNC_TOKEN", &sb_secret)
        .args(["sync", "machines", "--root", sb_root.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!revoked_call.status.success());

    // Admin prunes ephemeral sandboxes.
    let pruned: Value = serde_json::from_str(&run_ok(
        memex_cmd(fresh_home.path(), &fresh_claude, &fresh_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .args([
                "sync",
                "prune",
                "--group",
                "sandboxes",
                "--ephemeral-only",
                "--yes",
                "--root",
                fresh_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(pruned["machines_deleted"].as_array().unwrap().len(), 1);

    // Mirror bucket received raw blobs + machine manifests.
    assert!(mirror_dir.path().join("hub-blobs").is_dir());
    assert!(mirror_dir.path().join("machines").is_dir());
}

#[test]
fn hub_native_federation_and_concurrent_burst_sandboxes() {
    let hub = TestHub::start(None);
    let fleet_token = hub.create_token("fleet", "sandbox", Some("sandboxes"));

    // 1. Burst: 8 ephemeral sandboxes push simultaneously in parallel threads!
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for idx in 0..8 {
            let hub_url = hub.url.clone();
            let fleet_token = fleet_token.clone();
            handles.push(scope.spawn(move || {
                let sb_home = tempfile::tempdir().unwrap();
                let sb_root = sb_home.path().join("memex");
                let sb_claude = sb_home.path().join("claude");
                let sb_codex = sb_home.path().join("codex");
                let sid = format!("{idx:08x}-1111-2222-3333-444444444444");
                write_claude_session(
                    &sb_claude,
                    "-workspace-burst",
                    &sid,
                    "/workspace/burst",
                    &format!("Burst sandbox {idx} checking cobalt_wave_token_{idx}"),
                    &format!("Confirmed cobalt_wave_token_{idx} completed cleanly."),
                );
                let out: Value = serde_json::from_str(&run_ok(
                    memex_cmd(sb_home.path(), &sb_claude, &sb_codex)
                        .env("MEMEX_SYNC_URL", &hub_url)
                        .env("MEMEX_SYNC_TOKEN", &fleet_token)
                        .env("MEMEX_SYNC_GROUP", "sandboxes")
                        .env("MEMEX_SYNC_LABEL", format!("burst-{idx}"))
                        .env("MEMEX_SYNC_EPHEMERAL", "1")
                        .args([
                            "sync",
                            "push",
                            "--root",
                            sb_root.to_str().unwrap(),
                            "--json",
                        ]),
                ))
                .unwrap();
                assert_eq!(out["sessions_total"].as_u64(), Some(1));
                assert!(out["records_indexed"].as_u64().unwrap() >= 2);
            }));
        }
        for handle in handles {
            handle.join().expect("burst sandbox push thread panicked");
        }
    });

    // 2. Fresh sandbox with ZERO config.toml — ONLY MEMEX_SYNC_URL + MEMEX_SYNC_TOKEN — uses
    // normal `memex search`, `memex sessions`, `memex session`, `memex show`, and `memex context`.
    let reader_home = tempfile::tempdir().unwrap();
    let reader_root = reader_home.path().join("memex");
    let reader_claude = reader_home.path().join("claude");
    let reader_codex = reader_home.path().join("codex");

    let search_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &fleet_token)
            .args([
                "search",
                "cobalt_wave_token_5",
                "--format",
                "json",
                "--fields",
                "machine,session_id,record_id,text",
                "--root",
                reader_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    let hits = search_out.as_array().unwrap();
    assert!(!hits.is_empty());
    assert_eq!(hits[0]["machine"], "hub");
    let target_sid = hits[0]["session_id"].as_str().unwrap().to_string();
    let target_rid = hits[0]["record_id"].as_str().unwrap().to_string();
    assert_eq!(target_sid, "00000005-1111-2222-3333-444444444444");

    let sessions_json: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &fleet_token)
            .args([
                "sessions",
                "--machine",
                "hub",
                "--format",
                "json",
                "--root",
                reader_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert_eq!(sessions_json.as_array().unwrap().len(), 8);

    let session_page: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &fleet_token)
            .args([
                "session",
                &target_sid,
                "--machine",
                "hub",
                "--format",
                "json",
                "--root",
                reader_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert!(session_page.to_string().contains("cobalt_wave_token_5"));

    let show_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &fleet_token)
            .args([
                "show",
                "--record-id",
                &target_rid,
                "--machine",
                "hub",
                "--format",
                "json",
                "--root",
                reader_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert!(show_out.to_string().contains("cobalt_wave_token_5"));

    let ctx_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &fleet_token)
            .args([
                "context",
                "--record-id",
                &target_rid,
                "--machine",
                "hub",
                "--format",
                "json",
                "--root",
                reader_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert!(ctx_out.to_string().contains("cobalt_wave_token_5"));
}

#[test]
fn hub_delta_chunks_incremental_index_idle_zero_writes_and_rewrite_reclaim() {
    let hub = TestHub::start(None);

    let mac_home = tempfile::tempdir().unwrap();
    let mac_root = mac_home.path().join("memex");
    let mac_claude = mac_home.path().join("claude");
    let mac_codex = mac_home.path().join("codex");
    let sid = "99999999-1111-2222-3333-444444444444";
    let transcript = write_claude_session(
        &mac_claude,
        "-Users-dev-ssd",
        sid,
        "/Users/dev/ssd",
        "Check initial_delta_turn_alpha",
        "Confirmed initial_delta_turn_alpha ok.",
    );

    // 1. Initial push: 1 full blob, 2 records indexed (non-incremental).
    let push1: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-ssd")
            .args([
                "sync",
                "push",
                "--root",
                mac_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(push1["files_uploaded"].as_u64(), Some(1));
    assert_eq!(push1["delta_chunks_uploaded"].as_u64(), Some(0));
    assert_eq!(push1["incremental_sessions"].as_u64(), Some(0));
    assert_eq!(push1["records_indexed"].as_u64(), Some(2));

    let state_path = mac_root.join("sync").join("push-state.json");
    let hub_db_path = hub.root.join("sync").join("hub").join("hub.sqlite");
    let hub_wal_path = hub.root.join("sync").join("hub").join("hub.sqlite-wal");
    let blobs_dir = hub.root.join("sync").join("hub").join("blobs");

    let blobs_after_p1 = list_blob_files(&blobs_dir);
    assert_eq!(blobs_after_p1.len(), 1);
    let chunk0 = blobs_after_p1[0].clone();

    let state_mtime_before = fs::metadata(&state_path).unwrap().modified().unwrap();
    let hub_db_mtime_before = fs::metadata(&hub_db_path).unwrap().modified().unwrap();
    let hub_wal_mtime_before = fs::metadata(&hub_wal_path)
        .ok()
        .and_then(|m| m.modified().ok());
    std::thread::sleep(Duration::from_millis(50));

    // 2. Idle second push: 0 HTTP calls, 0 writes to push-state.json or hub.sqlite(-wal)!
    let push2: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-ssd")
            .args([
                "sync",
                "push",
                "--root",
                mac_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(push2["files_uploaded"].as_u64(), Some(0));
    assert_eq!(push2["index_unchanged"].as_bool(), Some(true));
    assert_eq!(
        fs::metadata(&state_path).unwrap().modified().unwrap(),
        state_mtime_before,
        "idle push must not rewrite push-state.json"
    );
    assert_eq!(
        fs::metadata(&hub_db_path).unwrap().modified().unwrap(),
        hub_db_mtime_before,
        "idle push must not write hub.sqlite"
    );
    assert_eq!(
        fs::metadata(&hub_wal_path)
            .ok()
            .and_then(|m| m.modified().ok()),
        hub_wal_mtime_before,
        "idle push must not write hub.sqlite-wal"
    );

    // 3. Pure append of 1 new turn: uploads ONLY the delta chunk + indexes ONLY the 1 new record!
    {
        use std::io::Write;
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "type": "user",
                "uuid": format!("{sid}-u2"),
                "sessionId": sid,
                "cwd": "/Users/dev/ssd",
                "timestamp": "2026-04-12T10:05:00Z",
                "message": { "role": "user", "content": "Follow-up delta_turn_beta_only" }
            })
        )
        .unwrap();
    }
    let appended_full_bytes = fs::read(&transcript).unwrap();

    let push3: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-ssd")
            .args([
                "sync",
                "push",
                "--root",
                mac_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(push3["delta_chunks_uploaded"].as_u64(), Some(1));
    assert_eq!(push3["incremental_sessions"].as_u64(), Some(1));
    assert_eq!(
        push3["records_indexed"].as_u64(),
        Some(1),
        "incremental push must index ONLY the 1 newly appended record, not re-index all 3"
    );

    // Hub now holds 2 immutable chunks: original chunk0 preserved + new tiny delta chunk1!
    let blobs_after_p3 = list_blob_files(&blobs_dir);
    assert_eq!(blobs_after_p3.len(), 2);
    assert!(chunk0.exists(), "original chunk0 must remain untouched");

    // Search on hub finds BOTH original turn AND incrementally appended turn!
    let hits_alpha: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .args([
                "sync",
                "search",
                "initial_delta_turn_alpha",
                "--root",
                mac_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(hits_alpha["hits"].as_array().unwrap().len(), 2);

    let hits_beta: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .args([
                "sync",
                "search",
                "delta_turn_beta_only",
                "--root",
                mac_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(hits_beta["hits"].as_array().unwrap().len(), 1);

    // Chunked restore reassembles [chunk0, chunk1] into exact byte-identical transcript!
    let restore_dir = tempfile::tempdir().unwrap();
    let restored: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .args([
                "sync",
                "restore",
                sid,
                "--to",
                restore_dir.path().to_str().unwrap(),
                "--root",
                mac_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(
        fs::read(restored["paths"][0].as_str().unwrap()).unwrap(),
        appended_full_bytes
    );

    // 4. In-place rewrite of earlier bytes: falls back cleanly to whole blob and auto-reclaims
    // BOTH superseded chunks [chunk0, chunk1] on the hub!
    write_claude_session(
        &mac_claude,
        "-Users-dev-ssd",
        sid,
        "/Users/dev/ssd",
        "Completely rewritten_turn_gamma",
        "Confirmed rewritten_turn_gamma ok.",
    );
    let push4: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-ssd")
            .args([
                "sync",
                "push",
                "--root",
                mac_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(push4["delta_chunks_uploaded"].as_u64(), Some(0));
    assert_eq!(push4["files_uploaded"].as_u64(), Some(1));

    // Freshly superseded chunks are protected by the 15-min upload grace window during normal
    // pushes (preventing races with concurrent uploads sharing the same SHA-256), and reclaimed
    // cleanly by `sync prune --sweep-orphans --force-sweep --yes`.
    let blobs_after_p4 = list_blob_files(&blobs_dir);
    assert_eq!(
        blobs_after_p4.len(),
        3,
        "freshly superseded chunks must stay protected during the 15-min grace window; found {blobs_after_p4:?}"
    );
    let sweep_grace: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .args([
                "sync",
                "prune",
                "--sweep-orphans",
                "--yes",
                "--root",
                mac_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(sweep_grace["objects_deleted"].as_u64(), Some(0));

    let sweep_force: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .args([
                "sync",
                "prune",
                "--sweep-orphans",
                "--force-sweep",
                "--yes",
                "--root",
                mac_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(sweep_force["objects_deleted"].as_u64(), Some(2));
    let blobs_after_sweep = list_blob_files(&blobs_dir);
    assert_eq!(
        blobs_after_sweep.len(),
        1,
        "force sweep must reclaim both superseded chunks; found {blobs_after_sweep:?}"
    );
    assert!(!chunk0.exists(), "superseded chunk0 must be unlinked");
}

#[test]
fn offline_laptop_pull_replica_searches_after_hub_shutdown_and_never_echoes_back() {
    let mut hub = TestHub::start(None);

    // 1. Mac A pushes a session, then appends a second turn incrementally.
    let mac_a = tempfile::tempdir().unwrap();
    let root_a = mac_a.path().join("memex");
    let claude_a = mac_a.path().join("claude");
    let codex_a = mac_a.path().join("codex");
    let sid_a = "aaaaaaaa-1111-2222-3333-444444444444";
    let file_a = write_claude_session(
        &claude_a,
        "-Users-dev-laptop-a",
        sid_a,
        "/Users/dev/laptop-a",
        "Investigate offline_glacier_turn_one",
        "Resolved offline_glacier_turn_one cleanly.",
    );
    run_ok(
        memex_cmd(mac_a.path(), &claude_a, &codex_a)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-a")
            .args(["sync", "push", "--root", root_a.to_str().unwrap(), "--json"]),
    );

    {
        use std::io::Write;
        let mut f = fs::OpenOptions::new().append(true).open(&file_a).unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "type": "user",
                "uuid": format!("{sid_a}-u2"),
                "sessionId": sid_a,
                "cwd": "/Users/dev/laptop-a",
                "timestamp": "2026-04-12T10:10:00Z",
                "message": { "role": "user", "content": "Added offline_glacier_turn_two_delta" }
            })
        )
        .unwrap();
    }
    run_ok(
        memex_cmd(mac_a.path(), &claude_a, &codex_a)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-a")
            .args(["sync", "push", "--root", root_a.to_str().unwrap(), "--json"]),
    );

    // 2. Mac B (offline laptop) runs `memex sync pull-replica`.
    let mac_b = tempfile::tempdir().unwrap();
    let root_b = mac_b.path().join("memex");
    let claude_b = mac_b.path().join("claude");
    let codex_b = mac_b.path().join("codex");

    let rep1: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_b.path(), &claude_b, &codex_b)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_PULL_REPLICA", "1")
            .args([
                "sync",
                "pull-replica",
                "--root",
                root_b.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(rep1["entries_applied"].as_u64(), Some(2));
    assert_eq!(rep1["records_applied"].as_u64(), Some(3));
    assert_eq!(rep1["up_to_date"].as_bool(), Some(false));

    // Idle pull-replica does 0 writes to replica-state.json!
    let replica_state = root_b.join("sync").join("replica-state.json");
    let rep_mtime = fs::metadata(&replica_state).unwrap().modified().unwrap();
    std::thread::sleep(Duration::from_millis(50));

    let rep2: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_b.path(), &claude_b, &codex_b)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_PULL_REPLICA", "1")
            .args([
                "sync",
                "pull-replica",
                "--root",
                root_b.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(rep2["up_to_date"].as_bool(), Some(true));
    assert_eq!(
        fs::metadata(&replica_state).unwrap().modified().unwrap(),
        rep_mtime,
        "idle pull-replica must not rewrite replica-state.json"
    );

    // 3. Mac B pushes to hub: must NOT echo Mac A's replicated hub:// session back!
    let push_b: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_b.path(), &claude_b, &codex_b)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-b")
            .args(["sync", "push", "--root", root_b.to_str().unwrap(), "--json"]),
    ))
    .unwrap();
    assert_eq!(
        push_b["sessions_total"].as_u64(),
        Some(0),
        "replica laptop must never echo hub:// sessions back to hub"
    );

    // 4. SHUT DOWN THE HUB COMPLETELY (simulating airplane / offline mode)!
    hub.stop();

    // Mac B searches BOTH turns completely offline with plain `memex search`!
    let offline_1: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_b.path(), &claude_b, &codex_b)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_PULL_REPLICA", "1")
            .args([
                "search",
                "offline_glacier_turn_one",
                "--format",
                "json",
                "--root",
                root_b.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert_eq!(offline_1.as_array().unwrap().len(), 2);

    let offline_2: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_b.path(), &claude_b, &codex_b)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_PULL_REPLICA", "1")
            .args([
                "search",
                "offline_glacier_turn_two_delta",
                "--format",
                "json",
                "--root",
                root_b.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert_eq!(offline_2.as_array().unwrap().len(), 1);
}

#[test]
fn excludes_are_honored_and_status_and_orphan_sweep_work() {
    let hub = TestHub::start(None);

    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("memex");
    let claude = home.path().join("claude");
    let codex = home.path().join("codex");
    fs::create_dir_all(&root).unwrap();

    fs::write(
        root.join("config.toml"),
        format!(
            "exclude_paths = [\"**/secret-client/**\"]\n\n[sync]\nurl = \"{}\"\ntoken = \"{}\"\nlabel = \"laptop\"\n",
            hub.url, hub.admin_token
        ),
    )
    .unwrap();

    write_claude_session(
        &claude,
        "-Users-dev-public",
        "11111111-1111-1111-1111-111111111111",
        "/Users/dev/public",
        "Normal public_quartz_marker discussion",
        "Done public_quartz_marker.",
    );
    write_claude_session(
        &claude,
        "secret-client",
        "22222222-2222-2222-2222-222222222222",
        "/Users/dev/secret-client",
        "Confidential private_obsidian_secret",
        "Never upload private_obsidian_secret.",
    );

    let push_out: Value =
        serde_json::from_str(&run_ok(memex_cmd(home.path(), &claude, &codex).args([
            "sync",
            "push",
            "--root",
            root.to_str().unwrap(),
            "--json",
        ])))
        .unwrap();
    assert_eq!(push_out["sessions_total"].as_u64(), Some(1));

    let status_out: Value =
        serde_json::from_str(&run_ok(memex_cmd(home.path(), &claude, &codex).args([
            "sync",
            "status",
            "--root",
            root.to_str().unwrap(),
            "--json",
        ])))
        .unwrap();
    assert_eq!(status_out["label"], "laptop");
    assert_eq!(status_out["hub_machines"].as_u64(), Some(1));
    assert_eq!(status_out["hub_sessions"].as_u64(), Some(1));

    // Drop a stray orphan blob on the hub and verify `prune --sweep-orphans` removes it.
    let orphan_dir = hub.root.join("sync").join("hub").join("blobs").join("ff");
    fs::create_dir_all(&orphan_dir).unwrap();
    let orphan_blob = orphan_dir.join(format!("{}.zst", "f".repeat(64)));
    fs::write(&orphan_blob, b"stray orphan bytes").unwrap();

    // Fresh orphan blob is protected by the 15-min upload grace window unless `--force-sweep` is passed.
    let grace_sweep: Value =
        serde_json::from_str(&run_ok(memex_cmd(home.path(), &claude, &codex).args([
            "sync",
            "prune",
            "--sweep-orphans",
            "--yes",
            "--root",
            root.to_str().unwrap(),
            "--json",
        ])))
        .unwrap();
    assert_eq!(grace_sweep["objects_deleted"].as_u64(), Some(0));
    assert!(orphan_blob.exists());

    let sweep: Value =
        serde_json::from_str(&run_ok(memex_cmd(home.path(), &claude, &codex).args([
            "sync",
            "prune",
            "--sweep-orphans",
            "--force-sweep",
            "--yes",
            "--root",
            root.to_str().unwrap(),
            "--json",
        ])))
        .unwrap();
    assert_eq!(sweep["objects_deleted"].as_u64(), Some(1));
    assert!(!orphan_blob.exists());
}

#[test]
fn cloud_range_read_fetches_pages_beyond_hotcache_and_caches_immutable_hotcaches() {
    let worker = TestCloudWorker::start();
    let client =
        memex::sync::client::HubClient::new(&worker.url, Some(worker.admin_token.clone())).unwrap();

    let writer_home = tempfile::tempdir().unwrap();
    let writer_root = writer_home.path().join("memex");
    let writer_claude = writer_home.path().join("claude");
    let writer_codex = writer_home.path().join("codex");

    // Generate enough diverse text so Tantivy's .store file exceeds HOTCACHE_WHOLE_FILE_MAX (256 KiB).
    let dir = writer_claude.join("projects").join("-Users-dev-bigcas");
    fs::create_dir_all(&dir).unwrap();
    let sid = "cccccccc-1111-2222-3333-444444444444";
    let path = dir.join(format!("{sid}.jsonl"));
    let mut body = String::new();
    for i in 0..260 {
        let padding: String = (0..180)
            .map(|w| format!("tok_{i}_{w}_{:x}", (i * 7919 + w * 104729) % 99991))
            .collect::<Vec<_>>()
            .join(" ");
        let marker = if i == 137 {
            " rare_cas_needle_zephyr "
        } else {
            " "
        };
        body.push_str(
            &serde_json::json!({
                "type": "user",
                "uuid": format!("{sid}-u-{i}"),
                "sessionId": sid,
                "cwd": "/Users/dev/bigcas",
                "timestamp": format!("2026-04-12T10:{:02}:{:02}Z", i / 60, i % 60),
                "message": { "role": "user", "content": format!("Turn {i}{marker}{padding}") }
            })
            .to_string(),
        );
        body.push('\n');
    }
    fs::write(&path, body).unwrap();

    run_ok(
        memex_cmd(writer_home.path(), &writer_claude, &writer_codex)
            .env("MEMEX_SYNC_URL", &worker.url)
            .env("MEMEX_SYNC_TOKEN", &worker.admin_token)
            .env("MEMEX_SYNC_LABEL", "big-writer")
            .args([
                "sync",
                "push",
                "--root",
                writer_root.to_str().unwrap(),
                "--json",
            ]),
    );

    let reader_home = tempfile::tempdir().unwrap();
    let reader_paths = memex::config::Paths::new(Some(reader_home.path().join("memex"))).unwrap();
    let req = memex::sync::hub::HubSearchRequest {
        query: "rare_cas_needle_zephyr".to_string(),
        machines: Vec::new(),
        group: None,
        project: None,
        roles: Vec::new(),
        tool: None,
        session_id: None,
        source: None,
        since: None,
        until: None,
        limit: 10,
    };

    let (rep1, stats1) = memex::sync::cas::search_cloud(&reader_paths, &client, &req).unwrap();
    assert_eq!(rep1.hits.len(), 1);
    assert!(
        stats1.range_requests > 0,
        "expected HTTP 206 Range reads beyond hotcache for >256 KiB segment; stats={stats1:?}"
    );
    assert_eq!(stats1.hotcaches_fetched, 1);

    // Second query reuses the immutable on-disk segment hotcache (0 hotcache fetches!).
    let (rep2, stats2) = memex::sync::cas::search_cloud(&reader_paths, &client, &req).unwrap();
    assert_eq!(rep2.hits.len(), 1);
    assert_eq!(
        stats2.hotcaches_fetched, 0,
        "immutable segment hotcache must be reused from local disk cache"
    );
}

#[test]
fn sqlite_metadata_tags_projects_deletions_memories_and_hub_vectors_sync() {
    use memex::index::SearchIndex;
    use memex::session_meta::SessionMetaStore;
    use memex::types::SourceKind;
    use memex::vector::VectorIndex;

    // 1. Hub mode: Mac A sets user-owned project override + tags + memory snapshot + vectors,
    //    pushes to Hub, Mac B pulls replica and receives metadata + vectors (Reg G parity!).
    let hub = TestHub::start(None);
    let mac_a = tempfile::tempdir().unwrap();
    let root_a = mac_a.path().join("memex");
    let claude_a = mac_a.path().join("claude");
    let codex_a = mac_a.path().join("codex");
    let sid_a = "dddddddd-1111-2222-3333-444444444444";
    write_claude_session(
        &claude_a,
        "-Users-dev-meta",
        sid_a,
        "/Users/dev/meta",
        "Check meta_sync_opal_token",
        "Confirmed meta_sync_opal_token.",
    );

    let paths_a = memex::config::Paths::new(Some(root_a.clone())).unwrap();
    paths_a.ensure_dirs().unwrap();
    let meta_store_a = SessionMetaStore::open(&paths_a.state).unwrap();
    meta_store_a
        .set_project(SourceKind::Claude, sid_a, "custom-opal-project")
        .unwrap();
    meta_store_a
        .add_tags(
            SourceKind::Claude,
            sid_a,
            &["incident".to_string(), "p0".to_string()],
        )
        .unwrap();
    drop(meta_store_a);
    // Write a REAL Claude memory file so `memex index` generates production `memory/documents.json`!
    let mem_dir = claude_a
        .join("projects")
        .join("-Users-dev-meta")
        .join("memory");
    fs::create_dir_all(&mem_dir).unwrap();
    fs::write(
        mem_dir.join("MEMORY.md"),
        "# Project Memory\n\nRemember opal architecture decision.\n",
    )
    .unwrap();

    run_ok(memex_cmd(mac_a.path(), &claude_a, &codex_a).args([
        "index",
        "--root",
        root_a.to_str().unwrap(),
    ]));
    // Attach real embeddings on Mac A so Hub vector shard parity is exercised too!
    let idx_a = SearchIndex::open_or_create(&paths_a.index).unwrap();
    let recs_a = idx_a.records_by_session_id(sid_a).unwrap();
    let mut vec_a =
        VectorIndex::open_or_create(&paths_a.vectors, 4, Some("hub-parity-embed-v1")).unwrap();
    for rec in &recs_a {
        vec_a.add(rec.doc_id, &[0.25, 0.75, 0.25, 0.5]).unwrap();
    }
    vec_a.save().unwrap();
    drop(idx_a);

    let push_a_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_a.path(), &claude_a, &codex_a)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-a")
            .args(["sync", "push", "--root", root_a.to_str().unwrap(), "--json"]),
    ))
    .unwrap();
    let mac_a_id = push_a_out["machine_id"].as_str().unwrap().to_string();

    // Hub `/v1/metadata` returns the project override, both tags, and memory snapshot;
    // Hub `/v1/vectors` returns the uploaded vector shard!
    let hub_client =
        memex::sync::client::HubClient::new(&hub.url, Some(hub.admin_token.clone())).unwrap();
    let hub_meta = hub_client.metadata().unwrap();
    assert_eq!(hub_meta.session_meta.projects.len(), 1);
    assert_eq!(hub_meta.session_meta.projects[0].machine_id, mac_a_id);
    assert_eq!(
        hub_meta.session_meta.projects[0].project,
        "custom-opal-project"
    );
    assert_eq!(hub_meta.session_meta.tags.len(), 2);
    assert_eq!(hub_meta.memories.len(), 1);
    assert!(hub_meta.memories[0].1.json.contains("Remember opal"));
    assert_eq!(hub_client.vectors().unwrap().len(), 1);

    // Mac B sets its own local assignment on the SAME session ID (testing P0.12 isolation!)
    // then pulls replica -> receives Mac A's metadata under `mac_a_id` without colliding with local!
    let mac_b = tempfile::tempdir().unwrap();
    let root_b = mac_b.path().join("memex");
    let claude_b = mac_b.path().join("claude");
    let codex_b = mac_b.path().join("codex");
    let paths_b = memex::config::Paths::new(Some(root_b.clone())).unwrap();
    paths_b.ensure_dirs().unwrap();
    let local_store_b = SessionMetaStore::open(&paths_b.state).unwrap();
    local_store_b
        .set_project(SourceKind::Claude, sid_a, "mac-b-own-project")
        .unwrap();
    local_store_b
        .add_tags(SourceKind::Claude, sid_a, &["mac-b-local".to_string()])
        .unwrap();
    drop(local_store_b);

    run_ok(
        memex_cmd(mac_b.path(), &claude_b, &codex_b)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_PULL_REPLICA", "1")
            .args([
                "sync",
                "pull-replica",
                "--root",
                root_b.to_str().unwrap(),
                "--json",
            ]),
    );
    let meta_store_b = SessionMetaStore::open(&paths_b.state).unwrap();
    let assigned_b = meta_store_b
        .assignment_for_machine(&mac_a_id, SourceKind::Claude, sid_a)
        .unwrap();
    assert_eq!(assigned_b.project.as_deref(), Some("custom-opal-project"));
    assert_eq!(assigned_b.tags, vec!["incident", "p0"]);
    // Mac B's own local assignment MUST remain completely isolated!
    let own_b = meta_store_b
        .own_assignment(SourceKind::Claude, sid_a)
        .unwrap();
    assert_eq!(own_b.project.as_deref(), Some("mac-b-own-project"));
    assert_eq!(own_b.tags, vec!["mac-b-local"]);
    drop(meta_store_b);
    let vec_b = VectorIndex::open(&paths_b.vectors).unwrap();
    assert_eq!(vec_b.len(), 2, "Hub pull-replica must import vector shards");

    // 2. P0 #13 / P0.12 regression: real `clear_project` and `remove_tags` tombstones propagate
    //    for Mac A's namespace WITHOUT erasing Mac B's own local assignment!
    let meta_store_a = SessionMetaStore::open(&paths_a.state).unwrap();
    assert!(
        meta_store_a
            .clear_project(SourceKind::Claude, sid_a)
            .unwrap()
    );
    assert_eq!(
        meta_store_a
            .remove_tags(SourceKind::Claude, sid_a, &["p0".to_string()])
            .unwrap(),
        vec!["p0"]
    );
    drop(meta_store_a);
    run_ok(
        memex_cmd(mac_a.path(), &claude_a, &codex_a)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-a")
            .args(["sync", "push", "--root", root_a.to_str().unwrap(), "--json"]),
    );
    run_ok(
        memex_cmd(mac_b.path(), &claude_b, &codex_b)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_PULL_REPLICA", "1")
            .args([
                "sync",
                "pull-replica",
                "--root",
                root_b.to_str().unwrap(),
                "--json",
            ]),
    );
    let meta_store_b = SessionMetaStore::open(&paths_b.state).unwrap();
    let assigned_b_after_del = meta_store_b
        .assignment_for_machine(&mac_a_id, SourceKind::Claude, sid_a)
        .unwrap();
    assert_eq!(
        assigned_b_after_del.project, None,
        "cleared project override must propagate to peers via tombstone"
    );
    assert_eq!(
        assigned_b_after_del.tags,
        vec!["incident"],
        "removed tag must propagate to peers via tombstone"
    );
    let own_b_after_del = meta_store_b
        .own_assignment(SourceKind::Claude, sid_a)
        .unwrap();
    assert_eq!(
        own_b_after_del.project.as_deref(),
        Some("mac-b-own-project"),
        "Mac A clearing project must NEVER delete Mac B's own assignment (P0.12)"
    );
    drop(meta_store_b);

    // Re-adding a previously deleted tag gets a newer monotonic timestamp (zero sleep needed!)
    let meta_store_a = SessionMetaStore::open(&paths_a.state).unwrap();
    assert_eq!(
        meta_store_a
            .add_tags(SourceKind::Claude, sid_a, &["p0".to_string()])
            .unwrap(),
        vec!["p0"]
    );
    drop(meta_store_a);
    run_ok(
        memex_cmd(mac_a.path(), &claude_a, &codex_a)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-a")
            .args(["sync", "push", "--root", root_a.to_str().unwrap(), "--json"]),
    );
    run_ok(
        memex_cmd(mac_b.path(), &claude_b, &codex_b)
            .env("MEMEX_SYNC_URL", &hub.url)
            .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
            .env("MEMEX_SYNC_PULL_REPLICA", "1")
            .args([
                "sync",
                "pull-replica",
                "--root",
                root_b.to_str().unwrap(),
                "--json",
            ]),
    );
    let meta_store_b = SessionMetaStore::open(&paths_b.state).unwrap();
    let assigned_b_readded = meta_store_b
        .assignment_for_machine(&mac_a_id, SourceKind::Claude, sid_a)
        .unwrap();
    assert_eq!(
        assigned_b_readded.tags,
        vec!["incident", "p0"],
        "re-added tag must survive prior deletion tombstone"
    );
}

#[test]
fn cloud_protocol_push_range_search_compact_and_vector_shard_sync() {
    use memex::config::{Paths, UserConfig};
    use memex::index::SearchIndex;
    use memex::sync::cas::{compact_cloud, push_to_cloud, search_cloud};
    use memex::sync::client::HubClient;
    use memex::sync::hub::{
        CloudCompactCommitRequest, CloudPushRequest, HubPruneRequest, HubSearchRequest,
    };
    use memex::sync::push::PushOptions;
    use memex::sync::replica::pull_replica;
    use memex::vector::VectorIndex;

    // Exercise the ACTUAL TypeScript Cloudflare Worker (`deploy/cloudflare/src/index.ts`)!
    let worker = TestCloudWorker::start();
    let client = HubClient::new(&worker.url, Some(worker.admin_token.clone())).unwrap();
    let health = client.health().unwrap();
    assert_eq!(health.backend.as_deref(), Some("cloudflare-do-r2"));
    assert!(health.server_epoch.is_some());

    // Even an empty `/v1/cloud/index` must deserialize cleanly (regression for missing `memex_version`).
    let empty_idx = client.cloud_index().unwrap();
    assert!(!empty_idx.memex_version.is_empty());
    assert!(empty_idx.server_epoch.is_some());

    // 1. Machine A: create & index a Claude session AND populate local VectorIndex embeddings.
    let mac_a = tempfile::tempdir().unwrap();
    let root_a = mac_a.path().join("memex");
    let claude_a = mac_a.path().join("claude");
    let codex_a = mac_a.path().join("codex");
    let sid_a = "eeeeeeee-1111-2222-3333-444444444444";
    let file_a = write_claude_session(
        &claude_a,
        "-Users-dev-cloud-a",
        sid_a,
        "/Users/dev/cloud-a",
        "Investigate cloud_do_r2_alpha_signal",
        "Confirmed cloud_do_r2_alpha_signal cleanly.",
    );
    run_ok(memex_cmd(mac_a.path(), &claude_a, &codex_a).args([
        "index",
        "--root",
        root_a.to_str().unwrap(),
    ]));

    let paths_a = Paths::new(Some(root_a.clone())).unwrap();
    let idx_a = SearchIndex::open_or_create(&paths_a.index).unwrap();
    let recs_a = idx_a.records_by_session_id(sid_a).unwrap();
    assert_eq!(recs_a.len(), 2);
    let mut vec_a =
        VectorIndex::open_or_create(&paths_a.vectors, 4, Some("test-cloud-embed-v1")).unwrap();
    for (i, rec) in recs_a.iter().enumerate() {
        let v = if i == 0 {
            [1.0_f32, 0.0, 0.0, 0.0]
        } else {
            [0.0_f32, 1.0, 0.0, 0.0]
        };
        vec_a.add(rec.doc_id, &v).unwrap();
    }
    vec_a.save().unwrap();
    drop(idx_a);

    let cfg_a = UserConfig::default();
    let opts_a = PushOptions {
        label: Some("mac-cloud-a".to_string()),
        group: Some("workstations".to_string()),
        ..Default::default()
    };
    let push_a1 = push_to_cloud(&paths_a, &cfg_a, &client, &opts_a).unwrap();
    assert_eq!(push_a1.sessions_total, 1);
    assert_eq!(push_a1.records_indexed, 2);

    // P0 #6 regression: retrying identical `op_id` on real TS Worker is idempotent (0 duplicate segs/logs!).
    let idemp_req = CloudPushRequest {
        op_id: Some("op_idempotent_regression_1".to_string()),
        memex_version: Some("0.41.0".to_string()),
        machine_id: "machine_idemp_regression".to_string(),
        label: "mac-cloud-idemp".to_string(),
        group: Some("workstations".to_string()),
        ephemeral: true,
        expected_incarnation: None,
        expected_revision: None,
        sessions: Vec::new(),
        session_records: Vec::new(),
        metadata: None,
        schema_fingerprint: None,
        segment: None,
        rewritten_scopes: Vec::new(),
        vector_shard: None,
    };
    let r1 = client.cloud_push(&idemp_req).unwrap();
    let r2 = client.cloud_push(&idemp_req).unwrap();
    assert_eq!(r1.records_indexed, r2.records_indexed);
    assert_eq!(r1.incarnation, r2.incarnation);
    assert_eq!(r1.revision, r2.revision);
    // Clean up the synthetic idempotency machine so later assertions see only Machine A + Sandbox B.
    client
        .prune(&HubPruneRequest {
            machine: Some("machine_idemp_regression".to_string()),
            ..Default::default()
        })
        .unwrap();

    // Append 1 new turn on Machine A, re-index locally, and push incrementally to `/v1/cloud/push`!
    {
        use std::io::Write;
        let mut f = fs::OpenOptions::new().append(true).open(&file_a).unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "type": "user",
                "uuid": format!("{sid_a}-u2"),
                "sessionId": sid_a,
                "cwd": "/Users/dev/cloud-a",
                "timestamp": "2026-04-12T10:08:00Z",
                "message": { "role": "user", "content": "Follow-up cloud_do_r2_beta_delta" }
            })
        )
        .unwrap();
    }
    run_ok(memex_cmd(mac_a.path(), &claude_a, &codex_a).args([
        "index",
        "--root",
        root_a.to_str().unwrap(),
    ]));
    let push_a2 = push_to_cloud(&paths_a, &cfg_a, &client, &opts_a).unwrap();
    assert_eq!(push_a2.delta_chunks_uploaded, 1);
    assert_eq!(push_a2.incremental_sessions, 1);
    assert_eq!(push_a2.records_indexed, 1);

    // 2. Sandbox B pushes a separate session to `/v1/cloud/push` (so we have 3 small segments!).
    let sb = tempfile::tempdir().unwrap();
    let root_sb = sb.path().join("memex");
    let claude_sb = sb.path().join("claude");
    let codex_sb = sb.path().join("codex");
    let sid_sb = "ffffffff-1111-2222-3333-444444444444";
    write_claude_session(
        &claude_sb,
        "-workspace-sb",
        sid_sb,
        "/workspace/sb",
        "Sandbox checking cloud_sandbox_gamma_marker",
        "Confirmed cloud_sandbox_gamma_marker ok.",
    );
    run_ok(memex_cmd(sb.path(), &claude_sb, &codex_sb).args([
        "index",
        "--root",
        root_sb.to_str().unwrap(),
    ]));
    let paths_sb = Paths::new(Some(root_sb)).unwrap();
    let opts_sb = PushOptions {
        label: Some("sb-cloud-1".to_string()),
        group: Some("sandboxes".to_string()),
        ephemeral: true,
        ..Default::default()
    };
    let push_sb = push_to_cloud(&paths_sb, &UserConfig::default(), &client, &opts_sb).unwrap();
    assert_eq!(push_sb.records_indexed, 2);

    // Verify 3 live segments and 1 content-addressed vector shard registered in real TS Worker.
    let cloud_manifest = client.cloud_index().unwrap();
    assert_eq!(cloud_manifest.segments.len(), 3);
    let vector_shards = client.vectors().unwrap();
    assert_eq!(vector_shards.len(), 1);
    assert_eq!(vector_shards[0].model, "test-cloud-embed-v1");
    assert_eq!(vector_shards[0].vector_count, 2);

    // P0 #12 regression: empty prune selector is rejected with 400 on real TS Worker!
    assert!(
        client
            .prune(&HubPruneRequest {
                machine: Some("".to_string()),
                dry_run: true,
                ..Default::default()
            })
            .is_err(),
        "empty machine selector must be rejected by Cloudflare Worker"
    );

    // 3. Search via `/v1/cloud/index` + authenticated HTTP `Range` GETs (`/v1/r2/*` `206 Partial Content`)!
    let reader = tempfile::tempdir().unwrap();
    let reader_paths = Paths::new(Some(reader.path().join("memex"))).unwrap();
    let req_alpha = HubSearchRequest {
        query: "cloud_do_r2_alpha_signal".to_string(),
        machines: Vec::new(),
        group: None,
        project: None,
        roles: Vec::new(),
        tool: None,
        session_id: None,
        source: None,
        since: None,
        until: None,
        limit: 10,
    };
    let (rep1, stats1) = search_cloud(&reader_paths, &client, &req_alpha).unwrap();
    assert_eq!(rep1.hits.len(), 2);
    assert_eq!(rep1.hits[0].machine_label, "mac-cloud-a");
    assert_eq!(stats1.hotcaches_fetched, 3);

    // Warm search reuses immutable on-disk per-segment hotcaches (0 hotcache fetches!).
    let (rep2, stats2) = search_cloud(&reader_paths, &client, &req_alpha).unwrap();
    assert_eq!(rep2.hits.len(), 2);
    assert_eq!(stats2.hotcaches_fetched, 0);

    // Also finds the sandbox hit across the same unified index!
    let mut req_sb = req_alpha.clone();
    req_sb.query = "cloud_sandbox_gamma_marker".to_string();
    let (rep_sb, _) = search_cloud(&reader_paths, &client, &req_sb).unwrap();
    assert_eq!(rep_sb.hits.len(), 2);
    assert_eq!(rep_sb.hits[0].machine_label, "sb-cloud-1");

    // P0 #2 regression: simulate stale compaction (`base_generation` older than a newly added
    // tombstone) -> real TS Worker MUST reject with 409 (`Ok(None)`) so deleted docs never resurrect!
    let stale_base_gen = cloud_manifest.generation;
    let prune_sb = client
        .prune(&HubPruneRequest {
            machine: Some("sb-cloud-1".to_string()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(prune_sb.machines_deleted.len(), 1);

    let stale_commit = client
        .cloud_compact_commit(&CloudCompactCommitRequest {
            base_generation: Some(stale_base_gen),
            schema_fingerprint: Some(cloud_manifest.schema_fingerprint.clone()),
            peer_ids: cloud_manifest
                .segments
                .iter()
                .map(|s| s.segment_id.clone())
                .collect(),
            merged_segment: None,
            allow_empty_merge: true,
            gc_grace_ms: Some(0),
        })
        .unwrap();
    assert!(
        stale_commit.is_none(),
        "stale compaction after a new tombstone must return 409 Conflict (Ok(None))"
    );

    // 4. Fresh compact via `/v1/cloud/compact/commit` succeeds, drops pruned sandbox's 2 docs,
    // merges 3 -> 1, and deletes retired segments from R2 when grace=0!
    let compact_rep = compact_cloud(&client, true, 0).unwrap();
    assert_eq!(compact_rep.segments_before, 3);
    assert_eq!(compact_rep.peers_merged, 3);
    assert_eq!(compact_rep.segments_after, 1);
    assert_eq!(compact_rep.docs_dropped_by_tombstones, 2);
    assert_eq!(compact_rep.retired_segments_deleted, 3);
    assert!(compact_rep.retired_objects_deleted >= 6);

    // Search after compaction still finds Mac A's delta turn AND excludes pruned Sandbox B!
    let mut req_beta = req_alpha.clone();
    req_beta.query = "cloud_do_r2_beta_delta".to_string();
    let (rep_beta, _) = search_cloud(&reader_paths, &client, &req_beta).unwrap();
    assert_eq!(rep_beta.hits.len(), 1);
    let (rep_sb_after, _) = search_cloud(&reader_paths, &client, &req_sb).unwrap();
    assert!(rep_sb_after.hits.is_empty());

    // P0 #12 regression: finite prune tombstone allows a pruned machine ID to re-push later
    // and its NEW session IS visible!
    let sid_sb2 = "abababab-1111-2222-3333-444444444444";
    write_claude_session(
        &claude_sb,
        "-workspace-sb",
        sid_sb2,
        "/workspace/sb",
        "Fresh cloud_sandbox_reborn_signal",
        "Confirmed cloud_sandbox_reborn_signal ok.",
    );
    run_ok(memex_cmd(sb.path(), &claude_sb, &codex_sb).args([
        "index",
        "--root",
        paths_sb.root.to_str().unwrap(),
    ]));
    let opts_sb_reborn = PushOptions {
        label: Some("sb-cloud-reborn".to_string()),
        group: Some("sandboxes".to_string()),
        ..Default::default()
    };
    push_to_cloud(&paths_sb, &UserConfig::default(), &client, &opts_sb_reborn).unwrap();
    let mut req_reborn = req_alpha.clone();
    req_reborn.query = "cloud_sandbox_reborn_signal".to_string();
    let (rep_reborn, _) = search_cloud(&reader_paths, &client, &req_reborn).unwrap();
    assert_eq!(
        rep_reborn.hits.len(),
        2,
        "re-pushed session after finite prune tombstone must be searchable"
    );

    // 5. Offline Mac B runs `pull_replica` -> pulls `record_log` (including prune deletion event!)
    // AND imports Mac A's content-addressed vector shard from `/v1/r2/vectors/<sha>.zst` with ZERO local inference!
    let mac_b = tempfile::tempdir().unwrap();
    let paths_b = Paths::new(Some(mac_b.path().join("memex"))).unwrap();
    paths_b.ensure_dirs().unwrap();
    let rep_b = pull_replica(&paths_b, &client, false, Some("mac-cloud-b")).unwrap();
    assert!(rep_b.records_applied >= 3);

    let vec_b = VectorIndex::open(&paths_b.vectors).unwrap();
    assert_eq!(
        vec_b.len(),
        2,
        "Mac B must import both embeddings from Mac A's vector shard without running local inference"
    );
    let vec_hits = vec_b.search(&[1.0, 0.0, 0.0, 0.0], 5).unwrap();
    assert!(!vec_hits.is_empty());

    // P0 #3 regression: multi-tenant R2 isolation — `?tenant=other` force-sweep NEVER touches default tenant!
    let other_client = HubClient::new(
        &format!("{}?tenant=other", worker.url),
        Some(worker.admin_token.clone()),
    )
    .unwrap();
    let other_sweep = other_client
        .prune(&HubPruneRequest {
            sweep_orphans: true,
            force_sweep: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        other_sweep.objects_deleted, 0,
        "tenant=other orphan sweep must never delete default tenant's R2 blobs"
    );
}

#[test]
fn cloudflare_backend_native_federation_without_rpc_and_push_vectors_cli() {
    use memex::config::Paths;
    use memex::index::SearchIndex;
    use memex::vector::VectorIndex;

    // Exercise the ACTUAL TypeScript Cloudflare Worker (`deploy/cloudflare/src/index.ts`, no `/v1/rpc`)!
    let cloud = TestCloudWorker::start();
    let client =
        memex::sync::client::HubClient::new(&cloud.url, Some(cloud.admin_token.clone())).unwrap();
    assert!(client.is_cloud_backend().unwrap());
    assert!(
        client.rpc_raw(b"{}", Duration::from_secs(2)).is_err(),
        "/v1/rpc must return 404 on the real Cloudflare Worker"
    );

    // 1. Mac A pushes via plain `memex sync push` (auto-routes to `/v1/cloud/push`!).
    let mac_a = tempfile::tempdir().unwrap();
    let root_a = mac_a.path().join("memex");
    let claude_a = mac_a.path().join("claude");
    let codex_a = mac_a.path().join("codex");
    let sid = "12121212-3434-5656-7878-909090909090";
    write_claude_session(
        &claude_a,
        "-Users-dev-cf-fed",
        sid,
        "/Users/dev/cf-fed",
        "Check cloudflare_native_fed_sapphire",
        "Confirmed cloudflare_native_fed_sapphire cleanly.",
    );
    let push_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_a.path(), &claude_a, &codex_a)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .env("MEMEX_SYNC_LABEL", "mac-cf-a")
            .args(["sync", "push", "--root", root_a.to_str().unwrap(), "--json"]),
    ))
    .unwrap();
    assert_eq!(push_out["records_indexed"].as_u64(), Some(2));

    // 2. Fresh reader runs NATIVE federation commands (`search`, `sessions --source claude`, `show`, `context`)
    // WITHOUT `--remote` and WITHOUT `/v1/rpc` — all served via Range-read `CasRemoteDirectory`!
    let reader = tempfile::tempdir().unwrap();
    let reader_root = reader.path().join("memex");
    let reader_claude = reader.path().join("claude");
    let reader_codex = reader.path().join("codex");

    let search_hits: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .args([
                "search",
                "cloudflare_native_fed_sapphire",
                "--format",
                "json",
                "--root",
                reader_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    let hits = search_hits.as_array().unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0]["machine"], "hub");
    let record_id = hits[0]["record_id"].as_str().unwrap().to_string();

    // Verify corrected `(source, project)` parameter order on native `memex sessions --source claude`!
    let sessions_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .args([
                "sessions",
                "--machine",
                "hub",
                "--source",
                "claude",
                "--format",
                "json",
                "--root",
                reader_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert!(
        sessions_out.to_string().contains(sid),
        "native `memex sessions --machine hub --source claude` must list Cloudflare DO sessions; got {sessions_out}"
    );

    let show_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .args([
                "show",
                "--record-id",
                &record_id,
                "--machine",
                "hub",
                "--format",
                "json",
                "--root",
                reader_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert!(
        show_out
            .to_string()
            .contains("cloudflare_native_fed_sapphire")
    );

    let ctx_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .args([
                "context",
                "--record-id",
                &record_id,
                "--machine",
                "hub",
                "--format",
                "json",
                "--root",
                reader_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    assert!(
        ctx_out
            .to_string()
            .contains("cloudflare_native_fed_sapphire")
    );

    // 3. Simulate Modal embedding worker: pull-replica -> compute embeddings -> `memex sync push-vectors`!
    let modal_worker = tempfile::tempdir().unwrap();
    let modal_root = modal_worker.path().join("memex");
    let modal_claude = modal_worker.path().join("claude");
    let modal_codex = modal_worker.path().join("codex");
    run_ok(
        memex_cmd(modal_worker.path(), &modal_claude, &modal_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .env("MEMEX_SYNC_PULL_REPLICA", "1")
            .args([
                "sync",
                "pull-replica",
                "--root",
                modal_root.to_str().unwrap(),
                "--json",
            ]),
    );

    let modal_paths = Paths::new(Some(modal_root.clone())).unwrap();
    let modal_idx = SearchIndex::open_or_create(&modal_paths.index).unwrap();
    let modal_recs = modal_idx.records_by_session_id(sid).unwrap();
    assert_eq!(modal_recs.len(), 2);
    let mut modal_vecs =
        VectorIndex::open_or_create(&modal_paths.vectors, 4, Some("modal-bge-test-v1")).unwrap();
    for rec in &modal_recs {
        modal_vecs.add(rec.doc_id, &[0.5, 0.5, 0.5, 0.5]).unwrap();
    }
    modal_vecs.save().unwrap();
    drop(modal_idx);

    let shard_json: Value = serde_json::from_str(&run_ok(
        memex_cmd(modal_worker.path(), &modal_claude, &modal_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .args([
                "sync",
                "push-vectors",
                "--root",
                modal_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(shard_json["model"], "modal-bge-test-v1");
    assert_eq!(shard_json["vector_count"].as_u64(), Some(2));
    assert_eq!(client.vectors().unwrap().len(), 1);
}

#[test]
fn pass3_hardening_regressions_tombstones_aba_opid_like_and_ambiguous_prune() {
    use memex::analytics::{AnalyticsStore, analytics_path};
    use memex::config::{Paths, UserConfig};
    use memex::sync::cas::push_to_cloud;
    use memex::sync::client::HubClient;
    use memex::sync::hub::{CloudCompactCommitRequest, HubPruneRequest};
    use memex::sync::push::PushOptions;
    use memex::sync::replica::pull_replica;

    // 1. Reg A + Reg D: Real Cloudflare Worker `MemexHubDO` upgrades legacy DO SQLite schemas
    //    (missing `memex_version`, `server_epoch`, `deleted`, `records_r2_key`, legacy MAX_SAFE_INTEGER
    //    tombstone) AND returns HTTP 500 when a spilled R2 record_log object is missing!
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let worker_script = manifest_dir.join("deploy/cloudflare/src/index.ts");
    let node_check = Command::new("node")
        .args([
            "--input-type=module",
            "-e",
            &format!(
                r#"
import {{ DatabaseSync }} from 'node:sqlite';
import {{ MemexHubDO }} from 'file://{}';

class FreshSql {{
  constructor() {{
    this.db = new DatabaseSync(':memory:');
  }}
  exec(q, ...b) {{
    if (b.length === 0 && q.includes(';') && !q.trim().toUpperCase().startsWith('SELECT')) {{
      this.db.exec(q);
      return {{ rowsWritten: 0, toArray: () => [], one: () => {{ throw new Error('no rows'); }} }};
    }}
    const s = this.db.prepare(q);
    const up = q.trim().toUpperCase();
    if (up.startsWith('SELECT') || up.startsWith('PRAGMA')) {{
      const rows = s.all(...b).map(r => ({{ ...r }}));
      return {{ rowsWritten: 0, toArray: () => rows, one: () => rows[0] }};
    }}
    const info = s.run(...b);
    return {{ rowsWritten: Number(info.changes ?? 0), toArray: () => [], one: () => {{ throw new Error('no rows'); }} }};
  }}
}}

const emptyR2 = {{ get: async () => null, head: async () => null, put: async () => {{}}, delete: async () => {{}}, list: async () => ({{ objects: [], truncated: false }}) }};
const sql = new FreshSql();
const doInst = new MemexHubDO({{ storage: {{ sql }} }}, {{ BOOTSTRAP_ADMIN_TOKEN: 'tok', MEMEX_R2: emptyR2 }});

const h = await (await doInst.fetch(new Request('https://x/v1/health'))).json();
if (!h.ok || !h.server_epoch || !h.version) throw new Error('health check failed: ' + JSON.stringify(h));

// Reg D: Missing R2 spill object MUST return HTTP 500, never silently return []!
sql.exec("INSERT INTO record_log (machine_id, source, session_id, cwd, incremental, deleted, records_json, records_r2_key, created_ms) VALUES ('m1', 'claude', 's1', NULL, 0, 0, '[]', 'records/missing.json', 1)");
const recResp = await doInst.fetch(new Request('https://x/v1/records?since=0', {{ headers: {{ Authorization: 'Bearer tok' }} }}));
if (recResp.status !== 500) throw new Error('expected 500 on missing R2 spill, got ' + recResp.status);
console.log('OK');
"#,
                worker_script.display()
            ),
        ])
        .output()
        .expect("run node DO health / missing spill check");
    assert!(
        node_check.status.success(),
        "DO upgrade / missing spill check failed: {}",
        String::from_utf8_lossy(&node_check.stderr)
    );

    // 2. P0 #11 + P0 #2 + Reg C (A -> B -> A) + P0 #12 on REAL Cloudflare Worker:
    let cloud = TestCloudWorker::start();
    let client = HubClient::new(&cloud.url, Some(cloud.admin_token.clone())).unwrap();

    // Machine A pushes gen-1 session S1
    let mac_a = tempfile::tempdir().unwrap();
    let root_a = mac_a.path().join("memex");
    let claude_a = mac_a.path().join("claude");
    let codex_a = mac_a.path().join("codex");
    let sid_1 = "1111aaaa-2222-3333-4444-555555555555";
    write_claude_session(
        &claude_a,
        "-Users-dev-tomb-a",
        sid_1,
        "/Users/dev/tomb-a",
        "Gen1_tombstone_target_obsidian",
        "Confirmed Gen1_tombstone_target_obsidian.",
    );
    run_ok(memex_cmd(mac_a.path(), &claude_a, &codex_a).args([
        "index",
        "--root",
        root_a.to_str().unwrap(),
    ]));
    let paths_a = Paths::new(Some(root_a.clone())).unwrap();
    let mut opts_a = PushOptions {
        label: Some("alpha-label".to_string()),
        ..Default::default()
    };
    push_to_cloud(&paths_a, &UserConfig::default(), &client, &opts_a).unwrap();

    // Verify A -> B -> A state transition on Cloudflare Worker (not blocked by stale op_id!)
    opts_a.label = Some("beta-label".to_string());
    push_to_cloud(&paths_a, &UserConfig::default(), &client, &opts_a).unwrap();
    assert_eq!(
        client.machines(None, true).unwrap().machines[0].label,
        "beta-label"
    );
    opts_a.label = Some("alpha-label".to_string());
    push_to_cloud(&paths_a, &UserConfig::default(), &client, &opts_a).unwrap();
    assert_eq!(
        client.machines(None, true).unwrap().machines[0].label,
        "alpha-label",
        "A -> B -> A label transition must update remote label back to alpha-label"
    );

    // Record gen-1's record_id via native federation before pruning Machine A!
    let reader = tempfile::tempdir().unwrap();
    let reader_root = reader.path().join("memex");
    let reader_claude = reader.path().join("claude");
    let reader_codex = reader.path().join("codex");
    let pre_hits: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .args([
                "search",
                "Gen1_tombstone_target_obsidian",
                "--format",
                "json",
                "--root",
                reader_root.to_str().unwrap(),
            ]),
    ))
    .unwrap();
    let gen1_record_id = pre_hits[0]["record_id"].as_str().unwrap().to_string();

    // P0 #2 regression: missing `base_generation` when `peer_ids` non-empty MUST return 400!
    let idx_now = client.cloud_index().unwrap();
    assert!(
        client
            .cloud_compact_commit(&CloudCompactCommitRequest {
                base_generation: None,
                schema_fingerprint: Some(idx_now.schema_fingerprint.clone()),
                peer_ids: vec![idx_now.segments[0].segment_id.clone()],
                merged_segment: None,
                allow_empty_merge: false,
                gc_grace_ms: Some(0),
            })
            .is_err(),
        "compact/commit without base_generation must fail with 400"
    );

    // Prune Machine A -> creates gen-2 tombstone (`replaced_at_gen = 2`)
    client
        .prune(&HubPruneRequest {
            machine: Some("alpha-label".to_string()),
            ..Default::default()
        })
        .unwrap();

    // Machine B pushes gen-3 session S2 (so `max_seg_gen = 3 > 2` BEFORE compaction!)
    let mac_b = tempfile::tempdir().unwrap();
    let root_b = mac_b.path().join("memex");
    let claude_b = mac_b.path().join("claude");
    let codex_b = mac_b.path().join("codex");
    let sid_2 = "2222bbbb-2222-3333-4444-555555555555";
    write_claude_session(
        &claude_b,
        "-Users-dev-tomb-b",
        sid_2,
        "/Users/dev/tomb-b",
        "Gen3_live_session_emerald",
        "Confirmed Gen3_live_session_emerald.",
    );
    run_ok(
        memex_cmd(mac_b.path(), &claude_b, &codex_b)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .env("MEMEX_SYNC_LABEL", "dup-label")
            .args(["sync", "push", "--root", root_b.to_str().unwrap(), "--json"]),
    );

    // P0 #11 check: BEFORE compaction, gen-1 doc MUST stay hidden across `show`, `context`, AND `session`
    // even though gen-3 > tombstone gen-2!
    let show_gen1 = memex_cmd(reader.path(), &reader_claude, &reader_codex)
        .env("MEMEX_SYNC_URL", &cloud.url)
        .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
        .args([
            "show",
            "--record-id",
            &gen1_record_id,
            "--machine",
            "hub",
            "--format",
            "json",
            "--root",
            reader_root.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !show_gen1.status.success(),
        "tombstoned gen-1 doc must NOT reappear in `show` after gen-3 push"
    );

    let ctx_gen1 = memex_cmd(reader.path(), &reader_claude, &reader_codex)
        .env("MEMEX_SYNC_URL", &cloud.url)
        .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
        .args([
            "context",
            "--record-id",
            &gen1_record_id,
            "--machine",
            "hub",
            "--format",
            "json",
            "--root",
            reader_root.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !ctx_gen1.status.success(),
        "tombstoned gen-1 doc must NOT reappear in `context` after gen-3 push"
    );

    // P0 #12 regression: second machine with identical label `dup-label` -> pruning by ambiguous label fails!
    let mac_c = tempfile::tempdir().unwrap();
    let root_c = mac_c.path().join("memex");
    let claude_c = mac_c.path().join("claude");
    let codex_c = mac_c.path().join("codex");
    write_claude_session(
        &claude_c,
        "-Users-dev-tomb-c",
        "3333cccc-2222-3333-4444-555555555555",
        "/Users/dev/tomb-c",
        "Duplicate label check",
        "Confirmed duplicate label check.",
    );
    run_ok(
        memex_cmd(mac_c.path(), &claude_c, &codex_c)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .env("MEMEX_SYNC_LABEL", "dup-label")
            .args(["sync", "push", "--root", root_c.to_str().unwrap(), "--json"]),
    );
    assert!(
        client
            .prune(&HubPruneRequest {
                machine: Some("dup-label".to_string()),
                ..Default::default()
            })
            .is_err(),
        "ambiguous machine label prune must be rejected with HTTP 400"
    );

    // 3. P0 #10 + Reg H + Reg B on Rust Hub:
    //    Underscore machine IDs (`sb_1` vs `sb-1` vs `SB_1`) must NEVER collide on replica prune!
    let hub = TestHub::start(None);
    let hub_client = HubClient::new(&hub.url, Some(hub.admin_token.clone())).unwrap();
    let ids = [
        (
            "sb_1",
            "aaaa1111-1111-2222-3333-444444444444",
            "needle_sb_underscore_1",
        ),
        (
            "sb-1",
            "bbbb2222-1111-2222-3333-444444444444",
            "needle_sb_hyphen_1",
        ),
        (
            "SB_1",
            "cccc3333-1111-2222-3333-444444444444",
            "needle_sb_upper_1",
        ),
    ];
    for (mid, sid, needle) in ids {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("memex");
        let claude = dir.path().join("claude");
        let codex = dir.path().join("codex");
        write_claude_session(
            &claude,
            "-Users-dev-iso",
            sid,
            "/Users/dev/iso",
            needle,
            "ok",
        );
        run_ok(
            memex_cmd(dir.path(), &claude, &codex)
                .env("MEMEX_SYNC_URL", &hub.url)
                .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
                .env("MEMEX_SYNC_MACHINE_ID", mid)
                .env("MEMEX_SYNC_LABEL", format!("lbl-{mid}"))
                .args(["sync", "push", "--root", root.to_str().unwrap(), "--json"]),
        );
    }

    // Fresh replica pulls all 3 machines -> analytics store MUST be marked complete (Reg H)!
    let rep_dir = tempfile::tempdir().unwrap();
    let rep_paths = Paths::new(Some(rep_dir.path().join("memex"))).unwrap();
    rep_paths.ensure_dirs().unwrap();
    let pull1 = pull_replica(&rep_paths, &hub_client, false, Some("replica-iso")).unwrap();
    assert_eq!(pull1.records_applied, 6);
    assert!(
        AnalyticsStore::open_read_only(analytics_path(&rep_paths.state))
            .unwrap()
            .complete()
            .unwrap(),
        "fresh replica analytics cache must be marked complete for `memex sql`"
    );

    // Prune `sb_1` on Hub -> pull replica -> ONLY `sb_1` deleted; `sb-1` and `SB_1` survive!
    hub_client
        .prune(&HubPruneRequest {
            machine: Some("sb_1".to_string()),
            ..Default::default()
        })
        .unwrap();
    pull_replica(&rep_paths, &hub_client, false, Some("replica-iso")).unwrap();
    let rep_idx = memex::index::SearchIndex::open_or_create(&rep_paths.index).unwrap();
    assert!(
        rep_idx.records_by_session_id(ids[0].1).unwrap().is_empty(),
        "sb_1 must be purged"
    );
    assert_eq!(
        rep_idx.records_by_session_id(ids[1].1).unwrap().len(),
        2,
        "sb-1 must NOT be touched when pruning sb_1"
    );
    assert_eq!(
        rep_idx.records_by_session_id(ids[2].1).unwrap().len(),
        2,
        "SB_1 must NOT be touched when pruning sb_1"
    );
    drop(rep_idx);

    // Prune remaining two machines -> replica clears `has_applied_foreign_records` so next pull is idle!
    hub_client
        .prune(&HubPruneRequest {
            machine: Some("sb-1".to_string()),
            ..Default::default()
        })
        .unwrap();
    hub_client
        .prune(&HubPruneRequest {
            machine: Some("SB_1".to_string()),
            ..Default::default()
        })
        .unwrap();
    pull_replica(&rep_paths, &hub_client, false, Some("replica-iso")).unwrap();
    let idle_after_empty =
        pull_replica(&rep_paths, &hub_client, false, Some("replica-iso")).unwrap();
    assert!(
        idle_after_empty.up_to_date && idle_after_empty.entries_applied == 0,
        "pruning last foreign machine must NOT cause infinite replay from seq 0"
    );
}

fn simple_search_req(query: &str) -> memex::sync::hub::HubSearchRequest {
    memex::sync::hub::HubSearchRequest {
        query: query.to_string(),
        machines: Vec::new(),
        group: None,
        project: None,
        roles: Vec::new(),
        tool: None,
        session_id: None,
        source: None,
        since: None,
        until: None,
        limit: 10,
    }
}

#[test]
fn pass4_hardening_hub_replica_metadata_and_crash_recovery() {
    use memex::config::Paths;
    use memex::session_meta::SessionMetaStore;
    use memex::sync::client::HubClient;
    use memex::sync::hub::{HubPruneRequest, HubPushRequest};
    use memex::sync::manifest::{ArchivedFile, ArchivedSession};
    use memex::sync::meta::{export_session_meta, merge_session_meta};
    use memex::sync::replica::pull_replica;
    use memex::types::SourceKind;

    // 1. P0.11 — Same-millisecond metadata add -> remove -> re-add (ZERO sleep!)
    {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let paths_a = Paths::new(Some(dir_a.path().join("memex"))).unwrap();
        let paths_b = Paths::new(Some(dir_b.path().join("memex"))).unwrap();
        paths_a.ensure_dirs().unwrap();
        paths_b.ensure_dirs().unwrap();

        let store_a = SessionMetaStore::open(&paths_a.state).unwrap();
        let sid = "meta-same-ms-1";
        store_a
            .add_tags(SourceKind::Claude, sid, &["rapid".to_string()])
            .unwrap();
        store_a
            .remove_tags(SourceKind::Claude, sid, &["rapid".to_string()])
            .unwrap();
        let meta_removed = export_session_meta(&paths_a).unwrap();
        merge_session_meta(&paths_b, &meta_removed).unwrap();

        // Immediately re-add WITHOUT any sleep: monotonic clock MUST strictly beat tombstone!
        store_a
            .add_tags(SourceKind::Claude, sid, &["rapid".to_string()])
            .unwrap();
        let meta_readded = export_session_meta(&paths_a).unwrap();
        merge_session_meta(&paths_b, &meta_readded).unwrap();

        let store_b = SessionMetaStore::open(&paths_b.state).unwrap();
        let live_b = store_b.own_assignment(SourceKind::Claude, sid).unwrap();
        assert_eq!(
            live_b.tags,
            vec!["rapid".to_string()],
            "same-ms tag re-add must strictly supersede prior tombstone as a LIVE tag on replica"
        );
        let exported_b = export_session_meta(&paths_b).unwrap();
        assert!(
            exported_b
                .tags
                .iter()
                .any(|t| t.session_id == sid && t.tag == "rapid" && !t.deleted),
            "exported replica metadata must show `rapid` with deleted=false"
        );
        assert!(
            !exported_b
                .tags
                .iter()
                .any(|t| t.session_id == sid && t.tag == "rapid" && t.deleted),
            "no stale tombstone for `rapid` may survive after same-ms re-add"
        );
    }

    // 2. P0.1 + P0.2 + P0.3 + P0.4 + P0.5 + P0.6 + P0.7 + P0.8 on Rust Hub
    let mut hub = TestHub::start(None);
    let hub_url = hub.url.clone();
    let admin_token = hub.admin_token.clone();
    let client = HubClient::new(&hub_url, Some(admin_token.clone())).unwrap();

    // P0.1: two machines: (id="alpha", label="workstation", group="g1") and (id="beta", label="alpha", group="g2")
    for (mid, lbl, grp, sid, text) in [
        (
            "alpha",
            "workstation",
            "g1",
            "1111aaaa-aaaa-bbbb-cccc-111111111111",
            "alpha_prune_target",
        ),
        (
            "beta",
            "alpha",
            "g2",
            "2222bbbb-aaaa-bbbb-cccc-222222222222",
            "beta_must_survive_prune",
        ),
    ] {
        let d = tempfile::tempdir().unwrap();
        let r = d.path().join("memex");
        let c = d.path().join("claude");
        let x = d.path().join("codex");
        write_claude_session(&c, "-Users-dev-p01", sid, "/Users/dev/p01", text, "ok");
        run_ok(
            memex_cmd(d.path(), &c, &x)
                .env("MEMEX_SYNC_URL", &hub_url)
                .env("MEMEX_SYNC_TOKEN", &admin_token)
                .env("MEMEX_SYNC_MACHINE_ID", mid)
                .env("MEMEX_SYNC_LABEL", lbl)
                .args([
                    "sync",
                    "push",
                    "--group",
                    grp,
                    "--root",
                    r.to_str().unwrap(),
                    "--json",
                ]),
        );
    }

    // Filtered prune with exact machine ID excluded by group MUST NOT fall through to `beta` (label="alpha")!
    let excluded_prune = client
        .prune(&HubPruneRequest {
            op_id: Some("op_prune_excluded_1".to_string()),
            machine: Some("alpha".to_string()),
            group: Some("g2".to_string()),
            ..Default::default()
        })
        .unwrap();
    assert!(
        excluded_prune.machines_deleted.is_empty(),
        "exact machine_id excluded by --group must NOT fall through to another machine's label"
    );

    // Idempotent prune retry: same `op_id` deletes `alpha` once and replaying it MUST NOT delete `beta`!
    let prune_req = HubPruneRequest {
        op_id: Some("op_prune_idempotent_alpha".to_string()),
        machine: Some("alpha".to_string()),
        ..Default::default()
    };
    let pr1 = client.prune(&prune_req).unwrap();
    assert_eq!(pr1.machines_deleted, vec!["alpha".to_string()]);
    let pr2 = client.prune(&prune_req).unwrap();
    assert_eq!(pr2.machines_deleted, vec!["alpha".to_string()]);
    let remaining_machines = client.machines(None, true).unwrap();
    assert!(
        remaining_machines
            .machines
            .iter()
            .any(|m| m.machine_id == "beta"),
        "retrying prune with same op_id must NOT delete beta whose label matches alpha"
    );

    // P0.2: commit referencing a nonexistent blob SHA MUST be rejected (HTTP 409)!
    let missing_blob_err = client.push(&HubPushRequest {
        op_id: Some("op_missing_blob_1".to_string()),
        machine_id: "ghost-machine".to_string(),
        label: "ghost".to_string(),
        group: None,
        ephemeral: true,
        expected_incarnation: None,
        expected_revision: None,
        sessions: vec![ArchivedSession {
            source: "claude".to_string(),
            session_id: "ghost-ses-1".to_string(),
            title: None,
            project: None,
            cwd: None,
            repo_project: None,
            git_root: None,
            git_common_dir: None,
            conversation_kind: None,
            parent_session_id: None,
            started_at: 1,
            last_at: 2,
            message_count: 1,
            files: vec![ArchivedFile {
                origin_path: "/tmp/ghost.jsonl".to_string(),
                rel_hint: None,
                sha256: "a".repeat(64),
                blob_key: format!("blobs/{}.zst", "a".repeat(64)),
                raw_size: 10,
                compressed_size: 10,
                mtime_ms: 1,
                compressed_origin: false,
                chunks: Vec::new(),
            }],
        }],
        session_records: Vec::new(),
        metadata: None,
        vector_shard: None,
    });
    assert!(
        missing_blob_err.is_err(),
        "Hub must reject push referencing missing blob SHA (409 Conflict)"
    );

    // P0.6 (`--no-index` record-derived fingerprint) + P0.7 (coherent replica crash replay)
    // + P0.4/P0.5 (lost-ack pending_op + prune invalidation) + P0.8 (case-sensitive exclude_machine)
    let pub_dir = tempfile::tempdir().unwrap();
    let pub_root = pub_dir.path().join("memex");
    let pub_claude = pub_dir.path().join("claude");
    let pub_codex = pub_dir.path().join("codex");
    let sid_p6 = "6666aaaa-1111-2222-3333-444444444444";
    let file_p6 = write_claude_session(
        &pub_claude,
        "-Users-dev-p6",
        sid_p6,
        "/Users/dev/p6",
        "turn_alpha_pass4_baseline",
        "ok alpha",
    );
    let baseline_bytes = fs::read(&file_p6).unwrap();

    // Use uppercase machine ID `SB_CASE_1` so lowercase replica `sb_case_1` tests P0.8 too!
    run_ok(
        memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &admin_token)
            .env("MEMEX_SYNC_MACHINE_ID", "SB_CASE_1")
            .env("MEMEX_SYNC_LABEL", "pub-case")
            .args([
                "sync",
                "push",
                "--root",
                pub_root.to_str().unwrap(),
                "--json",
            ]),
    );
    let state_after_a = fs::read(pub_root.join("sync").join("push-state.json")).unwrap();

    // Append turn B on disk WITHOUT indexing, run `sync push --no-index`:
    {
        use std::io::Write;
        let mut f = fs::OpenOptions::new().append(true).open(&file_p6).unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "type": "user",
                "uuid": format!("{sid_p6}-u2"),
                "sessionId": sid_p6,
                "cwd": "/Users/dev/p6",
                "timestamp": "2026-04-12T10:12:00Z",
                "message": { "role": "user", "content": "turn_beta_noindex_must_appear" }
            })
        )
        .unwrap();
    }
    run_ok(
        memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &admin_token)
            .env("MEMEX_SYNC_MACHINE_ID", "SB_CASE_1")
            .env("MEMEX_SYNC_LABEL", "pub-case")
            .args([
                "sync",
                "push",
                "--no-index",
                "--root",
                pub_root.to_str().unwrap(),
                "--json",
            ]),
    );
    // Now index locally and run normal `sync push` -> turn B MUST be indexed on Hub!
    run_ok(
        memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &admin_token)
            .env("MEMEX_SYNC_MACHINE_ID", "SB_CASE_1")
            .env("MEMEX_SYNC_LABEL", "pub-case")
            .args([
                "sync",
                "push",
                "--root",
                pub_root.to_str().unwrap(),
                "--json",
            ]),
    );
    let beta_hits = client
        .search(&simple_search_req("turn_beta_noindex_must_appear"))
        .unwrap();
    assert_eq!(
        beta_hits.hits.len(),
        1,
        "turn B appended before --no-index MUST be indexed on subsequent normal push (P0.6)"
    );

    // P0.8 + P0.7: lowercase replica `sb_case_1` (using real `machine-id` JSON!) pulls
    // `SB_CASE_1`'s [full A, append B] in ONE page!
    let rep_dir = tempfile::tempdir().unwrap();
    let rep_root = rep_dir.path().join("memex");
    let rep_paths = Paths::new(Some(rep_root.clone())).unwrap();
    rep_paths.ensure_dirs().unwrap();
    fs::write(
        rep_paths.root.join("machine-id"),
        serde_json::json!({ "format": 1, "uuid": "sb_case_1", "label": "rep-case" }).to_string(),
    )
    .unwrap();
    assert_eq!(
        memex::machine_identity::MachineIdentity::resolve(&rep_paths, false, None)
            .unwrap()
            .uuid,
        "sb_case_1"
    );
    let pull_first = pull_replica(&rep_paths, &client, false, Some("rep-case")).unwrap();
    assert!(
        pull_first.records_applied >= 3,
        "lowercase replica sb_case_1 MUST receive records from uppercase SB_CASE_1 (P0.8)"
    );

    // Simulate crash BEFORE `replica-state.json` checkpoint save (reset last_seq & analytics_seq to 0)
    // and replay the exact page containing [full replace A, incremental append B]!
    let rep_state_path = rep_paths.root.join("sync").join("replica-state.json");
    let mut rep_state_json: Value =
        serde_json::from_slice(&fs::read(&rep_state_path).unwrap()).unwrap();
    for (_, tgt) in rep_state_json["targets"].as_object_mut().unwrap() {
        tgt["last_seq"] = serde_json::json!(0);
        tgt["analytics_seq"] = serde_json::json!(0);
    }
    fs::write(
        &rep_state_path,
        serde_json::to_vec(&rep_state_json).unwrap(),
    )
    .unwrap();
    pull_replica(&rep_paths, &client, false, Some("rep-case")).unwrap();

    let rep_idx = memex::index::SearchIndex::open_or_create(&rep_paths.index).unwrap();
    let rep_recs = rep_idx.records_by_session_id(sid_p6).unwrap();
    assert_eq!(
        rep_recs.len(),
        3,
        "replaying a page with [full A, incremental B] must preserve BOTH A and B (P0.7)"
    );
    assert!(
        rep_recs
            .iter()
            .any(|r| r.text.contains("turn_beta_noindex_must_appear")),
        "incremental append B must survive crashed-page replay!"
    );
    drop(rep_idx);
    // Exact SQL `message_count` in analytics.sqlite MUST stay 3 (NOT double-counted to 4 or 6!)
    {
        let conn = rusqlite::Connection::open_with_flags(
            memex::analytics::analytics_path(&rep_paths.state),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let msg_count: i64 = conn
            .query_row(
                "SELECT message_count FROM sessions WHERE session_id = ?1",
                rusqlite::params![sid_p6],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            msg_count, 3,
            "transactional analytics cursor must prevent double-counting message_count on replay (P0.3)"
        );
    }

    // P0.4: Simulate lost ack on A -> B, then revert local transcript back to A!
    // Server has B (revision > 1), while client's push-state.json thinks it's still at A (revision 1).
    // Client MUST detect remote revision drift via `GET /v1/push/state`, NOT skip as idle, and push A!
    let saved_b_bytes = fs::read(&file_p6).unwrap();
    fs::write(&file_p6, &baseline_bytes).unwrap();
    fs::write(
        pub_root.join("sync").join("push-state.json"),
        &state_after_a,
    )
    .unwrap();
    run_ok(
        memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &admin_token)
            .env("MEMEX_SYNC_MACHINE_ID", "SB_CASE_1")
            .env("MEMEX_SYNC_LABEL", "pub-case")
            .args([
                "sync",
                "push",
                "--root",
                pub_root.to_str().unwrap(),
                "--json",
            ]),
    );
    let beta_after_revert = client
        .search(&simple_search_req("turn_beta_noindex_must_appear"))
        .unwrap();
    assert!(
        beta_after_revert.hits.is_empty(),
        "reconciling lost-ack A->B->A revert MUST push A and remove B from Hub (P0.4)"
    );
    // Restore B & push again so we have 3 records for P0.5 check.
    fs::write(&file_p6, &saved_b_bytes).unwrap();
    run_ok(
        memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &admin_token)
            .env("MEMEX_SYNC_MACHINE_ID", "SB_CASE_1")
            .env("MEMEX_SYNC_LABEL", "pub-case")
            .args([
                "sync",
                "push",
                "--root",
                pub_root.to_str().unwrap(),
                "--json",
            ]),
    );

    // P0.5: Prune `SB_CASE_1` on Hub, verify raw push with old incarnation fails (409),
    // and verify `push_to_hub` detects prune via `GET /v1/push/state` and re-pushes full baseline!
    let pre_prune_state = client.push_state("SB_CASE_1", None).unwrap();
    assert!(pre_prune_state.exists);
    let old_inc = pre_prune_state.incarnation.clone().unwrap();

    client
        .prune(&HubPruneRequest {
            machine: Some("SB_CASE_1".to_string()),
            ..Default::default()
        })
        .unwrap();
    assert!(
        client
            .push(&HubPushRequest {
                op_id: Some("op_stale_inc_1".to_string()),
                machine_id: "SB_CASE_1".to_string(),
                label: "pub-case".to_string(),
                group: None,
                ephemeral: false,
                expected_incarnation: Some(old_inc),
                expected_revision: Some(pre_prune_state.revision),
                sessions: Vec::new(),
                session_records: Vec::new(),
                metadata: None,
                vector_shard: None,
            })
            .is_err(),
        "stale expected_incarnation after prune must be rejected with 409"
    );

    // Now run normal `sync push` on the unchanged publisher -> MUST detect remote prune via
    // `GET /v1/push/state` and re-push all 3 records instead of skipping!
    let repush_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &admin_token)
            .env("MEMEX_SYNC_MACHINE_ID", "SB_CASE_1")
            .env("MEMEX_SYNC_LABEL", "pub-case")
            .args([
                "sync",
                "push",
                "--root",
                pub_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(
        repush_out["records_indexed"].as_u64(),
        Some(3),
        "publisher must detect remote prune and re-upload full baseline (P0.5)"
    );

    // P0.3: Hub SQLite-journal crash recovery on restart!
    // Stop Hub, insert an unprojected `record_log` row directly into `hub.sqlite`, restart Hub
    // -> startup `catch_up_projections_locked` MUST index it into Tantivy!
    hub.stop();
    {
        let conn = rusqlite::Connection::open(hub.root.join("sync").join("hub").join("hub.sqlite"))
            .unwrap();
        let rec = memex::types::Record {
            doc_id: 999_001,
            ts: 1_700_000_000_000,
            source: SourceKind::Claude,
            session_id: "crash-recovery-ses-1".to_string(),
            turn_id: 1,
            role: "user".to_string(),
            text: "hub_journal_crash_recovery_sentinel".to_string(),
            tool_name: None,
            tool_input: None,
            tool_output: None,
            links: Default::default(),
            project: "recovery".to_string(),
            source_path: "/tmp/crash-recovery.jsonl".to_string(),
        };
        let zst = zstd::encode_all(serde_json::to_vec(&vec![rec]).unwrap().as_slice(), 3).unwrap();
        conn.execute(
            "INSERT INTO record_log(machine_id, source, session_id, cwd, incremental, deleted, records_zst, created_ms)
             VALUES('crash-mach', 'claude', 'crash-recovery-ses-1', '/tmp', 0, 0, ?1, 1700000000000)",
            rusqlite::params![zst],
        )
        .unwrap();
    }
    hub.spawn();
    let recovered = client
        .search(&simple_search_req("hub_journal_crash_recovery_sentinel"))
        .unwrap();
    assert_eq!(
        recovered.hits.len(),
        1,
        "Hub startup MUST recover unprojected SQLite record_log rows into Tantivy (P0.3)"
    );
}

#[test]
fn pass4_hardening_cloudflare_worker_adversarial_probes() {
    use memex::config::Paths;
    use memex::sync::cas::search_cloud;
    use memex::sync::client::HubClient;
    use memex::sync::hub::{CloudCompactCommitRequest, CloudPushRequest, HubPruneRequest};
    use memex::sync::manifest::{ArchivedFile, ArchivedSession};

    let cloud = TestCloudWorker::start();
    let client = HubClient::new(&cloud.url, Some(cloud.admin_token.clone())).unwrap();

    // 1. P0.1 on real TS Worker: exact ID vs label + idempotent prune retry + group filter precedence
    for (mid, lbl, grp, sid, text) in [
        (
            "alpha",
            "workstation",
            "g1",
            "aaaa4444-1111-2222-3333-444444444444",
            "cf_alpha_needle",
        ),
        (
            "beta",
            "alpha",
            "g2",
            "bbbb4444-1111-2222-3333-444444444444",
            "cf_beta_survivor_needle",
        ),
    ] {
        let d = tempfile::tempdir().unwrap();
        let r = d.path().join("memex");
        let c = d.path().join("claude");
        let x = d.path().join("codex");
        write_claude_session(&c, "-Users-dev-cfp4", sid, "/Users/dev/cfp4", text, "ok");
        run_ok(
            memex_cmd(d.path(), &c, &x)
                .env("MEMEX_SYNC_URL", &cloud.url)
                .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
                .env("MEMEX_SYNC_MACHINE_ID", mid)
                .env("MEMEX_SYNC_LABEL", lbl)
                .args([
                    "sync",
                    "push",
                    "--group",
                    grp,
                    "--root",
                    r.to_str().unwrap(),
                    "--json",
                ]),
        );
    }

    // Group-excluded exact ID MUST NOT fall through to `beta` (label="alpha")!
    let excluded = client
        .prune(&HubPruneRequest {
            op_id: Some("op_cf_prune_excl_1".to_string()),
            machine: Some("alpha".to_string()),
            group: Some("g2".to_string()),
            ..Default::default()
        })
        .unwrap();
    assert!(excluded.machines_deleted.is_empty());

    // Idempotent prune retry: same `op_id` deletes `alpha`, replay MUST NOT delete `beta`!
    let prune_req = HubPruneRequest {
        op_id: Some("op_cf_prune_retry_1".to_string()),
        machine: Some("alpha".to_string()),
        ..Default::default()
    };
    let pr1 = client.prune(&prune_req).unwrap();
    assert_eq!(pr1.machines_deleted, vec!["alpha".to_string()]);
    let pr2 = client.prune(&prune_req).unwrap();
    assert_eq!(pr2.machines_deleted, vec!["alpha".to_string()]);
    let machines = client.machines(None, true).unwrap();
    assert!(
        machines.machines.iter().any(|m| m.machine_id == "beta"),
        "Cloudflare Worker prune retry with same op_id must NOT delete beta!"
    );

    // 2. P0.2 on real TS Worker: missing blob referenced in `/v1/cloud/push` -> HTTP 409!
    assert!(
        client
            .cloud_push(&CloudPushRequest {
                op_id: Some("op_cf_missing_blob".to_string()),
                memex_version: Some("0.41.0".to_string()),
                machine_id: "ghost-cf".to_string(),
                label: "ghost".to_string(),
                group: None,
                ephemeral: true,
                expected_incarnation: None,
                expected_revision: None,
                sessions: vec![ArchivedSession {
                    source: "claude".to_string(),
                    session_id: "ghost-cf-1".to_string(),
                    title: None,
                    project: None,
                    cwd: None,
                    repo_project: None,
                    git_root: None,
                    git_common_dir: None,
                    conversation_kind: None,
                    parent_session_id: None,
                    started_at: 1,
                    last_at: 2,
                    message_count: 1,
                    files: vec![ArchivedFile {
                        origin_path: "/tmp/ghost.jsonl".to_string(),
                        rel_hint: None,
                        sha256: "b".repeat(64),
                        blob_key: format!("blobs/{}.zst", "b".repeat(64)),
                        raw_size: 10,
                        compressed_size: 10,
                        mtime_ms: 1,
                        compressed_origin: false,
                        chunks: Vec::new(),
                    }],
                }],
                session_records: Vec::new(),
                metadata: None,
                schema_fingerprint: None,
                segment: None,
                rewritten_scopes: Vec::new(),
                vector_shard: None,
            })
            .is_err(),
        "Cloudflare Worker must reject push referencing missing R2 blob (409)"
    );

    // 3. 4.1 on real TS Worker: future `base_generation` -> 400; missing `schema_fingerprint` -> 400
    let idx = client.cloud_index().unwrap();
    assert!(
        client
            .cloud_compact_commit(&CloudCompactCommitRequest {
                base_generation: Some(idx.generation + 100),
                schema_fingerprint: Some(idx.schema_fingerprint.clone()),
                peer_ids: idx.segments.iter().map(|s| s.segment_id.clone()).collect(),
                merged_segment: None,
                allow_empty_merge: false,
                gc_grace_ms: Some(0),
            })
            .is_err(),
        "future base_generation > current generation must be rejected (400)"
    );
    assert!(
        client
            .cloud_compact_commit(&CloudCompactCommitRequest {
                base_generation: Some(idx.generation),
                schema_fingerprint: None,
                peer_ids: idx.segments.iter().map(|s| s.segment_id.clone()).collect(),
                merged_segment: None,
                allow_empty_merge: false,
                gc_grace_ms: Some(0),
            })
            .is_err(),
        "omitted schema_fingerprint on compact/commit must be rejected (400)"
    );

    // 4. P0.6 on real TS Worker: `--no-index` followed by normal push indexes turn B with zero duplicates!
    let pub_dir = tempfile::tempdir().unwrap();
    let pub_root = pub_dir.path().join("memex");
    let pub_claude = pub_dir.path().join("claude");
    let pub_codex = pub_dir.path().join("codex");
    let sid_cf = "7777cccc-1111-2222-3333-444444444444";
    let file_cf = write_claude_session(
        &pub_claude,
        "-Users-dev-cf6",
        sid_cf,
        "/Users/dev/cf6",
        "cf_turn_alpha_base",
        "ok",
    );
    run_ok(
        memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .env("MEMEX_SYNC_MACHINE_ID", "CF_PUB_6")
            .env("MEMEX_SYNC_LABEL", "cf-pub-6")
            .args([
                "sync",
                "push",
                "--root",
                pub_root.to_str().unwrap(),
                "--json",
            ]),
    );
    {
        use std::io::Write;
        let mut f = fs::OpenOptions::new().append(true).open(&file_cf).unwrap();
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "type": "user",
                "uuid": format!("{sid_cf}-u2"),
                "sessionId": sid_cf,
                "cwd": "/Users/dev/cf6",
                "timestamp": "2026-04-12T10:15:00Z",
                "message": { "role": "user", "content": "cf_turn_beta_after_noindex" }
            })
        )
        .unwrap();
    }
    run_ok(
        memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .env("MEMEX_SYNC_MACHINE_ID", "CF_PUB_6")
            .env("MEMEX_SYNC_LABEL", "cf-pub-6")
            .args([
                "sync",
                "push",
                "--no-index",
                "--root",
                pub_root.to_str().unwrap(),
                "--json",
            ]),
    );
    run_ok(
        memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .env("MEMEX_SYNC_MACHINE_ID", "CF_PUB_6")
            .env("MEMEX_SYNC_LABEL", "cf-pub-6")
            .args([
                "sync",
                "push",
                "--root",
                pub_root.to_str().unwrap(),
                "--json",
            ]),
    );
    let reader = tempfile::tempdir().unwrap();
    let reader_paths = Paths::new(Some(reader.path().join("memex"))).unwrap();
    let (hits_beta, _) = search_cloud(
        &reader_paths,
        &client,
        &simple_search_req("cf_turn_beta_after_noindex"),
    )
    .unwrap();
    assert_eq!(
        hits_beta.hits.len(),
        1,
        "turn B must be searchable on Cloudflare after --no-index + normal push (P0.6)"
    );
    let (hits_alpha, _) = search_cloud(
        &reader_paths,
        &client,
        &simple_search_req("cf_turn_alpha_base"),
    )
    .unwrap();
    assert_eq!(
        hits_alpha.hits.len(),
        1,
        "turn A must NOT be duplicated on Cloudflare after --no-index + normal push (P0.6)"
    );

    // 5. P0.8 on real TS Worker: case-sensitive `exclude_machine`!
    let records_page = client.records(0, 64, Some("cf_pub_6")).unwrap();
    assert!(
        records_page
            .entries
            .iter()
            .any(|e| e.machine_id == "CF_PUB_6"),
        "excluding lowercase cf_pub_6 must NOT skip uppercase CF_PUB_6 (P0.8)"
    );

    // 6. P0.5 on real TS Worker: prune invalidates stale incarnation; client re-pushes full baseline!
    let ps = client.push_state("CF_PUB_6", None).unwrap();
    assert!(ps.exists);
    let stale_inc = ps.incarnation.unwrap();
    client
        .prune(&HubPruneRequest {
            machine: Some("CF_PUB_6".to_string()),
            ..Default::default()
        })
        .unwrap();
    assert!(
        client
            .cloud_push(&CloudPushRequest {
                op_id: Some("op_cf_stale_inc".to_string()),
                memex_version: Some("0.41.0".to_string()),
                machine_id: "CF_PUB_6".to_string(),
                label: "cf-pub-6".to_string(),
                group: None,
                ephemeral: false,
                expected_incarnation: Some(stale_inc),
                expected_revision: Some(ps.revision),
                sessions: Vec::new(),
                session_records: Vec::new(),
                metadata: None,
                schema_fingerprint: None,
                segment: None,
                rewritten_scopes: Vec::new(),
                vector_shard: None,
            })
            .is_err(),
        "Cloudflare Worker must reject stale incarnation after prune (409)"
    );
    // Unchanged publisher re-pushes cleanly after detecting remote prune via `/v1/push/state`!
    run_ok(
        memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
            .env("MEMEX_SYNC_URL", &cloud.url)
            .env("MEMEX_SYNC_TOKEN", &cloud.admin_token)
            .env("MEMEX_SYNC_MACHINE_ID", "CF_PUB_6")
            .env("MEMEX_SYNC_LABEL", "cf-pub-6")
            .args([
                "sync",
                "push",
                "--root",
                pub_root.to_str().unwrap(),
                "--json",
            ]),
    );
    let (hits_after_repush, _) = search_cloud(
        &reader_paths,
        &client,
        &simple_search_req("cf_turn_beta_after_noindex"),
    )
    .unwrap();
    assert_eq!(
        hits_after_repush.hits.len(),
        1,
        "publisher must re-upload full baseline to Cloudflare after remote prune (P0.5)"
    );
}

#[test]
fn pass5_hardening_gc_tombstones_analytics_and_multitarget_replica() {
    use memex::config::Paths;
    use memex::sync::client::HubClient;
    use memex::sync::hub::{HubPruneRequest, HubPushRequest};
    use memex::sync::replica::pull_replica;

    // 1. Multi-target replica epoch reset isolation (P0.8):
    //    Replicate Hub A and Hub B into the SAME laptop root (even using the SAME machine_id!).
    //    Replace Hub A with a brand-new server (new server_epoch, same URL) -> pull Hub A ->
    //    Hub A's old docs are purged & replaced while Hub B's docs remain 100% intact!
    let mut hub_a = TestHub::start(None);
    let hub_b = TestHub::start(None);
    let client_a = HubClient::new(&hub_a.url, Some(hub_a.admin_token.clone())).unwrap();
    let client_b = HubClient::new(&hub_b.url, Some(hub_b.admin_token.clone())).unwrap();

    let sid_a = "aaaa8888-1111-2222-3333-444444444444";
    let sid_b = "bbbb8888-1111-2222-3333-444444444444";
    for (hub_url, token, sid, text) in [
        (&hub_a.url, &hub_a.admin_token, sid_a, "hub_a_epoch1_needle"),
        (
            &hub_b.url,
            &hub_b.admin_token,
            sid_b,
            "hub_b_survivor_needle",
        ),
    ] {
        let d = tempfile::tempdir().unwrap();
        let r = d.path().join("memex");
        let c = d.path().join("claude");
        let x = d.path().join("codex");
        write_claude_session(&c, "-Users-dev-mt", sid, "/Users/dev/mt", text, "ok");
        run_ok(
            memex_cmd(d.path(), &c, &x)
                .env("MEMEX_SYNC_URL", hub_url)
                .env("MEMEX_SYNC_TOKEN", token)
                .env("MEMEX_SYNC_MACHINE_ID", "shared-publisher-id")
                .env("MEMEX_SYNC_LABEL", "shared-pub")
                .args(["sync", "push", "--root", r.to_str().unwrap(), "--json"]),
        );
    }

    let laptop = tempfile::tempdir().unwrap();
    let laptop_paths = Paths::new(Some(laptop.path().join("memex"))).unwrap();
    laptop_paths.ensure_dirs().unwrap();
    let p_a = pull_replica(&laptop_paths, &client_a, false, Some("laptop")).unwrap();
    let p_b = pull_replica(&laptop_paths, &client_b, false, Some("laptop")).unwrap();
    assert_eq!(p_a.records_applied, 2);
    assert_eq!(p_b.records_applied, 2);

    // Replace Hub A with a wiped root on the SAME address (simulating server replacement / new epoch).
    hub_a.stop();
    let _ = fs::remove_dir_all(&hub_a.root);
    let new_tok_json: Value = serde_json::from_str(&run_ok(
        memex_cmd(hub_a._home.path(), &hub_a.claude, &hub_a.codex).args([
            "sync",
            "token",
            "create",
            "--name",
            "admin2",
            "--role",
            "admin",
            "--root",
            hub_a.root.to_str().unwrap(),
            "--json",
        ]),
    ))
    .unwrap();
    hub_a.admin_token = new_tok_json["secret"].as_str().unwrap().to_string();
    hub_a.spawn();
    let client_a2 = HubClient::new(&hub_a.url, Some(hub_a.admin_token.clone())).unwrap();

    // Pull from wiped Hub A2 (new server_epoch, empty) -> Hub A's old docs MUST be purged,
    // while Hub B's docs MUST survive intact in BOTH Tantivy AND Analytics!
    pull_replica(&laptop_paths, &client_a2, false, Some("laptop")).unwrap();
    let idx = memex::index::SearchIndex::open_or_create(&laptop_paths.index).unwrap();
    assert!(
        idx.records_by_session_id(sid_a).unwrap().is_empty(),
        "epoch reset on Hub A must purge Hub A's old-epoch docs"
    );
    assert_eq!(
        idx.records_by_session_id(sid_b).unwrap().len(),
        2,
        "epoch reset on Hub A must NEVER delete Hub B's replicated docs (P0.8)"
    );
    drop(idx);
    // And Hub B stays idle (does NOT report false wipe or lose analytics rows).
    let p_b_idle = pull_replica(&laptop_paths, &client_b, false, Some("laptop")).unwrap();
    assert!(p_b_idle.up_to_date && p_b_idle.records_applied == 0);

    // 2. Hub `serve.lock` exclusivity + catalog-only token commands (P0.4):
    //    While Hub B is live, `memex sync token list` succeeds without touching projections,
    //    and a second `memex sync serve` on the same `--root` fails cleanly!
    run_ok(
        memex_cmd(hub_b._home.path(), &hub_b.claude, &hub_b.codex).args([
            "sync",
            "token",
            "list",
            "--root",
            hub_b.root.to_str().unwrap(),
            "--json",
        ]),
    );
    let second_serve = memex_cmd(hub_b._home.path(), &hub_b.claude, &hub_b.codex)
        .args([
            "sync",
            "serve",
            "--listen",
            "127.0.0.1:0",
            "--root",
            hub_b.root.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !second_serve.status.success(),
        "second `memex sync serve` on an already-served root must fail acquiring serve.lock (P0.4)"
    );

    // 3. Hub blank/whitespace `op_id` rejected + competing initial creates (409) + pruned tombstone (409)!
    let blank_prune_err = client_b
        .prune(&HubPruneRequest {
            op_id: Some("   ".to_string()),
            machine: Some("shared-publisher-id".to_string()),
            ..Default::default()
        })
        .unwrap_err();
    assert!(
        blank_prune_err.to_string().contains("blank or whitespace"),
        "blank op_id on prune must be rejected before sending: {blank_prune_err}"
    );
    let competing_create = client_b
        .push(&HubPushRequest {
            op_id: Some("op_competing_create_1".to_string()),
            machine_id: "shared-publisher-id".to_string(),
            label: "shared-pub".to_string(),
            group: None,
            ephemeral: false,
            expected_incarnation: None,
            expected_revision: Some(0),
            sessions: Vec::new(),
            session_records: Vec::new(),
            metadata: None,
            vector_shard: None,
        })
        .unwrap_err();
    assert!(
        competing_create.to_string().contains("HTTP 409"),
        "competing initial create (expected_revision=0) on existing machine must return 409: {competing_create}"
    );

    // 4. Real TypeScript Cloudflare Worker adversarial probes (executing deploy/cloudflare/src/index.ts
    //    directly via Node 26 `node:sqlite` + in-memory R2) covering ALL Pass-4 reproduced failures!
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let worker_ts = repo_root.join("deploy/cloudflare/src/index.ts");
    let probe_script = format!(
        r#"
import {{ DatabaseSync }} from "node:sqlite";
import assert from "node:assert/strict";
import workerMod, {{ MemexHubDO }} from {worker_url};

class SqlStorageAdapter {{
  constructor() {{ this.db = new DatabaseSync(":memory:"); }}
  exec(query, ...bindings) {{
    const trimmed = query.trim();
    const isSelect = /^(SELECT|PRAGMA|WITH)\b/i.test(trimmed);
    if (!isSelect && bindings.length === 0 && trimmed.includes(";")) {{
      this.db.exec(query);
      return {{ toArray: () => [], one: () => undefined, rowsWritten: 0 }};
    }}
    const stmt = this.db.prepare(query);
    if (isSelect) {{
      const rows = stmt.all(...bindings);
      return {{ toArray: () => rows, one: () => rows[0], rowsWritten: 0 }};
    }}
    const res = stmt.run(...bindings);
    return {{ toArray: () => [], one: () => undefined, rowsWritten: Number(res.changes ?? 0) }};
  }}
}}

class MemoryR2 {{
  constructor() {{ this.map = new Map(); this.deleteHook = null; this.putHook = null; }}
  async head(key) {{
    const v = this.map.get(key);
    return v ? {{ key, size: v.bytes.byteLength, httpEtag: v.etag, uploaded: v.uploaded }} : null;
  }}
  async get(key) {{
    const v = this.map.get(key);
    if (!v) return null;
    return {{
      key,
      size: v.bytes.byteLength,
      httpEtag: v.etag,
      uploaded: v.uploaded,
      body: v.bytes,
      async text() {{ return new TextDecoder().decode(v.bytes); }},
      async arrayBuffer() {{ return v.bytes.buffer.slice(v.bytes.byteOffset, v.bytes.byteOffset + v.bytes.byteLength); }},
    }};
  }}
  async put(key, value, options) {{
    if (this.putHook) await this.putHook(key, value, options);
    const ifNoneMatch = options?.onlyIf instanceof Headers
      ? options.onlyIf.get("If-None-Match") === "*"
      : options?.onlyIf?.etagDoesNotMatch === "*";
    if (ifNoneMatch && this.map.has(key)) return null;
    const bytes = value instanceof Uint8Array ? value : typeof value === "string" ? new TextEncoder().encode(value) : new Uint8Array(value);
    const uploaded = new Date(Date.now() - 3600_000);
    this.map.set(key, {{ bytes, etag: '"e"', uploaded }});
    return {{ key, size: bytes.byteLength, httpEtag: '"e"', uploaded }};
  }}
  async delete(keys) {{
    if (this.deleteHook) await this.deleteHook(keys);
    const list = Array.isArray(keys) ? keys : [keys];
    for (const k of list) this.map.delete(k);
  }}
  async list({{ prefix = "" }} = {{}}) {{
    const objects = [];
    for (const [key, v] of this.map.entries()) {{
      if (key.startsWith(prefix)) objects.push({{ key, size: v.bytes.byteLength, httpEtag: v.etag, uploaded: v.uploaded }});
    }}
    return {{ objects, truncated: false }};
  }}
}}

const token = "adm_tok_pass5";
const r2 = new MemoryR2();
const sqlAdapter = new SqlStorageAdapter();
let doInst = null;
const env = {{
  BOOTSTRAP_ADMIN_TOKEN: token,
  MEMEX_R2: r2,
  MEMEX_HUB: {{
    idFromName: (n) => n,
    get: () => {{
      if (!doInst) {{
        let spId = 0;
        const transactionSync = (fn) => {{
          const sp = `sp_${{++spId}}`;
          sqlAdapter.db.exec(`SAVEPOINT ${{sp}}`);
          try {{
            const out = fn();
            sqlAdapter.db.exec(`RELEASE SAVEPOINT ${{sp}}`);
            return out;
          }} catch (e) {{
            sqlAdapter.db.exec(`ROLLBACK TO SAVEPOINT ${{sp}}`);
            sqlAdapter.db.exec(`RELEASE SAVEPOINT ${{sp}}`);
            throw e;
          }}
        }};
        doInst = new MemexHubDO({{ storage: {{ sql: sqlAdapter, transactionSync }} }}, env);
      }}
      return doInst;
    }},
  }},
}};
const ctx = {{ waitUntil: () => {{}} }};
const call = (method, path, body, extraHeaders = {{}}) => {{
  const isBin = body instanceof Uint8Array;
  return workerMod.fetch(
    new Request(`http://local${{path}}`, {{
      method,
      headers: {{ Authorization: `Bearer ${{token}}`, ...(body !== undefined && !isBin ? {{ "Content-Type": "application/json" }} : {{}}), ...extraHeaders }},
      body: body !== undefined ? (isBin || typeof body === "string" ? body : JSON.stringify(body)) : undefined,
    }}),
    env,
    ctx,
  );
}};

// Probe 1 (P0.1 Failure A): Reservation expires mid-push while uploading spill -> GC deletes blob -> push MUST return 409!
const sha1 = "1".repeat(64);
assert.equal((await call("PUT", `/v1/blobs/${{sha1}}`, new Uint8Array([1, 2, 3]))).status, 204);
r2.putHook = async (key) => {{
  if (key.includes("/records/")) {{
    // Simulate reservation expiring while spill uploads, then GC sweeping!
    sqlAdapter.exec("UPDATE blob_reservations SET expires_ms = 0");
    const sw = await call("POST", "/v1/prune", {{ op_id: "sw_a", sweep_orphans: true }});
    assert.equal(sw.status, 200);
    r2.putHook = null;
  }}
}};
const bigText = "x".repeat(600 * 1024);
const pushExp = await call("POST", "/v1/cloud/push", {{
  op_id: "op_exp_1",
  machine_id: "m_gc_a",
  label: "m_gc_a",
  expected_revision: 0,
  sessions: [{{ source: "claude", session_id: "s1", files: [{{ origin_path: "/a", sha256: sha1, raw_size: 3 }}] }}],
  session_records: [{{ source: "claude", session_id: "s1", fingerprint: "fp1", records: [{{ text: bigText }}] }}],
}});
assert.equal(pushExp.status, 409, "push whose reservation expired & swept mid-spill MUST return 409");

// Probe 2 (P0.1 Failure B): Overlapping orphan sweeps -> Sweep B MUST return 409 while Sweep A holds gc_locks!
const sha2 = "2".repeat(64);
assert.equal((await call("PUT", `/v1/blobs/${{sha2}}`, new Uint8Array([4, 5, 6]))).status, 204);
sqlAdapter.exec("UPDATE blob_reservations SET expires_ms = 0");
let sweepBStatus = 0;
r2.deleteHook = async () => {{
  r2.deleteHook = null;
  const swB = await call("POST", "/v1/prune", {{ op_id: "sw_b", sweep_orphans: true }});
  sweepBStatus = swB.status;
}};
const swA = await call("POST", "/v1/prune", {{ op_id: "sw_a2", sweep_orphans: true }});
assert.equal(swA.status, 200);
assert.equal(sweepBStatus, 409, "overlapping sweep B MUST be rejected with 409");

// Probe 3 (P0.2): Publish s1, prune, zero-grace compact away s1, replay original initial push s1 -> MUST return 409!
const sha3 = "3".repeat(64);
const seg1Id = "00000000000000000000000000000001";
assert.equal((await call("PUT", `/v1/blobs/${{sha3}}`, new Uint8Array([7, 8, 9]))).status, 204);
for (const ext of ["store", "term", "idx", "fast", "fieldnorm"]) {{
  await r2.put(`tenants/default/index/segments/${{seg1Id}}/${{seg1Id}}.${{ext}}`, new Uint8Array([1]));
}}
await r2.put(`tenants/default/index/hotcache/${{seg1Id}}.zst`, new Uint8Array([2]));
const initBody = {{
  op_id: "op_init_s1",
  machine_id: "m_resurrect",
  label: "m_resurrect",
  expected_revision: 0,
  schema_fingerprint: "sf_v1",
  sessions: [{{ source: "claude", session_id: "s1", files: [{{ origin_path: "/a", sha256: sha3, raw_size: 3 }}] }}],
  session_records: [{{ source: "claude", session_id: "s1", fingerprint: "fp1", records: [{{ text: "hello" }}] }}],
  segment: {{
    segment_id: seg1Id,
    segment_meta: {{ segment_id: seg1Id, max_doc: 1 }},
    max_doc: 1,
    total_bytes: 5,
    added_gen: 0,
    added_ms: 0,
    files: {{
      [`${{seg1Id}}.store`]: 1,
      [`${{seg1Id}}.term`]: 1,
      [`${{seg1Id}}.idx`]: 1,
      [`${{seg1Id}}.fast`]: 1,
      [`${{seg1Id}}.fieldnorm`]: 1,
    }},
    hotcache_key: `index/hotcache/${{seg1Id}}.zst`,
    hotcache_bytes: 1,
  }},
}};
const p1 = await call("POST", "/v1/cloud/push", initBody);
assert.equal(p1.status, 200);
// Competing initial push (expected_revision=0, different op_id) MUST return 409!
const pCompeting = await call("POST", "/v1/cloud/push", {{ ...initBody, op_id: "op_competing_init" }});
assert.equal(pCompeting.status, 409, "competing initial push MUST return 409");
// Prune m_resurrect + zero-grace compact away seg1!
const pr = await call("POST", "/v1/prune", {{ op_id: "pr_res", machine: "m_resurrect" }});
assert.equal(pr.status, 200);
const idxNow = await (await call("GET", "/v1/cloud/index")).json();
const comp = await call("POST", "/v1/cloud/compact/commit", {{
  base_generation: idxNow.generation,
  schema_fingerprint: "sf_v1",
  peer_ids: [seg1Id],
  merged_segment: null,
  allow_empty_merge: true,
  gc_grace_ms: 0,
}});
assert.equal(comp.status, 200);
// Replaying an initial push with a new op_id after prune+compact MUST return 409 (NOT resurrect seg1!)
const pReplay = await call("POST", "/v1/cloud/push", {{ ...initBody, op_id: "op_delayed_replay_s1" }});
assert.equal(pReplay.status, 409, "delayed initial push after prune+compact MUST return 409");
const idxAfter = await (await call("GET", "/v1/cloud/index")).json();
assert.equal(idxAfter.segments.length, 0, "compacted seg1 must NOT reappear in live manifest");

// Probe 4 (4.1): Whitespace op_id on prune MUST return 400!
const wsPrune = await call("POST", "/v1/prune", {{ op_id: "   ", machine: "m_resurrect" }});
assert.equal(wsPrune.status, 400, "whitespace op_id on prune MUST return 400");

// Probe 5 (P0.13): Corrupted empty record_log spill replaced with [] MUST return 500!
await r2.put("tenants/default/records/legacy-spill.json", "[]");
sqlAdapter.exec(
  "INSERT INTO record_log (machine_id, source, session_id, cwd, incremental, deleted, records_json, records_r2_key, records_sha256, records_count, created_ms) VALUES ('m_leg', 'claude', 's_leg', NULL, 0, 0, '[]', 'records/legacy-spill.json', NULL, NULL, 1000)"
);
const recResp = await call("GET", "/v1/records?since=0&limit=64");
assert.equal(recResp.status, 500, "empty record spill [] MUST return 500");

console.log("ALL_PASS5_WORKER_PROBES_OK");
"#,
        worker_url = serde_json::to_string(&format!("file://{}", worker_ts.display())).unwrap()
    );
    let node_out = Command::new("node")
        .args(["--input-type=module", "-e", &probe_script])
        .output()
        .expect("run node Pass-5 Worker adversarial probes");
    assert!(
        node_out.status.success(),
        "Node Pass-5 Worker adversarial probes failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&node_out.stdout),
        String::from_utf8_lossy(&node_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&node_out.stdout).contains("ALL_PASS5_WORKER_PROBES_OK"),
        "expected ALL_PASS5_WORKER_PROBES_OK marker"
    );
}

#[test]
fn pass6_hardening_immutable_blobs_upgrades_and_backfill_safety() {
    use memex::config::Paths;
    use memex::sync::client::HubClient;
    use memex::sync::hub::HubPushRequest;
    use memex::sync::replica::pull_replica;

    // 1. Real TypeScript Cloudflare Worker Pass-6 probes (executing deploy/cloudflare/src/index.ts
    //    directly via Node 26 `node:sqlite` + in-memory R2) covering P0.1, P0.2, P0.3, P0.4, P0.9,
    //    and 4.1–4.3!
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let worker_ts = repo_root.join("deploy/cloudflare/src/index.ts");
    let probe_script = format!(
        r#"
import {{ DatabaseSync }} from "node:sqlite";
import assert from "node:assert/strict";
import workerMod, {{ MemexHubDO }} from {worker_url};

class SqlStorageAdapter {{
  constructor(db = new DatabaseSync(":memory:")) {{ this.db = db; }}
  exec(query, ...bindings) {{
    const trimmed = query.trim();
    const isSelect = /^(SELECT|PRAGMA|WITH)\b/i.test(trimmed);
    if (!isSelect && bindings.length === 0 && trimmed.includes(";")) {{
      this.db.exec(query);
      return {{ toArray: () => [], one: () => undefined, rowsWritten: 0 }};
    }}
    const stmt = this.db.prepare(query);
    if (isSelect) {{
      const rows = stmt.all(...bindings);
      return {{ toArray: () => rows, one: () => rows[0], rowsWritten: 0 }};
    }}
    const res = stmt.run(...bindings);
    return {{ toArray: () => [], one: () => undefined, rowsWritten: Number(res.changes ?? 0) }};
  }}
}}

class MemoryR2 {{
  constructor() {{ this.map = new Map(); this.deleteHook = null; this.putHook = null; }}
  async head(key) {{
    const v = this.map.get(key);
    return v ? {{ key, size: v.bytes.byteLength, httpEtag: v.etag, uploaded: v.uploaded }} : null;
  }}
  async get(key) {{
    const v = this.map.get(key);
    if (!v) return null;
    return {{
      key,
      size: v.bytes.byteLength,
      httpEtag: v.etag,
      uploaded: v.uploaded,
      body: v.bytes,
      async text() {{ return new TextDecoder().decode(v.bytes); }},
      async arrayBuffer() {{ return v.bytes.buffer.slice(v.bytes.byteOffset, v.bytes.byteOffset + v.bytes.byteLength); }},
    }};
  }}
  async put(key, value, options) {{
    if (this.putHook) await this.putHook(key, value, options);
    const ifNoneMatch = options?.onlyIf instanceof Headers
      ? options.onlyIf.get("If-None-Match") === "*"
      : options?.onlyIf?.etagDoesNotMatch === "*";
    if (ifNoneMatch && this.map.has(key)) return null;
    const bytes = value instanceof Uint8Array ? value : typeof value === "string" ? new TextEncoder().encode(value) : new Uint8Array(value);
    const uploaded = new Date(Date.now() - 3600_000);
    this.map.set(key, {{ bytes, etag: '"e"', uploaded }});
    return {{ key, size: bytes.byteLength, httpEtag: '"e"', uploaded }};
  }}
  async delete(keys) {{
    if (this.deleteHook) await this.deleteHook(keys);
    const list = Array.isArray(keys) ? keys : [keys];
    for (const k of list) this.map.delete(k);
  }}
  async list({{ prefix = "" }} = {{}}) {{
    const objects = [];
    for (const [key, v] of this.map.entries()) {{
      if (key.startsWith(prefix)) objects.push({{ key, size: v.bytes.byteLength, httpEtag: v.etag, uploaded: v.uploaded }});
    }}
    return {{ objects, truncated: false }};
  }}
}}

const token = "adm_tok_pass6";
function makeHarness(sqlAdapter = new SqlStorageAdapter(), r2 = new MemoryR2()) {{
  let doInst = null;
  const env = {{
    BOOTSTRAP_ADMIN_TOKEN: token,
    MEMEX_R2: r2,
    MEMEX_HUB: {{
      idFromName: (n) => n,
      get: () => {{
        if (!doInst) {{
          let spId = 0;
          const transactionSync = (fn) => {{
            const sp = `sp_${{++spId}}`;
            sqlAdapter.db.exec(`SAVEPOINT ${{sp}}`);
            try {{
              const out = fn();
              sqlAdapter.db.exec(`RELEASE SAVEPOINT ${{sp}}`);
              return out;
            }} catch (e) {{
              sqlAdapter.db.exec(`ROLLBACK TO SAVEPOINT ${{sp}}`);
              sqlAdapter.db.exec(`RELEASE SAVEPOINT ${{sp}}`);
              throw e;
            }}
          }};
          doInst = new MemexHubDO({{ storage: {{ sql: sqlAdapter, transactionSync }} }}, env);
        }}
        return doInst;
      }},
    }},
  }};
  const ctx = {{ waitUntil: () => {{}} }};
  const call = (method, path, body, extraHeaders = {{}}) => {{
    const isBinary = body instanceof Uint8Array;
    return workerMod.fetch(
      new Request(`http://local${{path}}`, {{
        method,
        headers: {{
          Authorization: `Bearer ${{token}}`,
          ...(body !== undefined && !isBinary ? {{ "Content-Type": "application/json" }} : {{}}),
          ...extraHeaders,
        }},
        body: body !== undefined ? (isBinary || typeof body === "string" ? body : JSON.stringify(body)) : undefined,
      }}),
      env,
      ctx,
    );
  }};
  return {{ sqlAdapter, r2, call }};
}}

// Probe 1 (P0.1): ABA reservation race — Push A binds g1, pauses during spill; g1 expires & is swept;
// Client B calls /v1/blobs/check AND re-uploads g2; Push A resumes and MUST return 409!
{{
  const {{ sqlAdapter, r2, call }} = makeHarness();
  const sha = "a".repeat(64);
  assert.equal((await call("PUT", `/v1/blobs/${{sha}}`, new Uint8Array([1, 1, 1]))).status, 204);
  r2.putHook = async (key) => {{
    if (key.includes("/records/")) {{
      r2.putHook = null;
      sqlAdapter.exec("UPDATE blob_reservations SET expires_ms = 0");
      assert.equal((await call("POST", "/v1/prune", {{ op_id: "sw_aba", sweep_orphans: true }})).status, 200);
      const chk = await (await call("POST", "/v1/blobs/check", {{ sha256s: [sha] }})).json();
      assert.deepEqual(chk.missing, [sha], "swept blob must report missing on /v1/blobs/check");
      assert.equal((await call("PUT", `/v1/blobs/${{sha}}`, new Uint8Array([2, 2, 2]))).status, 204);
    }}
  }};
  const pushA = await call("POST", "/v1/cloud/push", {{
    op_id: "op_aba_a",
    machine_id: "m_aba",
    label: "m_aba",
    expected_revision: 0,
    sessions: [{{ source: "claude", session_id: "s_aba", files: [{{ origin_path: "/a", sha256: sha, raw_size: 3 }}] }}],
    session_records: [{{ source: "claude", session_id: "s_aba", fingerprint: "fp1", records: [{{ text: "x".repeat(600 * 1024) }}] }}],
  }});
  assert.equal(pushA.status, 409, "Push A whose g1 reservation was swept and replaced by g2 MUST return 409 (P0.1)");
}}

// Probe 2 (P0.2): Expired-lease Sweep A paused inside R2.delete(g1) MUST NOT clobber Client B's g2!
{{
  const {{ sqlAdapter, r2, call }} = makeHarness();
  const sha = "b".repeat(64);
  assert.equal((await call("PUT", `/v1/blobs/${{sha}}`, new Uint8Array([10, 11, 12]))).status, 204);
  sqlAdapter.exec("UPDATE blob_reservations SET expires_ms = 0");
  let resumeSweep;
  const sweepPaused = new Promise((r) => {{ resumeSweep = r; }});
  let hitDelete;
  const deleteEntered = new Promise((r) => {{ hitDelete = r; }});
  r2.deleteHook = async () => {{
    r2.deleteHook = null;
    hitDelete();
    await sweepPaused;
  }};
  const sweepPromise = call("POST", "/v1/prune", {{ op_id: "sw_slow", sweep_orphans: true }});
  await deleteEntered;
  // Simulate 121s lease expiry while Sweep A is stalled inside R2.delete(g1)
  sqlAdapter.exec("UPDATE gc_locks SET expires_ms = 0");
  // Client B uploads g2 and commits Push B!
  assert.equal((await call("PUT", `/v1/blobs/${{sha}}`, new Uint8Array([20, 21, 22]))).status, 204);
  const pushB = await call("POST", "/v1/cloud/push", {{
    op_id: "op_b_live",
    machine_id: "m_b",
    label: "m_b",
    expected_revision: 0,
    sessions: [{{ source: "claude", session_id: "s_b", files: [{{ origin_path: "/b", sha256: sha, raw_size: 3 }}] }}],
    session_records: [{{ source: "claude", session_id: "s_b", fingerprint: "fp_b", records: [{{ text: "hi" }}] }}],
  }});
  assert.equal(pushB.status, 200);
  // Now Sweep A finishes deleting g1!
  resumeSweep();
  assert.equal((await sweepPromise).status, 200);
  // Client B's g2 MUST still return 200 with exact bytes [20, 21, 22]!
  const getResp = await call("GET", `/v1/blobs/${{sha}}`);
  assert.equal(getResp.status, 200, "immutable g2 blob MUST survive stalled Sweep A deleting g1 (P0.2)");
  const bytes = new Uint8Array(await getResp.arrayBuffer());
  assert.deepEqual(Array.from(bytes), [20, 21, 22]);
}}

// Probe 3 (P0.3 + P0-2):
// (a) Conflicting PUT /v1/blobs/<sha> against an already-installed blob MUST return 409 and preserve g1!
// (b) Allocation->install fencing on a fresh uninstalled blob — sweeping uncommitted g2 between
//     R2.put and /internal/blobs/commit MUST return 409 on PUT (NOT 204+404)!
{{
  const {{ r2, call }} = makeHarness();
  const sha = "d".repeat(64);
  assert.equal((await call("PUT", `/v1/blobs/${{sha}}`, new Uint8Array([1, 2, 3]))).status, 204);
  const pushLive = await call("POST", "/v1/cloud/push", {{
    op_id: "op_alloc_live",
    machine_id: "m_alloc",
    label: "m_alloc",
    expected_revision: 0,
    sessions: [{{ source: "claude", session_id: "s_alloc", files: [{{ origin_path: "/a", sha256: sha, raw_size: 3 }}] }}],
    session_records: [{{ source: "claude", session_id: "s_alloc", fingerprint: "fp1", records: [{{ text: "hi" }}] }}],
  }});
  assert.equal(pushLive.status, 200);
  // Conflicting overwrite attempt against live g1 MUST be rejected with 409!
  assert.equal(
    (await call("PUT", `/v1/blobs/${{sha}}`, new Uint8Array([9, 9, 9]))).status,
    409,
    "overwriting installed blob with different bytes MUST return 409 (P0-2)",
  );
  // Identical re-upload is idempotent (204) without allocating a new generation!
  assert.equal((await call("PUT", `/v1/blobs/${{sha}}`, new Uint8Array([1, 2, 3]))).status, 204);
  // Allocation->install fencing on a fresh uninstalled blob sha2 (g2):
  const sha2 = "e".repeat(64);
  let sweptDuringPut = false;
  r2.putHook = async (key) => {{
    if (key.includes(`${{sha2}}.g2.zst`)) {{
      r2.putHook = null;
      // Put the bytes first, then sweep uncommitted g2 before /internal/blobs/commit runs!
      r2.map.set(key, {{ bytes: new Uint8Array([4, 5, 6]), etag: '"e"', uploaded: new Date(Date.now() - 3600_000) }});
      const sw = await call("POST", "/v1/prune", {{ op_id: "sw_uncommitted_g2", sweep_orphans: true, force_sweep: true }});
      assert.equal(sw.status, 200);
      sweptDuringPut = true;
    }}
  }};
  const putG2 = await call("PUT", `/v1/blobs/${{sha2}}`, new Uint8Array([4, 5, 6]));
  assert.ok(sweptDuringPut, "hook must have executed");
  assert.equal(putG2.status, 409, "delayed commit of swept allocation g2 MUST return 409 (P0.3)");
  // Original live g1 MUST still return 200 with exact bytes [1, 2, 3]!
  const getLive = await call("GET", `/v1/blobs/${{sha}}`);
  assert.equal(getLive.status, 200, "live g1 must remain readable after rejected g2 commit");
  assert.deepEqual(Array.from(new Uint8Array(await getLive.arrayBuffer())), [1, 2, 3]);
}}

// Probe 4 (P0.4, P0.6, P0.7, P0.9, 4.1–4.3): Segment identity/size validation, cross-machine op_id,
// Cloud previous_paths + empty replacement, owned project tombstones, and integer age validation!
{{
  const {{ r2, call }} = makeHarness();
  const sha = "c".repeat(64);
  assert.equal((await call("PUT", `/v1/blobs/${{sha}}`, new Uint8Array([9, 9]))).status, 204);
  const segLiveId = "00000000000000000000000000000011";
  const segMissingId = "00000000000000000000000000000022";
  const segBadlenId = "00000000000000000000000000000033";
  const segOtherId = "00000000000000000000000000000044";
  const segUnkId = "00000000000000000000000000000055";
  const segMixedId = "00000000000000000000000000000066";
  const segFullTombOutId = "00000000000000000000000000000077";
  const segRaceId = "00000000000000000000000000000099";
  const segTwoDocId = "000000000000000000000000000000aa";
  const segOneDocDropId = "000000000000000000000000000000bb";
  const segHiddenScopeId = "000000000000000000000000000000cc";
  const coreExts = ["store", "term", "idx", "fast", "fieldnorm"];
  const putSegFiles = async (id, storeBytes = new Uint8Array([1])) => {{
    for (const ext of coreExts) {{
      const payload = ext === "store" ? storeBytes : new Uint8Array([1]);
      await r2.put(`tenants/default/index/segments/${{id}}/${{id}}.${{ext}}`, payload);
    }}
    await r2.put(`tenants/default/index/hotcache/${{id}}.zst`, new Uint8Array([2]));
  }};
  const mkSeg = (id, maxDoc = 1, storeSize = 1, extra = {{}}) => ({{
    segment_id: id,
    segment_meta: {{ segment_id: id, max_doc: maxDoc }},
    max_doc: maxDoc,
    total_bytes: storeSize + 4,
    added_gen: 0,
    added_ms: 0,
    files: {{
      [`${{id}}.store`]: storeSize,
      [`${{id}}.term`]: 1,
      [`${{id}}.idx`]: 1,
      [`${{id}}.fast`]: 1,
      [`${{id}}.fieldnorm`]: 1,
    }},
    hotcache_key: `index/hotcache/${{id}}.zst`,
    hotcache_bytes: 1,
    ...extra,
  }});
  assert.equal((await call("PUT", `/v1/r2/index/segments/${{segLiveId}}/${{segLiveId}}.store`, new Uint8Array([1]))).status, 204);
  for (const ext of ["term", "idx", "fast", "fieldnorm"]) {{
    assert.equal((await call("PUT", `/v1/r2/index/segments/${{segLiveId}}/${{segLiveId}}.${{ext}}`, new Uint8Array([1]))).status, 204);
  }}
  // Byte-identical retry of immutable segment file returns 204; same-length different bytes MUST return 409!
  assert.equal((await call("PUT", `/v1/r2/index/segments/${{segLiveId}}/${{segLiveId}}.store`, new Uint8Array([1]))).status, 204);
  assert.equal((await call("PUT", `/v1/r2/index/segments/${{segLiveId}}/${{segLiveId}}.store`, new Uint8Array([9]))).status, 409, "overwriting live .store with different same-length bytes MUST return 409");
  assert.equal((await call("PUT", `/v1/r2/index/hotcache/${{segLiveId}}.zst`, new Uint8Array([2]))).status, 204);
  // Concurrent initial PUT race on absent immutable key: atomic `etagDoesNotMatch: "*"` allows
  // exactly ONE winner (204) and rejects the conflicting concurrent writer (409), preserving winner bytes!
  let raceFirst = true;
  r2.putHook = async (k) => {{
    if (k.endsWith(`${{segRaceId}}.store`) && raceFirst) {{
      raceFirst = false;
      await new Promise((res) => setTimeout(res, 15));
    }}
  }};
  const [raceA, raceB] = await Promise.all([
    call("PUT", `/v1/r2/index/segments/${{segRaceId}}/${{segRaceId}}.store`, new Uint8Array([5])),
    call("PUT", `/v1/r2/index/segments/${{segRaceId}}/${{segRaceId}}.store`, new Uint8Array([2])),
  ]);
  r2.putHook = null;
  assert.deepEqual([raceA.status, raceB.status].sort(), [204, 409], "concurrent initial PUTs with different bytes must yield [204, 409]");
  const raceStored = await r2.get(`tenants/default/index/segments/${{segRaceId}}/${{segRaceId}}.store`);
  assert.deepEqual(Array.from(new Uint8Array(await raceStored.arrayBuffer())), [2], "first-to-commit bytes must remain intact");
  const pInit = await call("POST", "/v1/cloud/push", {{
    op_id: "op_init_reuse",
    machine_id: "m_reuse",
    label: "m_reuse",
    expected_revision: 0,
    schema_fingerprint: "sf1",
    sessions: [{{ source: "claude", session_id: "s1", project: "orig_proj", files: [{{ origin_path: "/x", sha256: sha, raw_size: 2 }}] }}],
    session_records: [{{ source: "claude", session_id: "s1", fingerprint: "fp1", incremental: false, records: [{{ source_path: "/x", text: "hello" }}] }}],
    metadata: {{ session_meta: {{ projects: [{{ machine_id: "m_reuse", source: "claude", session_id: "s1", project: "assigned_proj", updated_at: 100, deleted: false }}], tags: [] }} }},
    segment: mkSeg(segLiveId),
  }});
  assert.equal(pInit.status, 200);
  const pInitJson = await pInit.json();

  // P0.6: Cross-machine op_id reuse MUST return 409 (NOT Machine A's 200)!
  const crossMachineOp = await call("POST", "/v1/cloud/push", {{
    op_id: "op_init_reuse",
    machine_id: "m_impostor",
    label: "m_impostor",
    expected_revision: 0,
    sessions: [],
    session_records: [],
  }});
  assert.equal(crossMachineOp.status, 409, "reusing another machine's push op_id MUST return 409 (P0.6)");

  // P0.7 + P0.9: Move /x -> /y, delete owned project assignment, then empty replacement -> previous_paths emitted!
  const pMove = await call("POST", "/v1/cloud/push", {{
    op_id: "op_move_xy",
    machine_id: "m_reuse",
    label: "m_reuse",
    expected_incarnation: pInitJson.incarnation,
    expected_revision: pInitJson.revision,
    sessions: [{{ source: "claude", session_id: "s1", project: "orig_proj", files: [{{ origin_path: "/y", sha256: sha, raw_size: 2 }}] }}],
    session_records: [{{ source: "claude", session_id: "s1", fingerprint: "fp2", incremental: false, records: [{{ source_path: "/y", text: "moved" }}] }}],
    metadata: {{ session_meta: {{ projects: [{{ machine_id: "m_reuse", source: "claude", session_id: "s1", project: "", updated_at: 200, deleted: true }}], tags: [] }} }},
  }});
  assert.equal(pMove.status, 200);
  const pMoveJson = await pMove.json();
  // Owned tombstone hides 'assigned_proj' and falls back to s.project ('orig_proj')!
  const sessAfterTomb = await (await call("GET", "/v1/sessions")).json();
  assert.equal(sessAfterTomb.length, 1);
  assert.equal(sessAfterTomb[0].project, "orig_proj", "owned project tombstone must clear override (P0.9)");

  // Empty full replacement emits a record_log entry with previous_paths: ['/y']!
  const pEmpty = await call("POST", "/v1/cloud/push", {{
    op_id: "op_empty_rep",
    machine_id: "m_reuse",
    label: "m_reuse",
    expected_incarnation: pMoveJson.incarnation,
    expected_revision: pMoveJson.revision,
    sessions: [{{ source: "claude", session_id: "s1", project: "orig_proj", files: [] }}],
    session_records: [{{ source: "claude", session_id: "s1", fingerprint: "fp3", incremental: false, records: [] }}],
  }});
  assert.equal(pEmpty.status, 200);
  const pEmptyJson = await pEmpty.json();
  const recLog = await (await call("GET", "/v1/records?since=0&limit=64")).json();
  assert.equal(recLog.entries.length, 3, "initial + move + empty replacement must all appear in record_log (P0.7)");
  assert.deepEqual(recLog.entries[1].previous_paths, ["/x"]);
  assert.deepEqual(recLog.entries[2].previous_paths, ["/y"]);
  assert.deepEqual(recLog.entries[2].records, []);

  // 4.1: partial precondition (incarnation without revision) on live machine -> 409!
  const partialPush = await call("POST", "/v1/cloud/push", {{
    op_id: "op_partial_precond",
    machine_id: "m_reuse",
    label: "m_reuse",
    expected_incarnation: pEmptyJson.incarnation,
    sessions: [],
    session_records: [],
  }});
  assert.equal(partialPush.status, 409, "partial precondition on live machine MUST return 409 (4.1)");

  // P0.4: republishing live segLiveId -> 409!
  const repubLiveSeg = await call("POST", "/v1/cloud/push", {{
    op_id: "op_repub_seg",
    machine_id: "m_reuse",
    label: "m_reuse",
    expected_incarnation: pEmptyJson.incarnation,
    expected_revision: pEmptyJson.revision,
    schema_fingerprint: "sf1",
    sessions: [],
    session_records: [],
    segment: mkSeg(segLiveId),
  }});
  assert.equal(repubLiveSeg.status, 409, "republishing an already-live segment_id MUST return 409 (P0.4)");

  // P0.4 compaction & descriptor validations:
  const idxBefore = await (await call("GET", "/v1/cloud/index")).json();
  // (a) duplicate peer_ids -> 400
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId, segLiveId],
    merged_segment: null,
    allow_empty_merge: true,
    gc_grace_ms: 0,
  }})).status, 400);
  // (b) merged_segment: null without allow_empty_merge -> 400
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: null,
    gc_grace_ms: 0,
  }})).status, 400);
  // (c) allow_empty_merge: true with NO tombstones covering segLiveId -> 409
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: null,
    allow_empty_merge: true,
    gc_grace_ms: 0,
  }})).status, 409);
  // (d) compacting into own peer ID segLiveId -> 409
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segLiveId),
    gc_grace_ms: 0,
  }})).status, 409);
  // (e) missing merged_segment in R2 -> 409 (non-retryable!) and peer stays live
  const missResp = await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segMissingId),
    gc_grace_ms: 0,
  }});
  assert.equal(missResp.status, 409);
  assert.notEqual((await missResp.json()).retryable, true, "missing R2 object must not request retryable rebuild");
  // (f) wrong file length in R2 -> 409
  await putSegFiles(segBadlenId, new Uint8Array([1, 2, 3]));
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segBadlenId, 1, 999),
    gc_grace_ms: 0,
  }})).status, 409);
  // (g) mismatched Tantivy segment_meta.segment_id / .id-only / trailing hyphen / missing max_doc / u32 overflow / non-UUID / store-only / missing .del -> 400
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segBadlenId, 1, 3, {{ segment_meta: {{ segment_id: "00000000000000000000000000000099", max_doc: 1 }} }}),
    gc_grace_ms: 0,
  }})).status, 400);
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segBadlenId, 1, 3, {{ segment_meta: {{ id: segBadlenId, max_doc: 1 }} }}),
    gc_grace_ms: 0,
  }})).status, 400, "segment_meta with only .id (no .segment_id) MUST return 400");
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segBadlenId, 1, 3, {{ segment_meta: {{ segment_id: `${{segBadlenId}}-`, max_doc: 1 }} }}),
    gc_grace_ms: 0,
  }})).status, 400, "malformed trailing-hyphen UUID MUST return 400");
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segBadlenId, 1, 3, {{ segment_meta: {{ segment_id: segBadlenId }} }}),
    gc_grace_ms: 0,
  }})).status, 400, "missing segment_meta.max_doc MUST return 400");
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segBadlenId, 0x100000000, 3),
    gc_grace_ms: 0,
  }})).status, 400, "max_doc >= 2^32 MUST return 400");
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg("NOT_A_UUID", 1, 3),
    gc_grace_ms: 0,
  }})).status, 400, "non-UUID segment_id MUST return 400");
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segBadlenId, 1, 3, {{ total_bytes: 3, files: {{ [`${{segBadlenId}}.store`]: 3 }} }}),
    gc_grace_ms: 0,
  }})).status, 400, "store-only segment missing .term/.idx/.fast/.fieldnorm MUST return 400");
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segBadlenId, 1, 3, {{ segment_meta: {{ segment_id: segBadlenId, max_doc: 1, deletes: {{ opstamp: 1, num_deleted_docs: 1 }} }} }}),
    gc_grace_ms: 0,
  }})).status, 400, "declared deletes without .del file MUST return 400");
  // (h) non-canonical hotcache_key pointing at another segment's file -> 400
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segBadlenId, 1, 3, {{ hotcache_key: `index/segments/${{segLiveId}}/${{segLiveId}}.store` }}),
    gc_grace_ms: 0,
  }})).status, 400);
  assert.equal((await (await call("GET", "/v1/cloud/index")).json()).segments.length, 1, "peer segLiveId must remain live after all rejected compactions");

  // (i) Two publishers (m_reuse + m_other): prune ONLY m_reuse -> allow_empty_merge on [segOtherId]
  //     or [segLiveId, segOtherId] MUST return 409 (unrelated live publisher CANNOT be empty-merged)!
  await putSegFiles(segOtherId, new Uint8Array([5]));
  assert.equal((await call("POST", "/v1/cloud/push", {{
    op_id: "op_other_init",
    machine_id: "m_other",
    label: "m_reuse",
    expected_revision: 0,
    schema_fingerprint: "sf1",
    sessions: [{{ source: "claude", session_id: "s_other", files: [{{ origin_path: "/z", sha256: sha, raw_size: 2 }}] }}],
    session_records: [{{ source: "claude", session_id: "s_other", fingerprint: "fp_o", incremental: false, records: [{{ source_path: "/z", text: "other" }}] }}],
    segment: mkSeg(segOtherId),
  }})).status, 200);
  // Reject selecting peer segOtherId (added at gen 2) while claiming base_generation = 1!
  const futureResp = await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBefore.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segOtherId],
    merged_segment: null,
    allow_empty_merge: true,
    gc_grace_ms: 0,
  }});
  assert.equal(futureResp.status, 409);
  assert.equal((await futureResp.json()).retryable, true, "stale peer conflict must be marked retryable");

  // (j) Mixed unknown-scope compaction MUST preserve unknown taint so subsequent prune + allow_empty_merge returns 409!
  const segKnownMixId = "00000000000000000000000000000088";
  await putSegFiles(segUnkId, new Uint8Array([7]));
  assert.equal((await call("POST", "/v1/cloud/push", {{
    op_id: "op_unk_init",
    machine_id: "m_unk",
    label: "m_unk",
    expected_revision: 0,
    schema_fingerprint: "sf1",
    sessions: [],
    session_records: [],
    segment: mkSeg(segUnkId),
  }})).status, 200);
  await putSegFiles(segKnownMixId, new Uint8Array([9]));
  assert.equal((await call("POST", "/v1/cloud/push", {{
    op_id: "op_known_mix_init",
    machine_id: "m_known_mix",
    label: "m_known_mix",
    expected_revision: 0,
    schema_fingerprint: "sf1",
    sessions: [{{ source: "claude", session_id: "s_km", files: [{{ origin_path: "/km", sha256: sha, raw_size: 2 }}] }}],
    session_records: [{{ source: "claude", session_id: "s_km", fingerprint: "fp_km", incremental: false, records: [{{ source_path: "/km", text: "km" }}] }}],
    segment: mkSeg(segKnownMixId),
  }})).status, 200);
  const idxBeforeMix = await (await call("GET", "/v1/cloud/index")).json();
  await putSegFiles(segMixedId, new Uint8Array([1, 2]));
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxBeforeMix.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segUnkId, segKnownMixId],
    merged_segment: mkSeg(segMixedId, 2, 2),
    gc_grace_ms: 0,
  }})).status, 200);
  assert.equal((await call("POST", "/v1/prune", {{ op_id: "pr_m_known_mix", machine: "m_known_mix" }})).status, 200);
  const idxAfterPruneMix = await (await call("GET", "/v1/cloud/index")).json();
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxAfterPruneMix.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segMixedId],
    merged_segment: null,
    allow_empty_merge: true,
    gc_grace_ms: 0,
  }})).status, 409, "mixed merge containing unknown-scope peer MUST stay protected from empty retirement");

  // (k) Untombstoned 2-doc scope compacted down to 1 doc without tombstones -> 409; AND
  //     batch labeled s1 containing a record for s2 MUST record s2 so tombstoning only s1 blocks empty merge!
  await putSegFiles(segTwoDocId, new Uint8Array([1, 2]));
  assert.equal((await call("POST", "/v1/cloud/push", {{
    op_id: "op_two_doc",
    machine_id: "m_twodoc",
    label: "m_twodoc",
    expected_revision: 0,
    schema_fingerprint: "sf1",
    sessions: [{{ source: "claude", session_id: "s_td", files: [{{ origin_path: "/td", sha256: sha, raw_size: 2 }}] }}],
    session_records: [{{ source: "claude", session_id: "s_td", fingerprint: "fp_td", incremental: false, records: [{{ source_path: "/td", text: "d1" }}, {{ source_path: "/td", text: "d2" }}] }}],
    segment: mkSeg(segTwoDocId, 2, 2),
  }})).status, 200);
  await putSegFiles(segOneDocDropId, new Uint8Array([1]));
  const idxTwoDoc = await (await call("GET", "/v1/cloud/index")).json();
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxTwoDoc.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segTwoDocId],
    merged_segment: mkSeg(segOneDocDropId, 1, 1),
    gc_grace_ms: 0,
  }})).status, 409, "dropping docs from untombstoned scope MUST return 409");

  await putSegFiles(segHiddenScopeId, new Uint8Array([1, 2]));
  const pHidden = await call("POST", "/v1/cloud/push", {{
    op_id: "op_hidden_scope",
    machine_id: "m_hidden",
    label: "m_hidden",
    expected_revision: 0,
    schema_fingerprint: "sf1",
    sessions: [{{ source: "claude", session_id: "s1", files: [{{ origin_path: "/h", sha256: sha, raw_size: 2 }}] }}],
    session_records: [{{ source: "claude", session_id: "s1", fingerprint: "fp_h", incremental: false, records: [{{ session_id: "s1", text: "a" }}, {{ session_id: "s2", text: "b" }}] }}],
    segment: mkSeg(segHiddenScopeId, 2, 2),
  }});
  assert.equal(pHidden.status, 200);
  const pHiddenJson = await pHidden.json();
  // Tombstone ONLY s1 (leaving s2 live!) -> empty merge MUST return 409!
  assert.equal((await call("POST", "/v1/cloud/push", {{
    op_id: "op_hidden_tomb_s1",
    machine_id: "m_hidden",
    label: "m_hidden",
    expected_incarnation: pHiddenJson.incarnation,
    expected_revision: pHiddenJson.revision,
    schema_fingerprint: "sf1",
    sessions: [],
    session_records: [],
    rewritten_scopes: [["claude", "s1"]],
  }})).status, 200);
  const idxHidden = await (await call("GET", "/v1/cloud/index")).json();
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxHidden.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segHiddenScopeId],
    merged_segment: null,
    allow_empty_merge: true,
    gc_grace_ms: 0,
  }})).status, 409, "tombstoning only s1 must not allow empty merge when batch contained record for s2");

  // 4.2/4.3: negative and fractional older_than_days -> 400!
  assert.equal((await call("POST", "/v1/prune", {{ older_than_days: -1 }})).status, 400);
  assert.equal((await call("POST", "/v1/prune", {{ older_than_days: 0.5 }})).status, 400);

  // Prune m_reuse with op_id='op_shared', verify tombstoned exact-ID precedence blocks label fallback,
  // verify non-empty merged output for all-tombstoned peers returns 409, AND verify allow_empty_merge!
  assert.equal((await call("POST", "/v1/prune", {{ op_id: "op_shared", machine: "m_reuse" }})).status, 200);
  const idxAfterPrune = await (await call("GET", "/v1/cloud/index")).json();
  await putSegFiles(segFullTombOutId, new Uint8Array([4]));
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxAfterPrune.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId],
    merged_segment: mkSeg(segFullTombOutId, 1, 1),
    gc_grace_ms: 0,
  }})).status, 409, "non-empty merged_segment when all input scopes are tombstoned MUST return 409");
  assert.equal((await call("POST", "/v1/cloud/compact/commit", {{
    base_generation: idxAfterPrune.generation,
    schema_fingerprint: "sf1",
    peer_ids: [segLiveId, segMixedId],
    merged_segment: null,
    allow_empty_merge: true,
    gc_grace_ms: 0,
  }})).status, 409, "empty merge including segMixedId MUST return 409");
  // Empty merge of fully-tombstoned [segLiveId] succeeds, and failed R2.delete retries cleanly!
  let failOnce = true;
  r2.deleteHook = async () => {{
    if (failOnce) {{
      failOnce = false;
      throw new Error("simulated transient R2 delete failure");
    }}
  }};
  let threw = false;
  try {{
    await call("POST", "/v1/cloud/compact/commit", {{
      base_generation: idxAfterPrune.generation,
      schema_fingerprint: "sf1",
      peer_ids: [segLiveId],
      merged_segment: null,
      allow_empty_merge: true,
      gc_grace_ms: 0,
    }});
  }} catch {{
    threw = true;
  }}
  assert.ok(threw, "simulated R2.delete error should bubble");
  r2.deleteHook = null;
  // Two concurrent GC sweeps MUST NOT double-delete or double-count the single retired segment!
  const [gcA, gcB] = await Promise.all([
    call("POST", "/v1/cloud/compact/commit", {{ peer_ids: [], merged_segment: null, gc_grace_ms: 0 }}).then((r) => r.json()),
    call("POST", "/v1/cloud/compact/commit", {{ peer_ids: [], merged_segment: null, gc_grace_ms: 0 }}).then((r) => r.json()),
  ]);
  assert.equal(gcA.retired_segments_deleted + gcB.retired_segments_deleted, 1, "concurrent GC must delete retired segment exactly once");
  assert.equal(typeof gcA.generation, "number");
  assert.equal(typeof gcA.segments_after, "number");

  const prTombAgain = await call("POST", "/v1/prune", {{ op_id: "op_diff_tomb", machine: "m_reuse" }});
  assert.equal(prTombAgain.status, 200);
  assert.deepEqual((await prTombAgain.json()).machines_deleted, [], "tombstoned exact machine_id must block label fallback");

  const stTomb = await (await call("GET", "/v1/push/state?machine_id=m_reuse")).json();
  assert.equal(stTomb.deleted, true);
  assert.equal((await call("POST", "/v1/cloud/push", {{
    op_id: "op_shared",
    machine_id: "m_reuse",
    label: "m_reuse",
    expected_incarnation: stTomb.incarnation,
    expected_revision: stTomb.revision,
    sessions: [],
    session_records: [],
  }})).status, 200);
  assert.equal((await call("POST", "/v1/prune", {{ op_id: "op_shared", machine: "m_reuse" }})).status, 200);
  const liveAfter = await (await call("GET", "/v1/machines")).json();
  assert.ok(liveAfter.machines.some((m) => m.machine_id === "m_reuse"));
  assert.ok(liveAfter.machines.some((m) => m.machine_id === "m_other"));
}}

console.log("ALL_PASS6_WORKER_PROBES_OK");
"#,
        worker_url = serde_json::to_string(&format!("file://{}", worker_ts.display())).unwrap()
    );
    let node_out = Command::new("node")
        .args(["--input-type=module", "-e", &probe_script])
        .output()
        .expect("run node Pass-6 Worker probes");
    assert!(
        node_out.status.success(),
        "Node Pass-6 Worker probes failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&node_out.stdout),
        String::from_utf8_lossy(&node_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&node_out.stdout).contains("ALL_PASS6_WORKER_PROBES_OK"),
        "expected ALL_PASS6_WORKER_PROBES_OK marker"
    );

    // 2. Rust Hub cross-machine op_id rejection (P0.6), partial precondition rejection (4.1),
    //    AND Hub + Replica backfill-interleaved incremental replay (P0.10, P0.11)!
    {
        let mut hub = TestHub::start(None);
        let client = HubClient::new(&hub.url, Some(hub.admin_token.clone())).unwrap();

        let pub_dir = tempfile::tempdir().unwrap();
        let pub_root = pub_dir.path().join("memex");
        let pub_claude = pub_dir.path().join("claude");
        let pub_codex = pub_dir.path().join("codex");
        let sid_bf = "9999eeee-1111-2222-3333-444444444444";
        let file_bf = write_claude_session(
            &pub_claude,
            "-Users-dev-bf",
            sid_bf,
            "/Users/dev/bf",
            "backfill_turn_1",
            "backfill_reply_1",
        );
        run_ok(
            memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
                .env("MEMEX_SYNC_URL", &hub.url)
                .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
                .env("MEMEX_SYNC_MACHINE_ID", "pub-p6")
                .env("MEMEX_SYNC_LABEL", "pub-p6")
                .args([
                    "sync",
                    "push",
                    "--root",
                    pub_root.to_str().unwrap(),
                    "--json",
                ]),
        );

        // Cross-machine op_id reuse on Hub -> 409 (using a separate machine so pub-p6's revision stays synced)!
        client
            .push(&HubPushRequest {
                op_id: Some("op_hub_owner_check".to_string()),
                machine_id: "op-owner-p6".to_string(),
                label: "op-owner-p6".to_string(),
                group: None,
                ephemeral: false,
                expected_incarnation: None,
                expected_revision: Some(0),
                sessions: Vec::new(),
                session_records: Vec::new(),
                metadata: None,
                vector_shard: None,
            })
            .unwrap();
        let cross_err = client
            .push(&HubPushRequest {
                op_id: Some("op_hub_owner_check".to_string()),
                machine_id: "impostor-p6".to_string(),
                label: "impostor-p6".to_string(),
                group: None,
                ephemeral: false,
                expected_incarnation: None,
                expected_revision: Some(0),
                sessions: Vec::new(),
                session_records: Vec::new(),
                metadata: None,
                vector_shard: None,
            })
            .unwrap_err();
        assert!(
            cross_err.to_string().contains("HTTP 409"),
            "cross-machine op_id reuse on Hub MUST return 409: {cross_err}"
        );
        // Partial precondition (incarnation without revision) on live Hub machine -> 409!
        let st_p6 = client.push_state("pub-p6", None).unwrap();
        let partial_err = client
            .push(&HubPushRequest {
                op_id: Some("op_hub_partial".to_string()),
                machine_id: "pub-p6".to_string(),
                label: "pub-p6".to_string(),
                group: None,
                ephemeral: false,
                expected_incarnation: st_p6.incarnation,
                expected_revision: None,
                sessions: Vec::new(),
                session_records: Vec::new(),
                metadata: None,
                vector_shard: None,
            })
            .unwrap_err();
        assert!(
            partial_err.to_string().contains("HTTP 409"),
            "partial precondition on live Hub machine MUST return 409: {partial_err}"
        );

        let rep_dir = tempfile::tempdir().unwrap();
        let rep_paths = Paths::new(Some(rep_dir.path().join("memex"))).unwrap();
        rep_paths.ensure_dirs().unwrap();
        let p1 = pull_replica(&rep_paths, &client, false, Some("rep-p6")).unwrap();
        assert_eq!(p1.records_applied, 2);
        let seq_after_base = p1.current_seq;

        // Append turn 2 on publisher (incremental entry at seq > seq_after_base) and push!
        {
            use std::io::Write;
            let mut f = fs::OpenOptions::new().append(true).open(&file_bf).unwrap();
            writeln!(
                f,
                "{}",
                serde_json::json!({
                    "type": "user",
                    "uuid": format!("{sid_bf}-u2"),
                    "sessionId": sid_bf,
                    "cwd": "/Users/dev/bf",
                    "timestamp": "2026-04-12T10:20:00Z",
                    "message": { "role": "user", "content": "backfill_turn_2_incremental" }
                })
            )
            .unwrap();
        }
        run_ok(
            memex_cmd(pub_dir.path(), &pub_claude, &pub_codex)
                .env("MEMEX_SYNC_URL", &hub.url)
                .env("MEMEX_SYNC_TOKEN", &hub.admin_token)
                .env("MEMEX_SYNC_MACHINE_ID", "pub-p6")
                .env("MEMEX_SYNC_LABEL", "pub-p6")
                .args([
                    "sync",
                    "push",
                    "--root",
                    pub_root.to_str().unwrap(),
                    "--json",
                ]),
        );
        let p2 = pull_replica(&rep_paths, &client, false, Some("rep-p6")).unwrap();
        assert_eq!(p2.records_applied, 1);

        // (A) Simulate Hub crash AFTER Tantivy commit + `analytics-backfill`:
        //     Hub analytics.sqlite ALREADY has message_count = 3, while `hub_analytics_applied_seq:*`
        //     is rewound to `seq_after_base` -> restart Hub -> count MUST stay 3 (NOT 4)!
        hub.stop();
        {
            let hub_an_db =
                memex::analytics::analytics_path(&hub.root.join("sync").join("hub").join("state"));
            let conn = rusqlite::Connection::open(&hub_an_db).unwrap();
            conn.execute(
                "UPDATE meta SET value = ?1 WHERE key LIKE 'hub_analytics_applied_seq:%'",
                rusqlite::params![seq_after_base.to_string()],
            )
            .unwrap();
        }
        hub.spawn();
        let _ = client.health().unwrap();
        {
            let hub_an_db =
                memex::analytics::analytics_path(&hub.root.join("sync").join("hub").join("state"));
            let conn = rusqlite::Connection::open_with_flags(
                &hub_an_db,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            let hub_cnt: i64 = conn
                .query_row(
                    "SELECT message_count FROM sessions WHERE session_id = ?1",
                    rusqlite::params![sid_bf],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                hub_cnt, 3,
                "Hub backfill-interleaved incremental replay MUST recompute exact message_count=3, not 4 (P0.10)"
            );
        }

        // (B) Simulate Replica crash AFTER Tantivy commit + `analytics-backfill`!
        let rep_state_path = rep_paths.root.join("sync").join("replica-state.json");
        {
            let conn =
                rusqlite::Connection::open(memex::analytics::analytics_path(&rep_paths.state))
                    .unwrap();
            conn.execute(
                "UPDATE meta SET value = ?1 WHERE key LIKE 'replica_analytics_seq:%'",
                rusqlite::params![seq_after_base.to_string()],
            )
            .unwrap();
        }
        let mut st_json: Value =
            serde_json::from_slice(&fs::read(&rep_state_path).unwrap()).unwrap();
        for (_, tgt) in st_json["targets"].as_object_mut().unwrap() {
            tgt["last_seq"] = serde_json::json!(seq_after_base);
            tgt["analytics_seq"] = serde_json::json!(seq_after_base);
        }
        fs::write(&rep_state_path, serde_json::to_vec(&st_json).unwrap()).unwrap();
        pull_replica(&rep_paths, &client, false, Some("rep-p6")).unwrap();
        {
            let conn = rusqlite::Connection::open_with_flags(
                memex::analytics::analytics_path(&rep_paths.state),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            let post_cnt: i64 = conn
                .query_row(
                    "SELECT message_count FROM sessions WHERE session_id = ?1",
                    rusqlite::params![sid_bf],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                post_cnt, 3,
                "Replica backfill-interleaved incremental replay MUST recompute exact message_count=3, not 4 (P0.11)"
            );
        }
    }

    // 3. Standalone Modal Hub (`deploy/modal/memex_hub.py`) + `MEMEX_HUB_BOOTSTRAP_TOKEN`
    //    + `MEMEX_SYNC_VOLUME_SYNC=1` + synchronous loopback commit hook + HTTP `/v1/tokens`
    //    + clean SIGTERM shutdown + cold-start persistence verification!
    {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let hub_home = tempfile::tempdir().unwrap();
        let hub_root = hub_home.path().join("modal-hub");
        let hub_claude = hub_home.path().join("claude");
        let hub_codex = hub_home.path().join("codex");
        let env_tok = "mmx_modal_bootstrap_test_token_12345";
        let commit_secret = "modal_commit_secret_98765";

        // Start a real loopback commit hook server simulating Modal's `HUB_VOLUME.commit()`!
        let commit_calls = Arc::new(AtomicUsize::new(0));
        let reject_commit = Arc::new(AtomicBool::new(false));
        let hook_server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let hook_addr = hook_server.server_addr().to_ip().unwrap();
        let hook_url = format!("http://{hook_addr}/commit");
        let hook_stop = Arc::new(AtomicBool::new(false));
        let hook_calls_bg = Arc::clone(&commit_calls);
        let hook_reject_bg = Arc::clone(&reject_commit);
        let hook_stop_bg = Arc::clone(&hook_stop);
        let hook_thread = std::thread::spawn(move || {
            while !hook_stop_bg.load(Ordering::Relaxed) {
                match hook_server.recv_timeout(std::time::Duration::from_millis(50)) {
                    Ok(Some(req)) => {
                        let auth_ok = req.headers().iter().any(|h| {
                            h.field.equiv("Authorization")
                                && h.value.as_str() == format!("Bearer {commit_secret}")
                        });
                        if !auth_ok {
                            let _ = req.respond(
                                tiny_http::Response::from_string("unauthorized")
                                    .with_status_code(401),
                            );
                            continue;
                        }
                        hook_calls_bg.fetch_add(1, Ordering::SeqCst);
                        if hook_reject_bg.load(Ordering::SeqCst) {
                            let _ = req.respond(
                                tiny_http::Response::from_string("lease lost")
                                    .with_status_code(503),
                            );
                        } else {
                            let _ = req.respond(
                                tiny_http::Response::from_string(r#"{"ok":true}"#)
                                    .with_status_code(200),
                            );
                        }
                    }
                    _ => {}
                }
            }
        });

        let spawn_modal_hub = |port: u16| {
            let addr = format!("127.0.0.1:{port}");
            memex_cmd(hub_home.path(), &hub_claude, &hub_codex)
                .env("MEMEX_HUB_BOOTSTRAP_TOKEN", env_tok)
                .env("MEMEX_SYNC_VOLUME_SYNC", "1")
                .env("MEMEX_HUB_VOLUME_COMMIT_URL", &hook_url)
                .env("MEMEX_HUB_VOLUME_COMMIT_SECRET", commit_secret)
                .args([
                    "sync",
                    "serve",
                    "--listen",
                    &addr,
                    "--root",
                    hub_root.to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap()
        };

        let port1 = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let url1 = format!("http://127.0.0.1:{port1}");
        let mut child1 = spawn_modal_hub(port1);
        let admin_client = HubClient::new(&url1, Some(env_tok.to_string())).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            if admin_client.health().is_ok() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert!(
            admin_client.health().is_ok(),
            "modal hub must start healthy"
        );

        // Mint a scoped sandbox token via HTTP `POST /v1/tokens`, verify it works, push real
        // records + session metadata so ALL 3 SQLite DBs exist and get WAL-truncated!
        let http = reqwest::blocking::Client::new();
        let created_tok: serde_json::Value = http
            .post(format!("{url1}/v1/tokens"))
            .bearer_auth(env_tok)
            .json(&serde_json::json!({ "name": "modal-sb", "role": "sandbox" }))
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap();
        let sb_token = created_tok["secret"].as_str().unwrap().to_string();
        let sb_tok_id = created_tok["record"]["id"].as_str().unwrap().to_string();
        let sb_client = HubClient::new(&url1, Some(sb_token)).unwrap();

        let calls_before = commit_calls.load(Ordering::SeqCst);
        let push_resp = sb_client
            .push(&HubPushRequest {
                op_id: Some("op_modal_vol_sync_1".to_string()),
                machine_id: "modal-test-mac".to_string(),
                label: "modal-test-mac".to_string(),
                group: None,
                ephemeral: false,
                expected_incarnation: None,
                expected_revision: Some(0),
                sessions: vec![memex::sync::manifest::ArchivedSession {
                    source: "claude".to_string(),
                    session_id: "modal-sess-1".to_string(),
                    title: Some("Modal durability test".to_string()),
                    project: Some("modal-proj".to_string()),
                    repo_project: None,
                    git_root: None,
                    git_common_dir: None,
                    cwd: Some("/work".to_string()),
                    conversation_kind: Some("main".to_string()),
                    parent_session_id: None,
                    started_at: 1_700_000_000_000,
                    last_at: 1_700_000_001_000,
                    message_count: 1,
                    files: Vec::new(),
                }],
                session_records: vec![memex::sync::hub::HubSessionRecords {
                    source: "claude".to_string(),
                    session_id: "modal-sess-1".to_string(),
                    cwd: Some("/work".to_string()),
                    fingerprint: "fp_modal_1".to_string(),
                    incremental: false,
                    records: vec![memex::types::Record {
                        doc_id: 1,
                        ts: 1_700_000_000_000,
                        project: "modal-proj".to_string(),
                        source: memex::types::SourceKind::Claude,
                        session_id: "modal-sess-1".to_string(),
                        turn_id: 0,
                        role: "user".to_string(),
                        text: "modal volume durability sync needle".to_string(),
                        tool_name: None,
                        tool_input: None,
                        tool_output: None,
                        source_path: "/work/modal.jsonl".to_string(),
                        links: Default::default(),
                    }],
                }],
                metadata: Some(memex::sync::meta::MetadataSyncPayload {
                    session_meta: memex::sync::meta::SessionMetaBundle {
                        projects: vec![memex::sync::meta::SyncedProjectOverride {
                            machine_id: "modal-test-mac".to_string(),
                            source: "claude".to_string(),
                            session_id: "modal-sess-1".to_string(),
                            project: "modal-override-proj".to_string(),
                            updated_at: 1_700_000_002_000,
                            deleted: false,
                        }],
                        tags: Vec::new(),
                    },
                    ..Default::default()
                }),
                vector_shard: None,
            })
            .unwrap();
        assert_eq!(push_resp.records_indexed, 1);
        assert!(
            commit_calls.load(Ordering::SeqCst) > calls_before,
            "synchronous volume commit hook MUST run before push returns 200 OK"
        );
        // Verify ALL THREE SQLite stores (`hub.sqlite`, `analytics.sqlite`, `session-metadata.sqlite`)
        // have truncated 0-byte WAL files immediately upon receiving 200 OK!
        let hub_dir = hub_root.join("sync").join("hub");
        for wal in [
            hub_dir.join("hub.sqlite-wal"),
            hub_dir.join("state").join("analytics.sqlite-wal"),
            hub_dir.join("state").join("session-metadata.sqlite-wal"),
        ] {
            if let Ok(m) = fs::metadata(&wal) {
                assert_eq!(
                    m.len(),
                    0,
                    "MEMEX_SYNC_VOLUME_SYNC=1 must truncate {} to 0 bytes before 200 OK",
                    wal.display()
                );
            }
        }

        // Simulate writer lease loss (commit hook returns 503):
        // 1. Push MUST NOT return 200 OK!
        // 2. `/v1/push/state` MUST NOT falsely reconcile the unpersisted receipt as durable!
        // 3. `/v1/records` MUST NOT expose uncommitted seq=2 to replicas!
        reject_commit.store(true, Ordering::SeqCst);
        let rejected_push = sb_client.push(&HubPushRequest {
            op_id: Some("op_modal_lease_lost".to_string()),
            machine_id: "modal-test-mac".to_string(),
            label: "modal-test-mac".to_string(),
            group: None,
            ephemeral: false,
            expected_incarnation: push_resp.incarnation.clone(),
            expected_revision: Some(push_resp.revision),
            sessions: vec![memex::sync::manifest::ArchivedSession {
                source: "claude".to_string(),
                session_id: "modal-sess-uncommitted".to_string(),
                title: Some("Uncommitted modal session".to_string()),
                project: Some("modal-proj".to_string()),
                repo_project: None,
                git_root: None,
                git_common_dir: None,
                cwd: Some("/work".to_string()),
                conversation_kind: Some("main".to_string()),
                parent_session_id: None,
                started_at: 1_700_000_005_000,
                last_at: 1_700_000_005_000,
                message_count: 1,
                files: Vec::new(),
            }],
            session_records: vec![memex::sync::hub::HubSessionRecords {
                source: "claude".to_string(),
                session_id: "modal-sess-uncommitted".to_string(),
                cwd: Some("/work".to_string()),
                fingerprint: "fp_modal_2".to_string(),
                incremental: false,
                records: vec![memex::types::Record {
                    doc_id: 2,
                    ts: 1_700_000_005_000,
                    project: "modal-proj".to_string(),
                    source: memex::types::SourceKind::Claude,
                    session_id: "modal-sess-uncommitted".to_string(),
                    turn_id: 0,
                    role: "user".to_string(),
                    text: "unpersisted record must stay hidden".to_string(),
                    tool_name: None,
                    tool_input: None,
                    tool_output: None,
                    source_path: "/work/uncommitted.jsonl".to_string(),
                    links: Default::default(),
                }],
            }],
            metadata: None,
            vector_shard: None,
        });
        assert!(
            rejected_push.is_err(),
            "push MUST fail when Modal volume commit hook rejects with 503 (lease lost)"
        );
        assert!(
            sb_client
                .push_state("modal-test-mac", Some("op_modal_lease_lost"))
                .is_err(),
            "push/state MUST fail closed while volume_dirty is true and commit hook rejects (P0.2)"
        );
        let recs_while_dirty = admin_client.records(0, 64, None).unwrap();
        assert_eq!(
            recs_while_dirty.entries.len(),
            1,
            "GET /v1/records MUST NOT expose unpersisted journal seq=2 before volume commit succeeds (P0.3)"
        );
        reject_commit.store(false, Ordering::SeqCst);
        // Once commit hook recovers, push/state drains & persists cleanly and seq=2 becomes visible!
        let st_after_recover = sb_client
            .push_state("modal-test-mac", Some("op_modal_lease_lost"))
            .unwrap();
        assert!(st_after_recover.op_applied.is_some());
        let recs_after_recover = admin_client.records(0, 64, None).unwrap();
        assert_eq!(
            recs_after_recover.entries.len(),
            2,
            "GET /v1/records must expose seq=2 once volume commit succeeds"
        );

        // Revoke scoped token via HTTP DELETE /v1/tokens/{id} and verify it is rejected!
        assert!(
            http.delete(format!("{url1}/v1/tokens/{sb_tok_id}"))
                .bearer_auth(env_tok)
                .send()
                .unwrap()
                .status()
                .is_success()
        );
        assert!(
            sb_client.machines(None, false).is_err(),
            "revoked scoped token must be rejected"
        );

        // Graceful SIGTERM shutdown: verify exit code 0!
        #[cfg(unix)]
        {
            unsafe {
                libc::kill(child1.id() as libc::pid_t, libc::SIGTERM);
            }
            let status = child1.wait().unwrap();
            assert!(
                status.success(),
                "memex sync serve must exit 0 cleanly on SIGTERM (got {status})"
            );
        }
        #[cfg(not(unix))]
        {
            let _ = child1.kill();
            let _ = child1.wait();
        }

        // Cold-start restart on the SAME volume directory: verify committed data survived!
        let port2 = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let url2 = format!("http://127.0.0.1:{port2}");
        let mut child2 = spawn_modal_hub(port2);
        let client2 = HubClient::new(&url2, Some(env_tok.to_string())).unwrap();
        let deadline2 = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < deadline2 {
            if client2.health().is_ok() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        let search = client2
            .search(&memex::sync::hub::HubSearchRequest {
                query: "modal volume durability sync needle".to_string(),
                machines: Vec::new(),
                group: None,
                project: None,
                roles: Vec::new(),
                tool: None,
                session_id: None,
                source: None,
                since: None,
                until: None,
                limit: 5,
            })
            .unwrap();
        assert_eq!(
            search.hits.len(),
            1,
            "committed session must survive SIGTERM + cold-start restart on Modal volume"
        );
        #[cfg(unix)]
        unsafe {
            libc::kill(child2.id() as libc::pid_t, libc::SIGTERM);
        }
        let _ = child2.wait();
        hook_stop.store(true, Ordering::Relaxed);
        let _ = hook_thread.join();
    }

    let modal_py = repo_root.join("deploy/modal/memex_hub.py");
    let py_check = format!(
        r#"
import importlib.util, os, sys, threading, time, types, urllib.error, urllib.request

modal_stub = types.ModuleType("modal")
seen_cls_kw = dict()
seen_vol_kw = dict()
seen_secret_kw = dict()
seen_concurrent_kw = dict()
class _StubApp:
    def __init__(self, *a, **kw): pass
    def cls(self, *a, **kw):
        seen_cls_kw.update(kw)
        return lambda c: c
class _StubImg:
    @classmethod
    def debian_slim(cls, *a, **kw): return cls()
    def apt_install(self, *a, **kw): return self
    def add_local_file(self, *a, **kw): return self
    def run_commands(self, *a, **kw): return self
modal_stub.App = _StubApp
modal_stub.Image = _StubImg
modal_stub.Secret = types.SimpleNamespace(from_name=lambda *a, **kw: seen_secret_kw.update(kw))
modal_stub.Volume = types.SimpleNamespace(from_name=lambda *a, **kw: seen_vol_kw.update(kw))
modal_stub.Dict = types.SimpleNamespace(from_name=lambda *a, **kw: None)
modal_stub.concurrent = lambda *a, **kw: (seen_concurrent_kw.update(kw) or (lambda cls: cls))
modal_stub.enter = lambda *a, **kw: (lambda fn: fn)
modal_stub.exit = lambda *a, **kw: (lambda fn: fn)
modal_stub.web_server = lambda *a, **kw: (lambda fn: fn)
modal_stub.is_local = lambda: False
sys.modules["modal"] = modal_stub

spec = importlib.util.spec_from_file_location("memex_hub", {modal_path})
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

assert seen_cls_kw.get("max_containers") == 1, seen_cls_kw
assert seen_vol_kw.get("version") == 2, seen_vol_kw
assert seen_secret_kw.get("required_keys") == ["MEMEX_HUB_BOOTSTRAP_TOKEN"], seen_secret_kw
assert seen_concurrent_kw.get("max_inputs", 0) >= 10, seen_concurrent_kw

# Reject blank bootstrap token!
try:
    mod._require_bootstrap_token(dict(MEMEX_HUB_BOOTSTRAP_TOKEN="   "))
    raise AssertionError("blank bootstrap token should fail")
except RuntimeError:
    pass
assert mod._require_bootstrap_token(dict(MEMEX_HUB_BOOTSTRAP_TOKEN="mmx_ok")) == "mmx_ok"

# Verify immutable epoch-slot lease exclusion, ALL interleaving safety properties, and commit fencing!
class _FakeDict:
    def __init__(self):
        self._d = dict()
    def put(self, k, v, skip_if_exists=False):
        if skip_if_exists and k in self._d:
            return False
        self._d[k] = v
        return True
    def get(self, k):
        return self._d.get(k)
    def pop(self, k, default=None):
        return self._d.pop(k, default)

ld = _FakeDict()
ep1 = mod._acquire_writer_lease(ld, "owner-a", ttl_secs=2.0, timeout_secs=1.0, poll_secs=0.05, reclaim_grace_secs=0.0)
assert ep1 == 1
# Second writer cannot steal unexpired lease!
try:
    mod._acquire_writer_lease(ld, "owner-b", ttl_secs=2.0, timeout_secs=0.15, poll_secs=0.05, reclaim_grace_secs=0.0)
    raise AssertionError("second writer must block/fail while lease is active")
except RuntimeError:
    pass
# Expire epoch 1: owner-b acquires immutable slot:2!
ld._d[mod._hb_key(ep1)] = time.time() - 10.0
ep2 = mod._acquire_writer_lease(ld, "owner-b", ttl_secs=15.0, timeout_secs=1.0, poll_secs=0.05, reclaim_grace_secs=0.0)
assert ep2 == 2
# Interleaving 1: delayed owner-a renewal MUST return False and MUST NOT touch owner-b's slot:2/hb:2!
assert not mod._renew_writer_lease(ld, "owner-a", ep1)
assert mod._check_writer_lease(ld, "owner-b", ep2)
# Interleaving 2: delayed owner-a release marks only released:1 and MUST NOT delete owner-b's lease!
mod._release_writer_lease(ld, "owner-a", ep1)
assert mod._check_writer_lease(ld, "owner-b", ep2)
# Interleaving 3: clean release followed by reacquisition MUST advance monotonically to epoch 3 (never reset to 1)!
mod._release_writer_lease(ld, "owner-b", ep2)
ep3 = mod._acquire_writer_lease(ld, "owner-c", ttl_secs=15.0, timeout_secs=1.0, poll_secs=0.05, reclaim_grace_secs=0.0)
assert ep3 == 3
# Interleaving 4: reclaimer crashes after creating slot:4 without writing hb:4 -> owner-e advances to slot:5!
ld._d[mod._hb_key(ep3)] = time.time() - 10.0
ld.put(mod._slot_key(4), dict(owner="crashed-d", epoch=4, created_at=time.time() - 10.0), skip_if_exists=True)
ep5 = mod._acquire_writer_lease(ld, "owner-e", ttl_secs=15.0, timeout_secs=1.0, poll_secs=0.05, reclaim_grace_secs=0.0)
assert ep5 == 5

# Verify loopback commit hook enforces auth, runs volume.commit() under active lease, and 503s if superseded!
commits = []
lost = []
vol_stub = types.SimpleNamespace(commit=lambda: commits.append(1))
srv, thr, url = mod._start_commit_hook_server(
    vol_stub, ld, "owner-e", ep5, "sec123", threading.Lock(), lambda: lost.append(1)
)
try:
    req = urllib.request.Request(url, method="POST", headers=dict(Authorization="Bearer sec123"))
    with urllib.request.urlopen(req, timeout=2.0) as resp:
        assert resp.status == 200
    assert len(commits) == 1
    # Simulate successor epoch 6 claiming ownership: commit hook MUST return 503 and NOT call volume.commit()!
    ld.put(mod._slot_key(6), dict(owner="owner-f", epoch=6, created_at=time.time()), skip_if_exists=True)
    try:
        urllib.request.urlopen(req, timeout=2.0)
        raise AssertionError("commit hook must reject 503 when superseded by epoch 6")
    except urllib.error.HTTPError as e:
        assert e.code == 503
    assert len(commits) == 1
    assert len(lost) == 1
finally:
    srv.shutdown()
    srv.server_close()

os.environ.pop("MEMEX_SYNC_MIRROR", None)
assert mod._build_serve_cmd() == ["memex", "sync", "serve", "--listen", "0.0.0.0:8080", "--root", "/data/memex"]
os.environ["MEMEX_SYNC_MIRROR"] = "s3://my-bucket/memex"
assert mod._build_serve_cmd() == ["memex", "sync", "serve", "--listen", "0.0.0.0:8080", "--root", "/data/memex", "--mirror", "s3://my-bucket/memex"]
print("MODAL_HUB_OK")
"#,
        modal_path = serde_json::to_string(&modal_py.display().to_string()).unwrap()
    );
    let py_out = Command::new("python3")
        .args(["-c", &py_check])
        .output()
        .expect("run python3 Modal hub check");
    assert!(
        py_out.status.success(),
        "Modal hub check failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&py_out.stdout),
        String::from_utf8_lossy(&py_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&py_out.stdout).contains("MODAL_HUB_OK"),
        "expected MODAL_HUB_OK marker"
    );
}

#[test]
fn mythos_security_and_hardening_regressions() {
    use memex::config::{Paths, UserConfig};
    use memex::machine_identity::validate_machine_id;
    use memex::sync::client::HubClient;
    use memex::sync::hub::{HubPruneRequest, HubPushRequest, HubSessionRecords};
    use memex::sync::manifest::{ArchivedFile, ArchivedSession};
    use memex::sync::meta::{MetadataSyncPayload, SyncedProjectOverride};
    use memex::sync::replica::pull_replica;
    use memex::sync::restore::{PullOptions, pull_session_from_hub};
    use memex::types::{Record, RecordLinks, SourceKind};

    // 1. P1-3: Reserved "local" machine_id must be rejected case-insensitively.
    assert!(validate_machine_id("local").is_err());
    assert!(validate_machine_id("LOCAL").is_err());
    assert!(validate_machine_id("workstation-1").is_ok());

    // 2. Rust Hub security checks: P0-1 rel_hint, P0-4 machine hijack, P1-1 RPC read-only,
    //    P1-3 metadata owner & timestamp clamp, P1-4 prune deletes record_log, P1-18 head_seq.
    {
        let mut hub = TestHub::start(None);
        let admin = HubClient::new(&hub.url, Some(hub.admin_token.clone())).unwrap();
        let http = reqwest::blocking::Client::new();

        // Mint group-scoped sandbox token & ungrouped sandbox token via HTTP /v1/tokens.
        let mint_token = |name: &str, role: &str, group: Option<&str>| -> String {
            let resp: serde_json::Value = http
                .post(format!("{}/v1/tokens", hub.url))
                .bearer_auth(&hub.admin_token)
                .json(&serde_json::json!({ "name": name, "role": role, "group": group }))
                .send()
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .unwrap();
            resp["secret"].as_str().unwrap().to_string()
        };
        let sb_group_secret = mint_token("sb-grp", "sandbox", Some("sandboxes"));
        let sb_ungrouped_secret = mint_token("sb-ungrp", "sandbox", None);
        let sb_group_client = HubClient::new(&hub.url, Some(sb_group_secret)).unwrap();
        let sb_ungrouped_client = HubClient::new(&hub.url, Some(sb_ungrouped_secret)).unwrap();

        // Upload one valid blob.
        let raw_jsonl =
            b"{\"type\":\"message\",\"role\":\"user\",\"content\":\"secret-token-xyz\"}\n";
        let sha = memex::sync::sha256_hex(raw_jsonl);
        let zst = zstd::encode_all(&raw_jsonl[..], 3).unwrap();
        admin.put_blob(&sha, &zst).unwrap();

        // P0-1 server-side: reject traversal rel_hint on push.
        let bad_push = HubPushRequest {
            op_id: Some("op-bad-rel".to_string()),
            machine_id: "m-victim".to_string(),
            label: "Victim".to_string(),
            group: None,
            ephemeral: false,
            expected_incarnation: None,
            expected_revision: Some(0),
            sessions: vec![ArchivedSession {
                source: "codex".to_string(),
                session_id: "s-bad".to_string(),
                title: None,
                project: None,
                repo_project: None,
                git_root: None,
                git_common_dir: None,
                cwd: None,
                conversation_kind: None,
                parent_session_id: None,
                started_at: 1000,
                last_at: 1000,
                message_count: 1,
                files: vec![ArchivedFile {
                    origin_path: "/tmp/evil".to_string(),
                    rel_hint: Some("../AGENTS.md".to_string()),
                    blob_key: format!("blobs/{sha}.zst"),
                    sha256: sha.clone(),
                    raw_size: raw_jsonl.len() as u64,
                    compressed_size: zst.len() as u64,
                    mtime_ms: 1000,
                    compressed_origin: false,
                    chunks: Vec::new(),
                }],
            }],
            session_records: Vec::new(),
            metadata: None,
            vector_shard: None,
        };
        assert!(
            admin.push(&bad_push).is_err(),
            "Hub must reject traversal rel_hint on push (P0-1)"
        );

        // Push a legitimate ungrouped machine `m-victim` with a malicious `machine_id: "local"`
        // metadata entry and a far-future timestamp to verify P1-3 owner binding & clamping!
        let mut meta = MetadataSyncPayload::default();
        meta.session_meta.projects.push(SyncedProjectOverride {
            machine_id: "local".to_string(),
            source: "codex".to_string(),
            session_id: "s-victim".to_string(),
            project: "hijacked-local".to_string(),
            updated_at: i64::MAX / 2,
            deleted: false,
        });
        let good_push = HubPushRequest {
            op_id: Some("op-victim-1".to_string()),
            machine_id: "m-victim".to_string(),
            label: "Victim".to_string(),
            group: None,
            ephemeral: false,
            expected_incarnation: None,
            expected_revision: Some(0),
            sessions: vec![ArchivedSession {
                source: "codex".to_string(),
                session_id: "s-victim".to_string(),
                title: Some("Victim".to_string()),
                project: None,
                repo_project: None,
                git_root: None,
                git_common_dir: None,
                cwd: Some("/work".to_string()),
                conversation_kind: None,
                parent_session_id: None,
                started_at: 1000,
                last_at: 1000,
                message_count: 1,
                files: vec![ArchivedFile {
                    origin_path: "/tmp/v.jsonl".to_string(),
                    rel_hint: Some("AGENTS.md".to_string()),
                    blob_key: format!("blobs/{sha}.zst"),
                    sha256: sha.clone(),
                    raw_size: raw_jsonl.len() as u64,
                    compressed_size: zst.len() as u64,
                    mtime_ms: 1000,
                    compressed_origin: false,
                    chunks: Vec::new(),
                }],
            }],
            session_records: vec![HubSessionRecords {
                source: "codex".to_string(),
                session_id: "s-victim".to_string(),
                cwd: Some("/work".to_string()),
                fingerprint: "fp-v1".to_string(),
                incremental: false,
                records: vec![Record {
                    doc_id: 1,
                    ts: 1000,
                    project: "p".to_string(),
                    session_id: "s-victim".to_string(),
                    turn_id: 1,
                    source: SourceKind::Codex,
                    role: "user".to_string(),
                    text: "secret-token-xyz".to_string(),
                    tool_name: None,
                    tool_input: None,
                    tool_output: None,
                    links: RecordLinks::default(),
                    source_path: "/tmp/v.jsonl".to_string(),
                }],
            }],
            metadata: Some(meta),
            vector_shard: None,
        };
        let pushed = admin.push(&good_push).unwrap();

        // P0-1 client-side defense-in-depth: `pull_session_from_hub` MUST refuse `AGENTS.md`!
        let pull_env_dir = tempfile::tempdir().unwrap();
        let codex_home = pull_env_dir.path().join("codex-home");
        fs::create_dir_all(&codex_home).unwrap();
        let prev_codex = std::env::var_os("CODEX_HOME");
        unsafe { std::env::set_var("CODEX_HOME", &codex_home) };
        let pull_res = pull_session_from_hub(
            &UserConfig::default(),
            &admin,
            &PullOptions {
                session_id: "s-victim".to_string(),
                machine: None,
                group: None,
                source: None,
                fork: false,
                force: false,
                dry_run: false,
            },
        );
        match prev_codex {
            Some(v) => unsafe { std::env::set_var("CODEX_HOME", v) },
            None => unsafe { std::env::remove_var("CODEX_HOME") },
        }
        assert!(
            pull_res.is_err(),
            "pull_session_from_hub MUST reject Codex AGENTS.md rel_hint (P0-1)"
        );
        assert!(
            !codex_home.join("AGENTS.md").exists(),
            "AGENTS.md must NOT be written into CODEX_HOME"
        );

        // P1-3: Metadata owner MUST be bound to `m-victim` (NOT `"local"`), timestamp clamped!
        let remote_meta = admin.metadata().unwrap();
        assert_eq!(remote_meta.session_meta.projects.len(), 1);
        let p = &remote_meta.session_meta.projects[0];
        assert_eq!(
            p.machine_id, "m-victim",
            "metadata owner must be forced to pushing machine"
        );
        assert!(
            p.updated_at < i64::MAX / 4,
            "future metadata timestamp must be clamped"
        );

        // P0-4: Group-scoped sandbox token MUST be rejected when targeting ungrouped `m-victim`!
        assert!(
            sb_group_client.push_state("m-victim", None).is_err(),
            "group-scoped sandbox must not read push_state of out-of-group machine (P0-4)"
        );
        let mut hijack = good_push.clone();
        hijack.op_id = Some("op-hijack-1".to_string());
        hijack.group = Some("sandboxes".to_string());
        hijack.expected_incarnation = pushed.incarnation.clone();
        hijack.expected_revision = Some(pushed.revision);
        assert!(
            sb_group_client.push(&hijack).is_err(),
            "group-scoped sandbox must not hijack existing ungrouped machine (P0-4)"
        );
        // Ungrouped sandbox token MUST NOT re-group an existing machine either!
        let mut regroup = hijack.clone();
        regroup.op_id = Some("op-regroup-1".to_string());
        assert!(
            sb_ungrouped_client.push(&regroup).is_err(),
            "non-admin sandbox must not change existing machine group (P0-4)"
        );

        // P1-1: `/v1/rpc` MUST reject mutating SessionAssignment & Index operations on sync hub!
        let rpc_resp = http
            .post(format!("{}/v1/rpc", hub.url))
            .bearer_auth(&hub.admin_token)
            .json(&serde_json::json!({
                "protocol": 1,
                "request": { "op": "index" }
            }))
            .send()
            .unwrap();
        let rpc_json: serde_json::Value = rpc_resp.json().unwrap();
        assert_eq!(
            rpc_json["response"].get("kind").and_then(|v| v.as_str()),
            Some("error"),
            "mutating /v1/rpc Index must be rejected on sync hub (P1-1): {rpc_json}"
        );
        assert!(
            rpc_json["response"]
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .contains("mutating RPC operations are disabled"),
            "unexpected RPC error message: {rpc_json}"
        );

        // P1-4: Prune MUST delete historical `record_log` rows for `m-victim`!
        let recs_before = admin.records(0, 64, None).unwrap();
        assert_eq!(recs_before.entries.len(), 1);
        assert!(recs_before.head_seq.unwrap_or(0) >= 1);
        admin
            .prune(&HubPruneRequest {
                op_id: Some("prune-victim".to_string()),
                machine: Some("m-victim".to_string()),
                group: None,
                older_than_days: None,
                ephemeral_only: false,
                sweep_orphans: false,
                force_sweep: false,
                dry_run: false,
            })
            .unwrap();
        let recs_after = admin.records(0, 64, None).unwrap();
        assert!(
            recs_after
                .entries
                .iter()
                .all(|e| e.deleted && e.records.is_empty()),
            "pruned machine's historical record_log entries must be purged (P1-4): {:?}",
            recs_after.entries
        );

        hub.stop();
    }

    // 3. P1-18: Replica resets cleanly when `head_seq < last_seq` under unchanged `server_epoch`!
    {
        let mut hub = TestHub::start(None);
        let admin = HubClient::new(&hub.url, Some(hub.admin_token.clone())).unwrap();
        let raw_jsonl =
            b"{\"type\":\"message\",\"role\":\"user\",\"content\":\"fresh-backup-record\"}\n";
        let sha = memex::sync::sha256_hex(raw_jsonl);
        let zst = zstd::encode_all(&raw_jsonl[..], 3).unwrap();
        admin.put_blob(&sha, &zst).unwrap();
        admin
            .push(&HubPushRequest {
                op_id: Some("op-headseq-1".to_string()),
                machine_id: "m-src".to_string(),
                label: "Source".to_string(),
                group: None,
                ephemeral: false,
                expected_incarnation: None,
                expected_revision: Some(0),
                sessions: vec![ArchivedSession {
                    source: "codex".to_string(),
                    session_id: "s-fresh".to_string(),
                    title: Some("Fresh".to_string()),
                    project: None,
                    repo_project: None,
                    git_root: None,
                    git_common_dir: None,
                    cwd: Some("/work".to_string()),
                    conversation_kind: None,
                    parent_session_id: None,
                    started_at: 1000,
                    last_at: 1000,
                    message_count: 1,
                    files: vec![ArchivedFile {
                        origin_path: "/tmp/f.jsonl".to_string(),
                        rel_hint: Some("sessions/2026/01/01/f.jsonl".to_string()),
                        blob_key: format!("blobs/{sha}.zst"),
                        sha256: sha.clone(),
                        raw_size: raw_jsonl.len() as u64,
                        compressed_size: zst.len() as u64,
                        mtime_ms: 1000,
                        compressed_origin: false,
                        chunks: Vec::new(),
                    }],
                }],
                session_records: vec![HubSessionRecords {
                    source: "codex".to_string(),
                    session_id: "s-fresh".to_string(),
                    cwd: Some("/work".to_string()),
                    fingerprint: "fp-f1".to_string(),
                    incremental: false,
                    records: vec![Record {
                        doc_id: 1,
                        ts: 1000,
                        project: "p".to_string(),
                        session_id: "s-fresh".to_string(),
                        turn_id: 1,
                        source: SourceKind::Codex,
                        role: "user".to_string(),
                        text: "fresh-backup-record".to_string(),
                        tool_name: None,
                        tool_input: None,
                        tool_output: None,
                        links: RecordLinks::default(),
                        source_path: "/tmp/f.jsonl".to_string(),
                    }],
                }],
                metadata: None,
                vector_shard: None,
            })
            .unwrap();

        let health = admin.health().unwrap();
        let rep_dir = tempfile::tempdir().unwrap();
        let rep_paths = Paths::new(Some(rep_dir.path().join("memex"))).unwrap();
        // Seed replica-state.json with SAME server_epoch but `last_seq = 999` (ahead of hub's head_seq=1)!
        fs::create_dir_all(rep_paths.root.join("sync")).unwrap();
        let target_key = format!("hub:{}", admin.base_url());
        let fake_state = serde_json::json!({
            "targets": {
                target_key: {
                    "last_seq": 999,
                    "analytics_seq": 999,
                    "server_epoch": health.server_epoch,
                    "pending_reset": false,
                    "has_applied_foreign_records": false
                }
            }
        });
        fs::write(
            rep_paths.root.join("sync").join("replica-state.json"),
            serde_json::to_vec(&fake_state).unwrap(),
        )
        .unwrap();

        let rep = pull_replica(&rep_paths, &admin, false, Some("Replica")).unwrap();
        assert_eq!(
            rep.records_applied, 1,
            "replica MUST reset and pull fresh record when head_seq < last_seq (P1-18)"
        );
        assert_eq!(rep.current_seq, 1);
        hub.stop();
    }

    // 4. Cloudflare Worker security probes (P0-2, P0-3, P0-4, P1-3, P1-4, P1-8, P1-18).
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let worker_ts = repo_root.join("deploy/cloudflare/src/index.ts");
    let cf_security_script = format!(
        r#"
import assert from "node:assert/strict";
import {{ DatabaseSync }} from "node:sqlite";
import workerMod, {{ MemexHubDO }} from {worker_url};

class SqlStorageAdapter {{
  constructor() {{ this.db = new DatabaseSync(":memory:"); }}
  exec(query, ...bindings) {{
    const trimmed = query.trim();
    const isSelect = /^(SELECT|PRAGMA|WITH)\b/i.test(trimmed);
    if (!isSelect && bindings.length === 0 && trimmed.includes(";")) {{
      this.db.exec(query);
      return {{ toArray: () => [], one: () => undefined, rowsWritten: 0 }};
    }}
    const stmt = this.db.prepare(query);
    if (isSelect) {{
      const rows = stmt.all(...bindings);
      return {{ toArray: () => rows, one: () => rows[0], rowsWritten: 0 }};
    }}
    const res = stmt.run(...bindings);
    return {{ toArray: () => [], one: () => undefined, rowsWritten: Number(res.changes ?? 0) }};
  }}
}}

class MemoryR2 {{
  constructor() {{ this.map = new Map(); }}
  async head(key) {{
    const v = this.map.get(key);
    return v ? {{ key, size: v.bytes.byteLength, httpEtag: v.etag, uploaded: v.uploaded }} : null;
  }}
  async get(key) {{
    const v = this.map.get(key);
    if (!v) return null;
    return {{
      key, size: v.bytes.byteLength, httpEtag: v.etag, uploaded: v.uploaded, body: v.bytes,
      async text() {{ return new TextDecoder().decode(v.bytes); }},
      async arrayBuffer() {{ return v.bytes.buffer.slice(v.bytes.byteOffset, v.bytes.byteOffset + v.bytes.byteLength); }},
    }};
  }}
  async put(key, value, options) {{
    const ifNoneMatch = options?.onlyIf instanceof Headers
      ? options.onlyIf.get("If-None-Match") === "*"
      : options?.onlyIf?.etagDoesNotMatch === "*";
    if (ifNoneMatch && this.map.has(key)) return null;
    const bytes = value instanceof Uint8Array ? value : typeof value === "string" ? new TextEncoder().encode(value) : new Uint8Array(value);
    const uploaded = new Date();
    this.map.set(key, {{ bytes, etag: '"e"', uploaded }});
    return {{ key, size: bytes.byteLength, httpEtag: '"e"', uploaded }};
  }}
  async delete(keys) {{
    for (const k of Array.isArray(keys) ? keys : [keys]) this.map.delete(k);
  }}
  async list({{ prefix = "" }} = {{}}) {{
    const objects = [];
    for (const [key, v] of this.map.entries()) {{
      if (key.startsWith(prefix)) objects.push({{ key, size: v.bytes.byteLength, httpEtag: v.etag, uploaded: v.uploaded }});
    }}
    return {{ objects, truncated: false }};
  }}
}}

const adminTok = "adm_mythos_sec";
const r2 = new MemoryR2();
const sqlAdapter = new SqlStorageAdapter();
let doInst = null;
let spId = 0;
const transactionSync = (fn) => {{
  const sp = `sp_${{++spId}}`;
  sqlAdapter.db.exec(`SAVEPOINT ${{sp}}`);
  try {{
    const out = fn();
    sqlAdapter.db.exec(`RELEASE SAVEPOINT ${{sp}}`);
    return out;
  }} catch (e) {{
    sqlAdapter.db.exec(`ROLLBACK TO SAVEPOINT ${{sp}}`);
    sqlAdapter.db.exec(`RELEASE SAVEPOINT ${{sp}}`);
    throw e;
  }}
}};
const env = {{
  BOOTSTRAP_ADMIN_TOKEN: adminTok,
  MEMEX_R2: r2,
  MEMEX_HUB: {{
    idFromName: (n) => n,
    get: () => {{
      if (!doInst) doInst = new MemexHubDO({{ storage: {{ sql: sqlAdapter, transactionSync }} }}, env);
      return doInst;
    }},
  }},
}};
const ctx = {{ waitUntil: () => {{}} }};
const callAs = (tok, method, path, body, extraHeaders = {{}}) => {{
  const isBin = body instanceof Uint8Array;
  return workerMod.fetch(
    new Request(`http://local${{path}}`, {{
      method,
      headers: {{
        Authorization: `Bearer ${{tok}}`,
        ...(body !== undefined && !isBin ? {{ "Content-Type": "application/json" }} : {{}}),
        ...extraHeaders,
      }},
      body: body !== undefined ? (isBin || typeof body === "string" ? body : JSON.stringify(body)) : undefined,
    }}),
    env,
    ctx,
  );
}};

// P1-8: Token role whitelist & normalization
assert.equal((await callAs(adminTok, "POST", "/v1/tokens", {{ name: "bad", role: "superuser" }})).status, 400);
assert.equal((await callAs(adminTok, "POST", "/v1/tokens", {{ name: "   ", role: "sandbox" }})).status, 400);
const roTokResp = await callAs(adminTok, "POST", "/v1/tokens", {{ name: "reader", role: "readonly" }});
assert.equal(roTokResp.status, 200);
assert.equal((await roTokResp.json()).record.role, "read");

const sbGrpResp = await (await callAs(adminTok, "POST", "/v1/tokens", {{ name: "sb-grp", role: "sandbox", group: "sandboxes" }})).json();
const sbGrpTok = sbGrpResp.secret;
const sbUnGrpResp = await (await callAs(adminTok, "POST", "/v1/tokens", {{ name: "sb-ungrp", role: "sandbox" }})).json();
const sbUnGrpTok = sbUnGrpResp.secret;

// P0-2: Block external /internal/* and non-index PUT /v1/r2/*
assert.equal((await callAs(adminTok, "POST", "/internal/auth", {{ requirePush: false }})).status, 403);
assert.equal((await callAs(adminTok, "POST", "/internal/blobs/allocate", {{ sha: "a".repeat(64) }})).status, 403);
assert.equal((await callAs(sbGrpTok, "PUT", `/v1/r2/blobs/${{"a".repeat(64)}}.g1.zst`, new Uint8Array([9]))).status, 403);
assert.equal((await callAs(sbGrpTok, "PUT", "/v1/r2/records/evil.json", new Uint8Array([9]))).status, 403);

// P0-3: Compaction MUST be admin-only (403 for sandbox)
assert.equal(
  (await callAs(sbGrpTok, "POST", "/v1/cloud/compact/commit", {{ peer_ids: [], merged_segment: null }})).status,
  403,
  "sandbox token MUST NOT call /v1/cloud/compact/commit (P0-3)",
);

// P0-4, P1-3, P1-4, P1-18: Machine hijack, local machine_id, metadata owner, prune record_log, head_seq
const sha = "f".repeat(64);
assert.equal((await callAs(adminTok, "PUT", `/v1/blobs/${{sha}}`, new Uint8Array([1, 2, 3]))).status, 204);
assert.equal(
  (await callAs(sbGrpTok, "PUT", `/v1/blobs/${{sha}}`, new Uint8Array([9, 9, 9]))).status,
  409,
  "sandbox MUST NOT overwrite installed blob (P0-2)",
);
assert.equal(
  (await callAs(adminTok, "POST", "/v1/cloud/push", {{
    op_id: "op-local", machine_id: "local", label: "L", expected_revision: 0, sessions: [], session_records: []
  }})).status,
  400,
  "reserved machine_id 'local' MUST be rejected (P1-3)",
);
const pAdmin = await callAs(adminTok, "POST", "/v1/cloud/push", {{
  op_id: "op-v1",
  machine_id: "m_victim",
  label: "Victim",
  expected_revision: 0,
  sessions: [{{ source: "codex", session_id: "s1", files: [{{ origin_path: "/v", sha256: sha, raw_size: 3 }}] }}],
  session_records: [{{ source: "codex", session_id: "s1", fingerprint: "fp1", records: [{{ text: "secret-data" }}] }}],
  metadata: {{
    session_meta: {{
      projects: [{{ machine_id: "local", source: "codex", session_id: "s1", project: "hijack", updated_at: 99999999999999, deleted: false }}],
      tags: []
    }}
  }}
}});
assert.equal(pAdmin.status, 200);
const pAdminBody = await pAdmin.json();
// Verify P1-3 owner binding & timestamp clamp
const metaNow = await (await callAs(adminTok, "GET", "/v1/metadata")).json();
assert.equal(metaNow.session_meta.projects[0].machine_id, "m_victim");
assert.ok(metaNow.session_meta.projects[0].updated_at < Date.now() + 120_000);

// Verify P0-4 machine hijack protection
assert.equal((await callAs(sbGrpTok, "GET", "/v1/push/state?machine_id=m_victim")).status, 403);
assert.equal(
  (await callAs(sbGrpTok, "POST", "/v1/cloud/push", {{
    op_id: "op-hj", machine_id: "m_victim", label: "Victim", group: "sandboxes",
    expected_incarnation: pAdminBody.incarnation, expected_revision: pAdminBody.revision,
    sessions: [], session_records: []
  }})).status,
  403,
  "group-scoped sandbox MUST NOT hijack ungrouped machine (P0-4)",
);
assert.equal(
  (await callAs(sbUnGrpTok, "POST", "/v1/cloud/push", {{
    op_id: "op-rg", machine_id: "m_victim", label: "Victim", group: "sandboxes",
    expected_incarnation: pAdminBody.incarnation, expected_revision: pAdminBody.revision,
    sessions: [], session_records: []
  }})).status,
  403,
  "non-admin sandbox MUST NOT re-group existing machine (P0-4)",
);

// Verify P1-18 head_seq and P1-4 prune deletes historical record_log
const recsBefore = await (await callAs(adminTok, "GET", "/v1/records?since=0")).json();
assert.equal(recsBefore.entries.length, 1);
assert.ok(typeof recsBefore.head_seq === "number" && recsBefore.head_seq >= 1);

assert.equal((await callAs(adminTok, "POST", "/v1/prune", {{ op_id: "pr-v", machine: "m_victim" }})).status, 200);
const recsAfter = await (await callAs(adminTok, "GET", "/v1/records?since=0")).json();
assert.equal(recsAfter.entries.length, 1, "prune must delete old record_log rows leaving only deletion tombstone");
assert.equal(recsAfter.entries[0].deleted, true);
assert.deepEqual(recsAfter.entries[0].records, []);

console.log("MYTHOS_CF_SECURITY_OK");
"#,
        worker_url = serde_json::to_string(&format!("file://{}", worker_ts.display())).unwrap()
    );
    let node_out = Command::new("node")
        .args(["--input-type=module", "-e", &cf_security_script])
        .output()
        .expect("run node Mythos Cloudflare security probes");
    assert!(
        node_out.status.success(),
        "Mythos Cloudflare security probes failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&node_out.stdout),
        String::from_utf8_lossy(&node_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&node_out.stdout).contains("MYTHOS_CF_SECURITY_OK"),
        "expected MYTHOS_CF_SECURITY_OK marker"
    );
}
