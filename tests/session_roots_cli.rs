// The default stores in this test rely on HOME controlling the OS home directory.
#![cfg(unix)]

use memex::sources::{bob, goose, kilocode, zcode};
use rusqlite::Connection;
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn run(home: &Path, args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_memex"))
        .env_clear()
        .env("HOME", home)
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .args(["--no-update-check", "--non-interactive"])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn assert_audit_counts(home: &Path, sources: &[&str], expected: impl Fn(&str) -> u64) {
    let output = run(home, &["source-audit"]);
    let reports: Vec<Value> = serde_json::from_str(&output).unwrap();
    for source in sources {
        let report = reports.iter().find(|row| row["source"] == *source).unwrap();
        assert_eq!(report["files"], expected(source), "{source} audit");
        assert_eq!(report["unreadable_files"], 0, "{source} audit");
        if *source == "opencode" {
            // Count each legacy JSON document once, regardless of formatting,
            // and never interpret SQLite pages as messages.
            assert_eq!(report["valid_json_lines"], 1);
            assert_eq!(report["malformed_json_lines"], 0);
            assert_eq!(report["semantic_types"]["user"], 1);
        }
    }
}

// Small stores using the same schemas as each source's parser tests. Each has
// one searchable probe, with a distinct session ID for the live and archived copy.
fn seed_database(source: &str, path: &Path, id: &str) -> PathBuf {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let sql = match source {
        "opencode" => r#"
            CREATE TABLE session_v2 (id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT,
                time_created INTEGER, time_updated INTEGER);
            CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT,
                seq INTEGER, time_created INTEGER, time_updated INTEGER, data TEXT);
            INSERT INTO session_v2 VALUES ('ses_probe', NULL, '/repo', 10, 100);
            INSERT INTO session_message VALUES ('m', 'ses_probe', 'user', 1, 100, 100,
                '{"text":"rootprobe"}');
        "#.to_owned(),
        "bob" => r#"
            CREATE TABLE tasks (id TEXT PRIMARY KEY, project_id TEXT, parent_id TEXT,
                title TEXT, created_at INTEGER, updated_at INTEGER, task_type TEXT);
            CREATE TABLE messages (id TEXT PRIMARY KEY, task_id TEXT, role TEXT, data TEXT,
                created_at INTEGER);
            INSERT INTO tasks VALUES ('ses_probe', 'file:/repo', NULL, 'Task', 100, 100, 'normal');
            INSERT INTO messages VALUES ('m', 'ses_probe', 'user',
                '{"role":"user","content":"rootprobe","_meta":{"timestamp":100}}', 100);
        "#.to_owned(),
        "zcode" => r#"
            CREATE TABLE session (id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT, time_created INTEGER);
            CREATE TABLE message (id TEXT, session_id TEXT, sequence INTEGER, time_created INTEGER, data TEXT);
            CREATE TABLE part (id TEXT, message_id TEXT, session_id TEXT, sequence INTEGER, time_created INTEGER, data TEXT);
            INSERT INTO session VALUES ('ses_probe', NULL, '/repo', 100);
            INSERT INTO message VALUES ('m', 'ses_probe', 0, 100, '{"role":"user"}');
            INSERT INTO part VALUES ('p', 'm', 'ses_probe', 0, 100, '{"type":"text","text":"rootprobe"}');
        "#.to_owned(),
        "kilocode" => r#"
            CREATE TABLE session (id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT,
                title TEXT, time_created INTEGER, time_updated INTEGER);
            CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER,
                time_updated INTEGER, data TEXT);
            CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT, session_id TEXT,
                time_created INTEGER, time_updated INTEGER, data TEXT);
            INSERT INTO session VALUES ('ses_probe', NULL, '/repo', 'Main', 100, 100);
            INSERT INTO message VALUES ('m', 'ses_probe', 100, 100, '{"role":"user"}');
            INSERT INTO part VALUES ('p', 'm', 'ses_probe', 100, 100, '{"type":"text","text":"rootprobe"}');
        "#.to_owned(),
        "hermes" => include_str!("../fixtures/trajectory_parity/hermes.sql")
            .replace("hermes-session", "ses_probe")
            .replace("Check the current directory.", "rootprobe"),
        "goose" => include_str!("../fixtures/trajectory_parity/goose.sql")
            .replace("sess_main", "ses_probe")
            .replace("List the files", "rootprobe"),
        _ => unreachable!(),
    };
    Connection::open(path)
        .unwrap()
        .execute_batch(&sql.replace("ses_probe", id))
        .unwrap();
    match source {
        "bob" => bob::virtual_path(path, id),
        "zcode" => zcode::virtual_path(path, id),
        "kilocode" => kilocode::virtual_path(path, id),
        "goose" => goose::virtual_path(path, id),
        _ => path.to_owned(),
    }
}

#[test]
fn configured_database_roots_supplement_defaults_and_survive_rebuild() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    fs::create_dir(home.join(".memex")).unwrap();
    let mut config = String::from("auto_index_on_search = false\n");
    let mut expected = Vec::new();
    let mut flags = vec!["--no-embeddings"];
    for (source, default, database) in [
        ("opencode", ".local/share/opencode", "opencode.db"),
        ("hermes", ".hermes", "state.db"),
        ("bob", ".bob/db", "bob.db"),
        ("zcode", ".zcode", "cli/db/db.sqlite"),
        ("kilocode", ".local/share/kilo", "kilo.db"),
        ("goose", ".local/share/goose/sessions", "sessions.db"),
    ] {
        flags.extend(["--only-source", source]);
        config.push_str(&format!(
            "{source}_paths = ['~/archives/*/{source}', '~/archives/work/{source}']\n"
        ));
        for (name, root) in [
            ("local", home.join(default)),
            ("archive", home.join("archives/work").join(source)),
        ] {
            let id = format!("ses_{source}_{name}");
            let path = seed_database(source, &root.join(database), &id);
            expected.push((source.to_owned(), id, path));
        }
    }
    fs::write(home.join(".memex/config.toml"), config).unwrap();

    // A projected database owns its own root only. An old JSON store found
    // via the same glob must still be hydrated from its own message and part trees.
    let storage = home.join("archives/legacy/opencode/storage");
    let session = storage.join("message/ses_legacy");
    let parts = storage.join("part/msg_legacy");
    fs::create_dir_all(&session).unwrap();
    fs::create_dir_all(&parts).unwrap();
    fs::write(
        session.join("msg_legacy.json"),
        r#"{
            "id": "msg_legacy",
            "role": "user",
            "time": {"created": 1}
        }"#,
    )
    .unwrap();
    fs::write(
        parts.join("part.json"),
        r#"{"type":"text","text":"rootprobe"}"#,
    )
    .unwrap();
    expected.push(("opencode".to_owned(), "ses_legacy".to_owned(), session));
    expected.sort();
    assert_audit_counts(
        home,
        &["opencode", "hermes", "bob", "zcode", "kilocode", "goose"],
        |source| if source == "opencode" { 3 } else { 2 },
    );

    for command in [&["index"][..], &["index", "rebuild"][..]] {
        run(home, &[command, &flags].concat());
        let output = run(
            home,
            &[
                "search",
                "rootprobe",
                "--machine",
                "local",
                "--format",
                "jsonl",
                "--limit",
                "50",
            ],
        );
        let mut actual = output
            .lines()
            .map(|line| {
                let hit: Value = serde_json::from_str(line).unwrap();
                (
                    hit["source"].as_str().unwrap().to_owned(),
                    hit["session_id"].as_str().unwrap().to_owned(),
                    PathBuf::from(hit["source_path"].as_str().unwrap()),
                )
            })
            .collect::<Vec<_>>();
        actual.sort();
        assert_eq!(actual, expected, "{command:?}");
    }
}

fn write(path: &Path, contents: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, format!("{}\n", contents.trim_end())).unwrap();
}

#[test]
fn kiro_flat_sessions_refresh_metadata_and_both_usage_units() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    write(
        &home.join(".memex/config.toml"),
        "token_usage = true\nauto_index_on_search = false\nkiro_paths = ['~/archives/*/kiro']",
    );
    let path = home.join("archives/work/kiro/cli/flat.jsonl");
    write(
        &path,
        r#"{"version":"v1","kind":"Prompt","data":{"message_id":"p","meta":{"timestamp":1780665936},"content":[{"kind":"text","data":"kiroflatprobe"}]}}"#,
    );
    let audit: Value =
        serde_json::from_str(&run(home, &["source-audit", "--source", "kiro"])).unwrap();
    assert_eq!(audit[0]["semantic_types"]["Prompt"], 1);
    for (session, tokens, credits) in [("original", 7, 0.25), ("revised", 12, 0.75)] {
        let sidecar = serde_json::json!({
            "session_id":session, "cwd":"/workspace/project",
            "session_state":{"conversation_metadata":{"user_turn_metadatas":[{
                "message_ids":["p"], "end_timestamp":"2026-06-05T11:00:00Z",
                "input_token_count":tokens, "metering_usage":[{"unit":"credits","value":credits}]
            }]}}
        });
        write(&path.with_extension("json"), &sidecar.to_string());
        run(home, &["index", "--only-source", "kiro", "--no-embeddings"]);
        let hit: Value = serde_json::from_str(&run(
            home,
            &[
                "search",
                "kiroflatprobe",
                "--machine",
                "local",
                "--format",
                "jsonl",
            ],
        ))
        .unwrap();
        assert_eq!(hit["session_id"], session);
        let report: Value = serde_json::from_str(&run(
            home,
            &["usage", "--source", "kiro", "--events", "--format", "json"],
        ))
        .unwrap();
        assert_eq!(report["total_tokens"], tokens, "{report}");
        assert_eq!(report["credits"], credits);
        assert_eq!(report["by_source"][0]["credits"], credits);
    }
}

#[test]
fn configured_transcript_archives_survive_rebuild_without_provider_environment() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let archive = home.join("archives/work");
    write(
        &home.join(".memex/config.toml"),
        r#"
        auto_index_on_search = false
        cursor_paths = ["~/archives/*/cursor", "~/linked-projects"]
        omp_paths = ["~/archives/*/omp"]
        openclaw_paths = ["~/archives/*/openclaw"]
        copilot_paths = ["~/archives/*/copilot"]
        grok_paths = ["~/archives/*/grok"]
        jcode_paths = ["~/archives/*/jcode"]
        muse_paths = ["~/archives/*/muse"]
        kiro_paths = ["~/archives/*/kiro"]
        kimi_paths = ["~/archives/*/kimi"]
        claude_paths = ["~/archives/*/claude"]
        [[antigravity_paths]]
        path = "~/archives/*/antigravity"
        resume = false
        "#,
    );

    // One searchable user prompt per transcript, across the different native layouts.
    let cursor =
        r#"{"role":"user","message":{"content":[{"type":"text","text":"Inspect the project"}]}}"#;
    let claude = r#"{"type":"user","uuid":"u1","sessionId":"claude-session","cwd":"/workspace/project","timestamp":"2026-07-01T00:00:00Z","message":{"role":"user","content":"Inspect the project"}}"#;
    let antigravity = r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-09-15T23:44:54Z","content":"Inspect the project"}"#;
    let fixtures = [
        ("cursor", "project/agent-transcripts/archive.jsonl", cursor),
        (
            "omp",
            "--workspace-project--/omp-session.jsonl",
            include_str!("../fixtures/trajectory_parity/omp.jsonl"),
        ),
        (
            "openclaw",
            "agents/main/sessions/openclaw-session.jsonl",
            r#"{"type":"session","id":"openclaw-session","timestamp":"2026-07-01T00:00:00Z","cwd":"/workspace/project"}
{"type":"message","id":"u1","timestamp":1782864001000,"message":{"role":"user","content":[{"type":"text","text":"Inspect the project"}]}}"#,
        ),
        (
            "copilot",
            "session-state/copilot-session/events.jsonl",
            r#"{"type":"session.start","timestamp":"2026-06-01T12:00:00Z","data":{"sessionId":"copilot-session","context":{"cwd":"/workspace/project"}}}
{"type":"user.message","timestamp":"2026-06-01T12:00:01Z","data":{"content":"Inspect the project"}}"#,
        ),
        (
            "grok",
            "sessions/%2Fworkspace%2Fproject/grok-session/updates.jsonl",
            include_str!("../fixtures/trajectory_parity/grok.jsonl"),
        ),
        (
            "jcode",
            "session_jcode.json",
            r#"{"id":"session_jcode","working_dir":"/workspace/project","messages":[{"id":"u1","role":"user","timestamp":1788338812928,"content":[{"type":"text","text":"Inspect the project"}]}]}"#,
        ),
        (
            "muse",
            "muse-session/session.jsonl",
            r#"{"stream":{"kind":"session","id":"muse-session"},"recorded_at":1788308372342264,"payload":{"kind":"metadata","record":{"workspace_root":"/workspace/project"}}}
{"stream":{"kind":"session","id":"muse-session"},"recorded_at":1788308372900000,"payload":{"kind":"run","event":{"kind":"started","prompt":"Inspect the project"}}}"#,
        ),
        (
            "kiro",
            "workspace/kiro-session/messages.jsonl",
            r#"{"id":"u1","timestamp":"2026-09-04T11:11:05.286Z","payload":{"type":"user","content":"Inspect the project"}}"#,
        ),
        (
            "kimi",
            "wd_kimi-project_0123456789ab/session_11111111-2222-3333-4444-555555555555/agents/main/wire.jsonl",
            include_str!("../fixtures/trajectory_parity/kimi.jsonl"),
        ),
        (
            "claude",
            "projects/-workspace-project/claude-session.jsonl",
            claude,
        ),
        (
            "antigravity",
            "brain/agy-session/.system_generated/logs/transcript.jsonl",
            antigravity,
        ),
    ];
    let mut expected = Vec::new();
    let mut flags = vec!["--no-embeddings"];
    for (source, relative, contents) in fixtures {
        let path = archive.join(source).join(relative);
        write(&path, contents);
        expected.push((source.to_owned(), path));
        flags.extend(["--only-source", source]);
    }

    // The new keys supplement defaults and resolve aliases once. Claude and
    // Antigravity retain their existing replacement semantics.
    std::os::unix::fs::symlink(archive.join("cursor"), home.join("linked-projects")).unwrap();
    let local = home.join(".cursor/projects/project/agent-transcripts/local.jsonl");
    write(&local, cursor);
    expected.push(("cursor".to_owned(), local));
    write(
        &home.join(".claude/projects/-workspace-project/other.jsonl"),
        &claude.replace("claude-session", "other"),
    );
    write(
        &home.join(".gemini/antigravity-cli/brain/other/.system_generated/logs/transcript.jsonl"),
        antigravity,
    );
    expected.sort();
    assert_audit_counts(home, &fixtures.map(|(source, _, _)| source), |source| {
        if source == "cursor" { 2 } else { 1 }
    });

    for command in [&["index"][..], &["index", "rebuild"][..]] {
        let indexed = run(home, &[command, &flags].concat());
        let hits = run(
            home,
            &[
                "search",
                "inspect",
                "--role",
                "user",
                "--machine",
                "local",
                "--limit",
                "50",
                "--format",
                "jsonl",
            ],
        );
        let mut actual: Vec<_> = hits
            .lines()
            .map(|line| {
                let hit: serde_json::Value = serde_json::from_str(line).unwrap();
                (
                    hit["source"].as_str().unwrap().to_owned(),
                    PathBuf::from(hit["source_path"].as_str().unwrap()),
                )
            })
            .collect();
        actual.sort();
        assert_eq!(actual, expected, "{command:?} returned {indexed}");
    }
}

#[test]
fn combined_pi_and_omp_index_and_audit_share_one_archive_owner() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    fs::create_dir(home.join(".memex")).unwrap();
    fs::create_dir(home.join("shared")).unwrap();
    std::os::unix::fs::symlink(home.join("shared"), home.join("alias")).unwrap();
    fs::write(
        home.join(".memex/config.toml"),
        "auto_index_on_search = false\npi_paths = ['~/shared']\nomp_paths = ['~/alias']\n",
    )
    .unwrap();
    fs::write(
        home.join("shared/session.jsonl"),
        include_str!("../fixtures/trajectory_parity/omp.jsonl"),
    )
    .unwrap();
    assert_audit_counts(home, &["pi", "omp"], |source| u64::from(source == "omp"));
    run(
        home,
        &[
            "index",
            "--only-source",
            "pi",
            "--only-source",
            "omp",
            "--no-embeddings",
        ],
    );
    let output = run(
        home,
        &[
            "search",
            "Inspect the project",
            "--role",
            "user",
            "--machine",
            "local",
            "--format",
            "jsonl",
        ],
    );
    let hit: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(hit["source"], "omp");
}

#[test]
fn codex_and_pi_archives_survive_rebuild_without_environment_overrides() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let root = home.join(".memex");
    fs::create_dir(&root).unwrap();
    fs::write(
        root.join("config.toml"),
        r#"
        auto_index_on_search = false
        codex_paths = ["~/archives/*/codex", "~/archives/work/codex"]
        pi_paths = ["~/archives/*/pi", "~/archives/work/pi"]
    "#,
    )
    .unwrap();
    let write = |dir: &str, file: &str, contents: String| {
        fs::create_dir_all(home.join(dir)).unwrap();
        fs::write(home.join(dir).join(file), contents).unwrap();
    };
    for (dir, id) in [
        (".codex/sessions", "11111111-1111-4111-8111-111111111111"),
        (
            "archives/work/codex/archived_sessions",
            "22222222-2222-4222-8222-222222222222",
        ),
    ] {
        write(
            dir,
            &format!("rollout-{id}.jsonl"),
            format!(
                "{}\n{}\n",
                serde_json::json!({"type":"session_meta","payload":{"id":id,"cwd":"/tmp"}}),
                serde_json::json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"rootprobe"}]}}),
            ),
        );
    }
    write(
        "archives/work/codex",
        "history.jsonl",
        r#"{"session_id":"history-only","text":"rootprobe","ts":1}"#.to_string(),
    );
    for (dir, id) in [
        (".pi/agent/sessions/project", "local"),
        ("archives/work/pi/project", "archived"),
        ("archives/work/unrelated", "ignored"),
    ] {
        write(
            dir,
            "session.jsonl",
            format!(
                "{}\n{}\n",
                serde_json::json!({"type":"session","id":id,"cwd":"/tmp"}),
                serde_json::json!({"type":"message","id":"u1","timestamp":"2026-10-13T00:00:06Z","message":{"role":"user","content":[{"type":"text","text":"rootprobe"}]}}),
            ),
        );
    }
    assert_audit_counts(home, &["codex", "pi"], |_| 2);
    for command in [&["index"][..], &["index", "rebuild"][..]] {
        run(
            home,
            &[
                command,
                &[
                    "--only-source",
                    "codex",
                    "--only-source",
                    "pi",
                    "--no-embeddings",
                ],
            ]
            .concat(),
        );
        let output = run(
            home,
            &[
                "search",
                "rootprobe",
                "--machine",
                "local",
                "--format",
                "jsonl",
            ],
        );
        let mut paths = output
            .lines()
            .map(|line| {
                let hit: Value = serde_json::from_str(line).unwrap();
                let path = Path::new(hit["source_path"].as_str().unwrap());
                path.strip_prefix(home)
                    .unwrap()
                    .parent()
                    .unwrap()
                    .to_path_buf()
            })
            .collect::<Vec<_>>();
        paths.sort();
        assert_eq!(
            paths,
            [
                ".codex/sessions",
                ".pi/agent/sessions/project",
                "archives/work/codex",
                "archives/work/codex/archived_sessions",
                "archives/work/pi/project",
            ]
            .map(std::path::PathBuf::from)
        );
    }
}
