use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn memex_cmd(home: &Path, claude_dir: &Path, codex_dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_memex"));
    cmd.env("HOME", home)
        .env("CLAUDE_CONFIG_DIR", claude_dir)
        .env("CODEX_HOME", codex_dir)
        .env("MEMEX_DISABLE_UPDATE_CHECK", "1")
        .env_remove("MEMEX_SYNC_URL")
        .env_remove("MEMEX_SYNC_REPO")
        .env_remove("MEMEX_SYNC_GROUP")
        .env_remove("MEMEX_SYNC_LABEL")
        .env_remove("MEMEX_SYNC_EPHEMERAL")
        .env_remove("MEMEX_SYNC_MACHINE_ID");
    cmd
}

fn run_ok(cmd: &mut Command) -> String {
    let out: Output = cmd.output().expect("spawn memex");
    assert!(
        out.status.success(),
        "command failed ({:?}):\nstdout:\n{}\nstderr:\n{}",
        cmd,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("utf-8 stdout")
}

fn write_claude_session(
    claude_dir: &Path,
    project_dir: &str,
    session_id: &str,
    cwd: &str,
    user_text: &str,
    assistant_text: &str,
) -> PathBuf {
    let dir = claude_dir.join("projects").join(project_dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{session_id}.jsonl"));
    let user_line = serde_json::json!({
        "type": "user",
        "uuid": format!("u-{session_id}"),
        "sessionId": session_id,
        "timestamp": "2026-12-19T10:00:00Z",
        "cwd": cwd,
        "message": { "role": "user", "content": user_text }
    });
    let assistant_line = serde_json::json!({
        "type": "assistant",
        "uuid": format!("a-{session_id}"),
        "parentUuid": format!("u-{session_id}"),
        "sessionId": session_id,
        "timestamp": "2026-12-19T10:00:05Z",
        "cwd": cwd,
        "message": {
            "role": "assistant",
            "content": [{ "type": "text", "text": assistant_text }]
        }
    });
    let body = format!("{user_line}\n{assistant_line}\n");
    fs::write(&path, body).unwrap();
    path
}

#[test]
fn end_to_end_multi_sandbox_push_search_restore_pull_and_prune() {
    let bucket_dir = tempfile::tempdir().unwrap();
    let remote_url = format!("file://{}", bucket_dir.path().display());

    // --- 1. Long-lived workstation ("macbook") pushes a Claude session ---
    let mac_home = tempfile::tempdir().unwrap();
    let mac_root = mac_home.path().join("memex");
    let mac_claude = mac_home.path().join("claude");
    let mac_codex = mac_home.path().join("codex");
    let mac_session_id = "11111111-2222-3333-4444-555555555555";
    let mac_transcript = write_claude_session(
        &mac_claude,
        "-Users-dev-payments",
        mac_session_id,
        "/Users/dev/payments",
        "Investigate zebra_idempotency_token bug in checkout",
        "Found the zebra_idempotency_token race condition in ledger retry.",
    );
    let mac_original_bytes = fs::read(&mac_transcript).unwrap();

    let push1: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex).args([
            "sync",
            "push",
            "--url",
            &remote_url,
            "--label",
            "macbook",
            "--group",
            "workstations",
            "--root",
            mac_root.to_str().unwrap(),
            "--json",
        ]),
    ))
    .unwrap();
    assert_eq!(push1["sessions_total"].as_u64(), Some(1));
    assert_eq!(push1["files_uploaded"].as_u64(), Some(1));
    assert_eq!(push1["index_published"].as_bool(), Some(true));
    assert!(push1["index_files_uploaded"].as_u64().unwrap() > 0);

    // Second push with no changes should upload 0 raw files and 0 index files.
    let push2: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex).args([
            "sync",
            "push",
            "--url",
            &remote_url,
            "--label",
            "macbook",
            "--group",
            "workstations",
            "--root",
            mac_root.to_str().unwrap(),
            "--json",
        ]),
    ))
    .unwrap();
    assert_eq!(push2["files_uploaded"].as_u64(), Some(0));
    assert_eq!(push2["files_reused"].as_u64(), Some(1));
    assert_eq!(push2["index_files_uploaded"].as_u64(), Some(0));
    assert!(push2["index_files_reused"].as_u64().unwrap() > 0);

    // --- 2. Two ephemeral sandboxes push purely via environment variables ---
    for (label, sid, keyword) in [
        (
            "runner-1",
            "aaaaaaaa-1111-2222-3333-444444444444",
            "quokka_migration_runner_one",
        ),
        (
            "runner-2",
            "bbbbbbbb-1111-2222-3333-444444444444",
            "narwhal_cache_eviction_two",
        ),
    ] {
        let sb_home = tempfile::tempdir().unwrap();
        let sb_root = sb_home.path().join("memex");
        let sb_claude = sb_home.path().join("claude");
        let sb_codex = sb_home.path().join("codex");
        write_claude_session(
            &sb_claude,
            "-workspace-app",
            sid,
            "/workspace/app",
            &format!("Debug {keyword} failure in CI"),
            &format!("Resolved {keyword} by bounding worker pool."),
        );
        let report: Value = serde_json::from_str(&run_ok(
            memex_cmd(sb_home.path(), &sb_claude, &sb_codex)
                .env("MEMEX_SYNC_URL", &remote_url)
                .env("MEMEX_SYNC_GROUP", "sandboxes")
                .env("MEMEX_SYNC_LABEL", label)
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
        assert_eq!(report["ephemeral"].as_bool(), Some(true));
        assert_eq!(report["group"].as_str(), Some("sandboxes"));
        assert_eq!(report["sessions_total"].as_u64(), Some(1));
    }

    // --- 3. Fresh third sandbox boots with empty disk and searches Mac + other sandboxes ---
    let reader_home = tempfile::tempdir().unwrap();
    let reader_root = reader_home.path().join("memex");
    let reader_claude = reader_home.path().join("claude");
    let reader_codex = reader_home.path().join("codex");

    // Machines view folds ephemeral sandboxes into one group row by default.
    let machines: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "machines",
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(machines["machines"].as_array().unwrap().len(), 1);
    assert_eq!(machines["ephemeral_groups"].as_array().unwrap().len(), 1);
    assert_eq!(machines["ephemeral_groups"][0]["group"], "sandboxes");
    assert_eq!(machines["ephemeral_groups"][0]["machines"], 2);

    // Search in range mode finds workstation history immediately without downloading whole index.
    let range_search: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "search",
                "zebra_idempotency_token",
                "--mode",
                "range",
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    let range_hits = range_search["hits"].as_array().unwrap();
    assert!(
        !range_hits.is_empty(),
        "range_search had no hits: {range_search}"
    );
    assert_eq!(range_hits[0]["machine_label"], "macbook");
    assert_eq!(range_hits[0]["record"]["session_id"], mac_session_id);

    // Search in download mode finds sandbox history and supports --group filtering.
    let sb_search: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "search",
                "quokka_migration_runner_one",
                "--group",
                "sandboxes",
                "--mode",
                "download",
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    let sb_hits = sb_search["hits"].as_array().unwrap();
    assert!(!sb_hits.is_empty());
    assert_eq!(sb_hits[0]["machine_label"], "runner-1");
    assert_eq!(sb_hits[0]["group"], "sandboxes");

    // Sessions list reads manifests across all 3 machines.
    let sessions: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "sessions",
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(sessions.as_array().unwrap().len(), 3);

    // --- 4. Delete original transcript and verify byte-identical restore ---
    fs::remove_file(&mac_transcript).unwrap();
    let restore_dir = tempfile::tempdir().unwrap();
    let restore_report: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "restore",
                mac_session_id,
                "--to",
                restore_dir.path().to_str().unwrap(),
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(restore_report["files_restored"].as_u64(), Some(1));
    let restored_path = PathBuf::from(restore_report["paths"][0].as_str().unwrap());
    assert_eq!(fs::read(&restored_path).unwrap(), mac_original_bytes);

    // --- 5. Pull session into fresh sandbox's Claude harness store, test up-to-date & fork ---
    let pull1: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "pull",
                mac_session_id,
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(pull1["action"], "created");
    let pulled_path = PathBuf::from(pull1["files"][0].as_str().unwrap());
    assert_eq!(fs::read(&pulled_path).unwrap(), mac_original_bytes);

    // Re-pulling identical content is a no-op (up_to_date).
    let pull2: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "pull",
                mac_session_id,
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(pull2["action"], "up_to_date");

    // Divergent local edit refuses overwrite by default, succeeds with --fork.
    fs::write(&pulled_path, b"divergent local edit\n").unwrap();
    let refused = memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
        .env("MEMEX_SYNC_URL", &remote_url)
        .args([
            "sync",
            "pull",
            mac_session_id,
            "--root",
            reader_root.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!refused.status.success());

    let pull_fork: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "pull",
                mac_session_id,
                "--fork",
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(pull_fork["action"], "forked");
    let forked_id = pull_fork["forked_session_id"].as_str().unwrap();
    assert_ne!(forked_id, mac_session_id);
    let forked_path = PathBuf::from(pull_fork["files"][0].as_str().unwrap());
    assert_ne!(forked_path, pulled_path);
    assert!(forked_path.to_string_lossy().contains(forked_id));
    let forked_text = fs::read_to_string(&forked_path).unwrap();
    assert!(forked_text.contains(forked_id));
    assert!(!forked_text.contains(&format!("\"sessionId\":\"{mac_session_id}\"")));
    assert_eq!(fs::read(&pulled_path).unwrap(), b"divergent local edit\n");

    // --- 6. Prune ephemeral sandboxes while preserving workstation ---
    let prune_report: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "prune",
                "--group",
                "sandboxes",
                "--ephemeral-only",
                "--yes",
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(
        prune_report["machines_deleted"].as_array().unwrap().len(),
        2
    );

    let after_prune: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "machines",
                "--refresh",
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(after_prune["machines"].as_array().unwrap().len(), 1);
    assert!(
        after_prune["ephemeral_groups"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn range_read_fetches_pages_beyond_hotcache_and_caches_warm_queries() {
    let bucket_dir = tempfile::tempdir().unwrap();
    let remote_url = format!("file://{}", bucket_dir.path().display());

    let writer_home = tempfile::tempdir().unwrap();
    let writer_root = writer_home.path().join("memex");
    let writer_claude = writer_home.path().join("claude");
    let writer_codex = writer_home.path().join("codex");

    // Generate enough diverse text so Tantivy .store/.term files exceed HOTCACHE_WHOLE_FILE_MAX (256 KiB).
    let dir = writer_claude.join("projects").join("-Users-dev-big");
    fs::create_dir_all(&dir).unwrap();
    let sid = "cccccccc-1111-2222-3333-444444444444";
    let path = dir.join(format!("{sid}.jsonl"));
    let mut body = String::new();
    for i in 0..240 {
        let padding: String = (0..120).map(|j| format!("tok_{i}_{j} ")).collect();
        let line = serde_json::json!({
            "type": "user",
            "uuid": format!("u-{i}"),
            "sessionId": sid,
            "timestamp": format!("2026-12-19T10:{:02}:{:02}Z", (i / 60) % 60, i % 60),
            "cwd": "/Users/dev/big",
            "message": {
                "role": "user",
                "content": format!(
                    "Record {i}: {padding} {}",
                    if i == 199 { "unique_flamingo_needle_42" } else { "filler" }
                )
            }
        });
        body.push_str(&line.to_string());
        body.push('\n');
    }
    fs::write(&path, body).unwrap();

    run_ok(
        memex_cmd(writer_home.path(), &writer_claude, &writer_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .env("MEMEX_SYNC_LABEL", "big-mac")
            .args(["sync", "push", "--root", writer_root.to_str().unwrap()]),
    );

    let reader_home = tempfile::tempdir().unwrap();
    let reader_root = reader_home.path().join("memex");
    let reader_claude = reader_home.path().join("claude");
    let reader_codex = reader_home.path().join("codex");

    let cold: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "search",
                "unique_flamingo_needle_42",
                "--mode",
                "range",
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(cold["hits"].as_array().unwrap().len(), 1);
    assert_eq!(cold["machines"][0]["mode"], "range");
    assert!(cold["machines"][0]["stats"]["requests"].as_u64().unwrap() > 0);

    // Repeat query in a brand-new process hits disk hotcache + page cache (0 GETs).
    let warm: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &remote_url)
            .args([
                "sync",
                "search",
                "unique_flamingo_needle_42",
                "--mode",
                "range",
                "--root",
                reader_root.to_str().unwrap(),
                "--json",
            ]),
    ))
    .unwrap();
    assert_eq!(warm["hits"].as_array().unwrap().len(), 1);
    assert_eq!(warm["machines"][0]["stats"]["requests"].as_u64(), Some(0));
    assert!(warm["machines"][0]["stats"]["cache_hits"].as_u64().unwrap() > 0);
}

#[test]
fn excludes_are_honored_and_status_and_orphan_sweep_work() {
    let bucket_dir = tempfile::tempdir().unwrap();
    let remote_url = format!("file://{}", bucket_dir.path().display());

    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("memex");
    let claude = home.path().join("claude");
    let codex = home.path().join("codex");
    fs::create_dir_all(&root).unwrap();
    fs::write(
        root.join("config.toml"),
        format!(
            "exclude_paths = [\"*secret-proj*\"]\n\n[sync]\nurl = {:?}\nlabel = \"dev-box\"\n",
            remote_url
        ),
    )
    .unwrap();

    write_claude_session(
        &claude,
        "-Users-dev-secret-proj",
        "dddddddd-1111-2222-3333-444444444444",
        "/Users/dev/secret-proj",
        "top_secret_api_key_value",
        "acknowledged",
    );
    write_claude_session(
        &claude,
        "-Users-dev-public-proj",
        "eeeeeeee-1111-2222-3333-444444444444",
        "/Users/dev/public-proj",
        "public_feature_work",
        "shipped",
    );

    let push_report: Value =
        serde_json::from_str(&run_ok(memex_cmd(home.path(), &claude, &codex).args([
            "sync",
            "push",
            "--root",
            root.to_str().unwrap(),
            "--json",
        ])))
        .unwrap();
    assert_eq!(push_report["sessions_total"].as_u64(), Some(1));

    let status: Value =
        serde_json::from_str(&run_ok(memex_cmd(home.path(), &claude, &codex).args([
            "sync",
            "status",
            "--root",
            root.to_str().unwrap(),
            "--json",
        ])))
        .unwrap();
    assert_eq!(status["label"], "dev-box");
    assert_eq!(status["remote_sessions"].as_u64(), Some(1));

    // Plant an orphan blob under this machine's prefix and sweep it.
    let machine_id = status["machine_id"].as_str().unwrap();
    let orphan_path = bucket_dir
        .path()
        .join("machines")
        .join(machine_id)
        .join("blobs")
        .join("deadbeef.zst");
    fs::write(&orphan_path, b"stale").unwrap();

    let sweep: Value =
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
    assert_eq!(sweep["objects_deleted"].as_u64(), Some(1));
    assert!(!orphan_path.exists());
}

#[test]
fn hub_serve_multi_sandbox_tokens_revocation_remote_search_and_mirror() {
    use std::net::TcpListener;
    use std::process::Stdio;
    use std::time::Duration;

    // Pick a free loopback port.
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let hub_url = format!("http://{addr}");

    let hub_home = tempfile::tempdir().unwrap();
    let hub_root = hub_home.path().join("hub-memex");
    let hub_claude = hub_home.path().join("claude");
    let hub_codex = hub_home.path().join("codex");
    let mirror_dir = tempfile::tempdir().unwrap();
    let mirror_url = format!("file://{}", mirror_dir.path().display());

    // Mint an admin token, a scoped sandbox token, and a read-only token before starting hub.
    let admin_tok: Value = serde_json::from_str(&run_ok(
        memex_cmd(hub_home.path(), &hub_claude, &hub_codex).args([
            "sync",
            "token",
            "create",
            "--name",
            "admin-mac",
            "--role",
            "admin",
            "--root",
            hub_root.to_str().unwrap(),
            "--json",
        ]),
    ))
    .unwrap();
    let admin_secret = admin_tok["secret"].as_str().unwrap().to_string();

    let sb_tok: Value = serde_json::from_str(&run_ok(
        memex_cmd(hub_home.path(), &hub_claude, &hub_codex).args([
            "sync",
            "token",
            "create",
            "--name",
            "runner-42",
            "--role",
            "sandbox",
            "--group",
            "sandboxes",
            "--root",
            hub_root.to_str().unwrap(),
            "--json",
        ]),
    ))
    .unwrap();
    let sb_secret = sb_tok["secret"].as_str().unwrap().to_string();

    let ro_tok: Value = serde_json::from_str(&run_ok(
        memex_cmd(hub_home.path(), &hub_claude, &hub_codex).args([
            "sync",
            "token",
            "create",
            "--name",
            "reader-ci",
            "--role",
            "read",
            "--root",
            hub_root.to_str().unwrap(),
            "--json",
        ]),
    ))
    .unwrap();
    let ro_secret = ro_tok["secret"].as_str().unwrap().to_string();

    // Start the running `memex sync serve` process with S3/file mirroring enabled.
    let server = memex_cmd(hub_home.path(), &hub_claude, &hub_codex)
        .args([
            "sync",
            "serve",
            "--listen",
            &addr.to_string(),
            "--mirror",
            &mirror_url,
            "--root",
            hub_root.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn memex sync serve");

    struct ChildGuard(std::process::Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let _guard = ChildGuard(server);

    // Wait until /v1/health responds.
    let client = memex::sync::client::HubClient::new(&hub_url, Some(admin_secret.clone())).unwrap();
    let mut ready = false;
    for _ in 0..40 {
        if client.health().is_ok() {
            ready = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(ready, "memex sync serve did not become healthy in time");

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
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &admin_secret)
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
            .env("MEMEX_SYNC_URL", &hub_url)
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

    // Verify sandbox token cannot push to another group ("workstations").
    let wrong_group = memex_cmd(sb_home.path(), &sb_claude, &sb_codex)
        .env("MEMEX_SYNC_URL", &hub_url)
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

    // Verify read-only token cannot push, but CAN query via `memex search --remote` immediately!
    let ro_push = memex_cmd(sb_home.path(), &sb_claude, &sb_codex)
        .env("MEMEX_SYNC_URL", &hub_url)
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

    // Primary `memex search --remote` finds BOTH workstation and sandbox immediately!
    let mac_hits: Value = serde_json::from_str(&run_ok(
        memex_cmd(fresh_home.path(), &fresh_claude, &fresh_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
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
            .env("MEMEX_SYNC_URL", &hub_url)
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

    // Pull from hub into fresh sandbox Claude store + verify byte-identical content.
    let pulled: Value = serde_json::from_str(&run_ok(
        memex_cmd(fresh_home.path(), &fresh_claude, &fresh_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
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

    // Instant token revocation: revoking runner-42 immediately locks it out without touching admin/reader.
    run_ok(memex_cmd(hub_home.path(), &hub_claude, &hub_codex).args([
        "sync",
        "token",
        "revoke",
        "runner-42",
        "--root",
        hub_root.to_str().unwrap(),
    ]));
    let revoked_call = memex_cmd(sb_home.path(), &sb_claude, &sb_codex)
        .env("MEMEX_SYNC_URL", &hub_url)
        .env("MEMEX_SYNC_TOKEN", &sb_secret)
        .args(["sync", "machines", "--root", sb_root.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!revoked_call.status.success());

    // Admin token still works cleanly and can prune the ephemeral sandbox group.
    let pruned: Value = serde_json::from_str(&run_ok(
        memex_cmd(fresh_home.path(), &fresh_claude, &fresh_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &admin_secret)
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
    use std::net::TcpListener;
    use std::process::Stdio;
    use std::time::Duration;

    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let hub_url = format!("http://{addr}");

    let hub_home = tempfile::tempdir().unwrap();
    let hub_root = hub_home.path().join("hub-memex");
    let hub_claude = hub_home.path().join("claude");
    let hub_codex = hub_home.path().join("codex");

    let token_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(hub_home.path(), &hub_claude, &hub_codex).args([
            "sync",
            "token",
            "create",
            "--name",
            "fleet",
            "--role",
            "sandbox",
            "--group",
            "sandboxes",
            "--root",
            hub_root.to_str().unwrap(),
            "--json",
        ]),
    ))
    .unwrap();
    let fleet_token = token_out["secret"].as_str().unwrap().to_string();

    let server = memex_cmd(hub_home.path(), &hub_claude, &hub_codex)
        .args([
            "sync",
            "serve",
            "--listen",
            &addr.to_string(),
            "--root",
            hub_root.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn hub");

    struct ChildGuard(std::process::Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let _guard = ChildGuard(server);

    let client = memex::sync::client::HubClient::new(&hub_url, Some(fleet_token.clone())).unwrap();
    let mut ready = false;
    for _ in 0..40 {
        if client.health().is_ok() {
            ready = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(ready, "hub did not become healthy");

    // 1. Burst: 8 ephemeral sandboxes push simultaneously in parallel threads!
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for idx in 0..8 {
            let hub_url = hub_url.clone();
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
    // normal `memex search`, `memex sessions`, `memex session`, `memex show`, and `memex context`!
    let reader_home = tempfile::tempdir().unwrap();
    let reader_root = reader_home.path().join("memex");
    let reader_claude = reader_home.path().join("claude");
    let reader_codex = reader_home.path().join("codex");

    // Normal `memex search` (NO --remote flag!) automatically queries local + "hub"!
    let search_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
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
    assert!(
        !hits.is_empty(),
        "expected federated hub hits from plain `memex search`"
    );
    assert_eq!(hits[0]["machine"], "hub");
    let target_sid = hits[0]["session_id"].as_str().unwrap().to_string();
    let target_rid = hits[0]["record_id"].as_str().unwrap().to_string();
    assert_eq!(target_sid, "00000005-1111-2222-3333-444444444444");

    // Normal `memex sessions` automatically lists all 8 sandbox sessions from "hub"!
    let sessions_out = run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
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
    );
    let sessions_json: Value = serde_json::from_str(&sessions_out).unwrap();
    assert_eq!(sessions_json.as_array().unwrap().len(), 8);

    // Normal `memex session <sid> --machine hub` reads paginated conversation from the hub!
    let session_page: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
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

    // Normal `memex show --record-id <record_id> --machine hub` reads one record from the hub!
    let show_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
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

    // Normal `memex context --record-id <record_id> --machine hub` reads surrounding turns from the hub!
    let ctx_out: Value = serde_json::from_str(&run_ok(
        memex_cmd(reader_home.path(), &reader_claude, &reader_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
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
fn hub_idle_push_writes_nothing_and_reclaims_superseded_blobs() {
    use std::net::TcpListener;
    use std::process::Stdio;
    use std::time::Duration;

    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let hub_url = format!("http://{addr}");

    let hub_home = tempfile::tempdir().unwrap();
    let hub_root = hub_home.path().join("hub-memex");
    let hub_claude = hub_home.path().join("claude");
    let hub_codex = hub_home.path().join("codex");

    let tok: Value = serde_json::from_str(&run_ok(
        memex_cmd(hub_home.path(), &hub_claude, &hub_codex).args([
            "sync",
            "token",
            "create",
            "--name",
            "ssd-check",
            "--role",
            "admin",
            "--root",
            hub_root.to_str().unwrap(),
            "--json",
        ]),
    ))
    .unwrap();
    let secret = tok["secret"].as_str().unwrap().to_string();

    let server = memex_cmd(hub_home.path(), &hub_claude, &hub_codex)
        .args([
            "sync",
            "serve",
            "--listen",
            &addr.to_string(),
            "--root",
            hub_root.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn hub");

    struct ChildGuard(std::process::Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let _guard = ChildGuard(server);

    let client = memex::sync::client::HubClient::new(&hub_url, Some(secret.clone())).unwrap();
    let mut ready = false;
    for _ in 0..40 {
        if client.health().is_ok() {
            ready = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(ready, "hub did not become healthy");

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
        "Check initial_ssd_turn_alpha",
        "Confirmed initial_ssd_turn_alpha ok.",
    );

    // 1. Initial push uploads 1 blob and indexes records.
    let push1: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &secret)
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
    assert!(push1["records_indexed"].as_u64().unwrap() >= 2);

    let state_path = mac_root.join("sync").join("push-state.json");
    let hub_db_path = hub_root.join("sync").join("hub").join("hub.sqlite");
    let hub_wal_path = hub_root.join("sync").join("hub").join("hub.sqlite-wal");
    let blobs_dir = hub_root.join("sync").join("hub").join("blobs");

    fn list_blob_files(dir: &std::path::Path) -> Vec<PathBuf> {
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

    let blobs_before = list_blob_files(&blobs_dir);
    assert_eq!(blobs_before.len(), 1, "expected exactly 1 blob after push1");
    let old_blob = blobs_before[0].clone();

    let state_mtime_before = fs::metadata(&state_path).unwrap().modified().unwrap();
    let hub_db_mtime_before = fs::metadata(&hub_db_path).unwrap().modified().unwrap();
    let hub_wal_mtime_before = fs::metadata(&hub_wal_path)
        .ok()
        .and_then(|m| m.modified().ok());
    std::thread::sleep(Duration::from_millis(50));

    // 2. Idle second push must do 0 HTTP calls and 0 disk writes to push-state.json or hub.sqlite!
    let push2: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &secret)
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

    // 3. Append a new turn to the transcript and push again: hub must auto-reclaim the old blob!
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
                "message": { "role": "user", "content": "Follow-up ssd_turn_beta" }
            })
        )
        .unwrap();
    }

    let push3: Value = serde_json::from_str(&run_ok(
        memex_cmd(mac_home.path(), &mac_claude, &mac_codex)
            .env("MEMEX_SYNC_URL", &hub_url)
            .env("MEMEX_SYNC_TOKEN", &secret)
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
    assert_eq!(push3["files_uploaded"].as_u64(), Some(1));
    assert!(push3["records_indexed"].as_u64().unwrap() >= 3);

    let blobs_after = list_blob_files(&blobs_dir);
    assert_eq!(
        blobs_after.len(),
        1,
        "superseded blob must be auto-reclaimed on hub; found {blobs_after:?}"
    );
    assert_ne!(
        blobs_after[0], old_blob,
        "expected new blob to replace superseded blob"
    );
    assert!(!old_blob.exists(), "old blob file must be removed");
}
