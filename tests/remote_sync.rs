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
    let forked_path = PathBuf::from(pull_fork["files"][0].as_str().unwrap());
    assert_ne!(forked_path, pulled_path);
    assert_eq!(fs::read(&forked_path).unwrap(), mac_original_bytes);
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
