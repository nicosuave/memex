use std::fs;
use std::path::Path;
use std::process::{Command, Output};

fn run(home: &Path, root: &Path, trace: Option<&Path>, query: &str) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_memex"));
    command
        .env_clear()
        .env("HOME", home)
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("CLAUDE_CONFIG_DIR", home.join(".claude"))
        .env("CODEX_HOME", home.join(".codex"))
        .env("OPENCODE_DATA_DIR", home.join("opencode"))
        .args([
            "--no-update-check",
            "--non-interactive",
            "search",
            query,
            "--machine",
            "local",
            "--root",
        ])
        .arg(root);
    if let Some(trace) = trace {
        command.env("MEMEX_PROFILE", trace);
    }
    command.output().unwrap()
}

fn fixture() -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join(".claude/projects/private-project");
    fs::create_dir_all(&project).unwrap();
    fs::write(project.join("private-session.jsonl"),
        "{\"type\":\"user\",\"uuid\":\"private-event\",\"timestamp\":\"2026-09-01T00:00:00Z\",\"message\":{\"role\":\"user\",\"content\":\"privateneedle\"}}\n").unwrap();
    fs::create_dir(temp.path().join("index")).unwrap();
    fs::write(
        temp.path().join("index/config.toml"),
        "embeddings = false\nscan_cache_ttl = 0\n",
    )
    .unwrap();
    temp
}

fn run_compact(home: &Path, root: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_memex"))
        .env_clear()
        .env("HOME", home)
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .args([
            "--no-update-check",
            "--non-interactive",
            "index",
            "compact",
            "--root",
        ])
        .arg(root)
        .output()
        .unwrap()
}

fn run_index(home: &Path, root: &Path, rebuild: bool) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_memex"));
    command
        .env_clear()
        .env("HOME", home)
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .args(["--no-update-check", "--non-interactive", "index"]);
    if rebuild {
        command.arg("rebuild");
    }
    command
        .args([
            "--only-source",
            "claude",
            "--no-embeddings",
            "--claude-path",
        ])
        .arg(home.join(".claude/projects"))
        .arg("--root")
        .arg(root)
        .output()
        .unwrap()
}

#[test]
fn explicit_incremental_indexing_preserves_segments_until_bulk_rebuild() {
    use memex::index::SearchIndex;
    use std::collections::BTreeSet;
    use std::io::Write;

    let temp = fixture();
    let root = temp.path().join("index");
    let source = temp
        .path()
        .join(".claude/projects/private-project/private-session.jsonl");
    let mut expected = BTreeSet::from(["privateneedle".to_owned()]);
    {
        let mut file = fs::OpenOptions::new().append(true).open(&source).unwrap();
        for seed in 1..128 {
            let text = format!("privateneedle seed-{seed}");
            let record = serde_json::json!({
                "type": "user",
                "uuid": format!("private-seed-{seed}"),
                "timestamp": "2026-09-01T00:00:00Z",
                "message": {"role": "user", "content": text},
            });
            writeln!(file, "{record}").unwrap();
            expected.insert(text);
        }
    }
    let mut seed_segments = Vec::new();
    let mut appended_segments = Vec::new();
    for append in 0..=10 {
        if append > 0 {
            let text = format!("privateneedle update-{append}");
            let record = serde_json::json!({
                "type": "user",
                "uuid": format!("private-event-{append}"),
                "timestamp": "2026-09-01T00:00:00Z",
                "message": {"role": "user", "content": text},
            });
            writeln!(
                fs::OpenOptions::new().append(true).open(&source).unwrap(),
                "{record}"
            )
            .unwrap();
            expected.insert(text);
        }
        let output = run_index(temp.path(), &root, false);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let index = SearchIndex::open_or_create(&root.join("index")).unwrap();
        let segments = index.index.searchable_segment_ids().unwrap();
        if append == 0 {
            assert_eq!(segments.len(), 1);
            seed_segments = segments.clone();
        } else {
            assert!(seed_segments.iter().all(|id| segments.contains(id)));
        }
        assert_eq!(index.doc_count().unwrap(), expected.len());
        assert_eq!(
            index
                .recent_records(expected.len())
                .unwrap()
                .into_iter()
                .map(|record| record.text)
                .collect::<BTreeSet<_>>(),
            expected
        );
        appended_segments = segments;
    }
    let current = fs::read(root.join("index/CURRENT")).unwrap();
    assert!(run_index(temp.path(), &root, false).status.success());
    assert_eq!(fs::read(root.join("index/CURRENT")).unwrap(), current);

    let output = run_index(temp.path(), &root, true);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rebuilt = SearchIndex::open_or_create(&root.join("index")).unwrap();
    let segments = rebuilt.index.searchable_segment_ids().unwrap();
    assert_eq!(segments.len(), 1);
    assert!(segments.iter().all(|id| !appended_segments.contains(id)));
    assert_eq!(rebuilt.doc_count().unwrap(), expected.len());
    assert_eq!(
        rebuilt
            .recent_records(expected.len())
            .unwrap()
            .into_iter()
            .map(|record| record.text)
            .collect::<BTreeSet<_>>(),
        expected
    );
}

#[test]
fn compaction_folds_the_tiny_segments_search_refreshes_leave_behind() {
    use memex::index::SearchIndex;
    use std::io::Write;

    let temp = fixture();
    let root = temp.path().join("index");
    let source = temp
        .path()
        .join(".claude/projects/private-project/private-session.jsonl");
    {
        let mut file = fs::OpenOptions::new().append(true).open(&source).unwrap();
        for seed in 1..128 {
            let record = serde_json::json!({
                "type": "user",
                "uuid": format!("private-seed-{seed}"),
                "timestamp": "2026-09-01T00:00:00Z",
                "message": {"role": "user", "content": format!("privateneedle seed-{seed}")},
            });
            writeln!(file, "{record}").unwrap();
        }
    }
    for append in 0..=5 {
        if append > 0 {
            let record = serde_json::json!({
                "type": "user",
                "uuid": format!("private-event-{append}"),
                "timestamp": "2026-09-01T00:00:00Z",
                "message": {"role": "user", "content": format!("privateneedle update-{append}")},
            });
            writeln!(
                fs::OpenOptions::new().append(true).open(&source).unwrap(),
                "{record}"
            )
            .unwrap();
        }
        let output = run(temp.path(), &root, None, "privateneedle");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let fragmented = SearchIndex::open_or_create(&root.join("index"))
        .unwrap()
        .index
        .searchable_segment_ids()
        .unwrap();
    assert_eq!(fragmented.len(), 6);

    let output = run_compact(temp.path(), &root);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let index = SearchIndex::open_or_create(&root.join("index")).unwrap();
    let compacted = index.index.searchable_segment_ids().unwrap();
    assert!(
        compacted.len() < fragmented.len(),
        "tiny peer segments were never compacted"
    );
    assert_eq!(index.doc_count().unwrap(), 133);
    assert_eq!(
        compacted
            .iter()
            .filter(|id| fragmented.contains(id))
            .count(),
        compacted.len() - 1
    );
}

#[test]
fn explicit_indexing_schedules_compaction_once_small_segments_pass_the_threshold() {
    use memex::config::Paths;
    use memex::index::{
        COMPACTION_RETAINED_SEGMENTS, SEARCH_REFRESH_COMPACTION_SMALL_SEGMENTS, SearchIndex,
    };
    use memex::lease::CompactionLock;
    use std::io::Write;
    use std::time::{Duration, Instant};

    let temp = fixture();
    let root = temp.path().join("index");
    let source = temp
        .path()
        .join(".claude/projects/private-project/private-session.jsonl");
    let append = |uuid: String| {
        let record = serde_json::json!({
            "type": "user",
            "timestamp": "2026-09-01T00:00:00Z",
            "message": {"role": "user", "content": format!("privateneedle {uuid}")},
            "uuid": uuid,
        });
        writeln!(
            fs::OpenOptions::new().append(true).open(&source).unwrap(),
            "{record}"
        )
        .unwrap();
    };
    for seed in 1..128 {
        append(format!("private-seed-{seed}"));
    }
    let published = || SearchIndex::open_or_create(&root.join("index")).unwrap();

    // Every explicit refresh appends one segment. Past the largest three, each one-record
    // segment is a compaction candidate, so these leave exactly the threshold behind.
    let quiet_appends = SEARCH_REFRESH_COMPACTION_SMALL_SEGMENTS + COMPACTION_RETAINED_SEGMENTS - 1;
    let mut segments = Vec::new();
    let mut seed_segment = None;
    for append_number in 0..=quiet_appends {
        if append_number > 0 {
            append(format!("private-event-{append_number}"));
        }
        let output = run_index(temp.path(), &root, false);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let current = published().index.searchable_segment_ids().unwrap();
        assert!(
            segments.iter().all(|id| current.contains(id)),
            "explicit indexing merged existing segments"
        );
        assert_eq!(current.len(), append_number + 1);
        seed_segment = seed_segment.or(current.first().copied());
        segments = current;
    }
    let seed_segment = seed_segment.unwrap();
    let paths = Paths::new(Some(root.clone())).unwrap();
    let pending = paths.state.join("compaction.pending");
    assert_eq!(
        published()
            .small_segment_count(COMPACTION_RETAINED_SEGMENTS)
            .unwrap(),
        SEARCH_REFRESH_COMPACTION_SMALL_SEGMENTS
    );
    assert!(!pending.exists());

    // A competing compactor can own the lock when a new tier forms. Its
    // exit without publication must leave work for the next no-op refresh.
    let competing = CompactionLock::try_acquire(&paths).unwrap().unwrap();
    append("private-event-threshold".to_owned());
    let output = run_index(temp.path(), &root, false);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(pending.is_file());
    drop(competing);
    let retry = run_index(temp.path(), &root, false);
    assert!(
        retry.status.success(),
        "{}",
        String::from_utf8_lossy(&retry.stderr)
    );
    // The refresh returns once it has spawned the detached `memex index compact`, which folds
    // the small segments into one and keeps the largest three. Wait for it to publish and let
    // go of its lock.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let index = published();
        let current = index.index.searchable_segment_ids().unwrap();
        if current.len() == COMPACTION_RETAINED_SEGMENTS + 1
            && let Some(lock) = CompactionLock::try_acquire(&paths).unwrap()
        {
            drop(lock);
            assert!(current.contains(&seed_segment));
            assert_eq!(index.doc_count().unwrap(), 128 + quiet_appends + 1);
            assert!(!pending.exists());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the detached compaction never folded the small segments: {} remain",
            current.len()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[cfg(not(feature = "profiling"))]
#[test]
fn default_build_ignores_trace_environment_entirely() {
    let temp = fixture();
    let invalid = temp.path().join("missing/trace.json");
    let output = run(
        temp.path(),
        &temp.path().join("index"),
        Some(&invalid),
        "privateneedle",
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("privateneedle"));
    assert!(!invalid.exists());
}

#[cfg(feature = "profiling")]
#[test]
fn trace_covers_worker_threads_without_recording_private_data() {
    let temp = fixture();
    let trace = temp.path().join("trace.json");
    let output = run(
        temp.path(),
        &temp.path().join("index"),
        Some(&trace),
        "privateneedle",
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("privateneedle"));
    let text = fs::read_to_string(&trace).unwrap();
    assert!(!text.contains("private"));
    assert!(!text.contains(temp.path().to_str().unwrap()));
    let document: serde_json::Value = serde_json::from_str(&text).unwrap();
    let events = document["traceEvents"].as_array().unwrap();
    for name in [
        "cli.run",
        "ingest.all",
        "ingest.parse_file",
        "ingest.writer",
        "lexical.commit",
        "lexical.merge_wait",
        "lexical.search",
    ] {
        assert!(events.iter().any(|e| e["name"] == name), "missing {name}");
    }
    let thread = |name: &str| {
        events.iter().find(|e| e["name"] == name).unwrap()["tid"]
            .as_u64()
            .unwrap()
    };
    assert_ne!(thread("cli.run"), thread("ingest.writer"));
    assert_ne!(thread("ingest.writer"), thread("ingest.parse_file"));
    assert_eq!(document["incomplete_spans"], 0);
    let counters = document["threads"].as_array().unwrap();
    assert_eq!(
        counters
            .iter()
            .filter_map(|t| t["counters"]["ingest.records_added"].as_u64())
            .sum::<u64>(),
        1
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&trace).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[cfg(feature = "profiling")]
#[test]
fn capture_is_opt_in_and_existing_files_are_never_overwritten() {
    let temp = fixture();
    let root = temp.path().join("index");
    assert!(
        run(temp.path(), &root, None, "privateneedle")
            .status
            .success()
    );
    let trace = temp.path().join("trace.json");
    fs::write(&trace, "sentinel").unwrap();
    assert!(
        !run(temp.path(), &root, Some(&trace), "privateneedle")
            .status
            .success()
    );
    assert_eq!(fs::read_to_string(&trace).unwrap(), "sentinel");
}

#[cfg(feature = "profiling")]
#[test]
fn failed_commands_still_finish_the_trace() {
    let temp = fixture();
    let trace = temp.path().join("trace.json");
    // Any query text now searches, so fail the command with an index root that is a file.
    let root = temp.path().join("not-an-index");
    fs::write(&root, "not an index").unwrap();
    let output = run(temp.path(), &root, Some(&trace), "privateneedle");
    assert!(!output.status.success());
    let document: serde_json::Value = serde_json::from_slice(&fs::read(trace).unwrap()).unwrap();
    assert_eq!(document["incomplete_spans"], 0);
    assert!(
        document["traceEvents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["name"] == "cli.run")
    );
}

#[cfg(feature = "profiling")]
#[test]
fn no_op_and_checkpoint_only_refreshes_do_not_open_a_lexical_writer() {
    use std::io::Write;
    let temp = fixture();
    let root = temp.path().join("index");
    assert!(
        run(temp.path(), &root, None, "privateneedle")
            .status
            .success()
    );
    let generation = fs::read(root.join("index/CURRENT")).unwrap();
    for (name, append) in [("noop.json", false), ("checkpoint.json", true)] {
        if append {
            let source = temp
                .path()
                .join(".claude/projects/private-project/private-session.jsonl");
            fs::OpenOptions::new()
                .append(true)
                .open(source)
                .unwrap()
                .write_all(b"{\"type\":\"progress\",\"data\":{\"message\":\"unindexed update\"}}\n")
                .unwrap();
        }
        let trace = temp.path().join(name);
        let output = run(temp.path(), &root, Some(&trace), "privateneedle");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let profile: serde_json::Value = serde_json::from_slice(&fs::read(trace).unwrap()).unwrap();
        for event in profile["traceEvents"].as_array().unwrap() {
            assert!(
                ![
                    "lexical.stage",
                    "lexical.writer_open",
                    "lexical.commit",
                    "lexical.publish"
                ]
                .iter()
                .any(|name| event["name"] == *name)
            );
        }
        assert_eq!(fs::read(root.join("index/CURRENT")).unwrap(), generation);
    }
}
