use memex::config::Paths;
use memex::index::SearchIndex;
use memex::retrieval::canonical_record_id;
use memex::types::{Record, RecordLinks, SourceKind};
use serde_json::{Value, json};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

fn runtimes() -> Vec<PathBuf> {
    std::env::var_os("MEMEX_SQL_TEST_LIBRARIES")
        .map(|paths| std::env::split_paths(&paths).collect())
        .unwrap_or_default()
}

#[test]
fn missing_duckdb_library_reports_setup_instructions() {
    let (root, _) = fixture();
    let missing = root.path().join("missing-duckdb");
    let output = command(root.path(), &missing)
        .arg("select 1")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    for expected in [
        "DuckDB shared library compatible with memex sql (2.0.1 or 2.0.0)",
        "https://github.com/duckdb/duckdb/releases/tag/v2.0.1",
        "--library <path>",
        "MEMEX_DUCKDB_LIBRARY",
        "missing-duckdb",
    ] {
        assert!(error.contains(expected), "{error}");
    }
}

fn fixture() -> (tempfile::TempDir, String) {
    let root = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(root.path().to_owned())).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut writer = index.writer().unwrap();
    let mut first_id = String::new();
    for (id, (project, role, event, parent, text)) in [
        (
            "alpha",
            "tool_use",
            "call-a",
            None,
            "orchid search with a long Unicode payload 🦀",
        ),
        ("alpha", "tool_use", "call-b", None, "another call"),
        (
            "beta",
            "tool_result",
            "reply-a",
            Some("call-a"),
            "orchid response",
        ),
        (
            "beta",
            "tool_result",
            "reply-b",
            Some("call-b"),
            "second response",
        ),
        ("beta", "user", "unmatched", None, "a note"),
    ]
    .into_iter()
    .enumerate()
    {
        let row = Record {
            source: SourceKind::Codex,
            doc_id: (id + 1) as u64,
            ts: 1000 + id as u64,
            project: project.into(),
            session_id: "shared-session".into(),
            turn_id: id as u32,
            role: role.into(),
            text: text.into(),
            tool_name: (role != "user").then(|| "example".into()),
            tool_input: (role == "tool_use").then(|| r#"{"kind":"orchid"}"#.into()),
            tool_output: (role == "tool_result").then(|| format!("output for {event}")),
            links: RecordLinks {
                event_id: Some(event.into()),
                parent_tool_use_id: parent.map(String::from),
                ..Default::default()
            },
            source_path: "/fixture/shared.jsonl".into(),
        };
        if id == 0 {
            first_id = canonical_record_id(&row);
        }
        index.add_record(&mut writer, &row).unwrap();
    }
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
    (root, first_id)
}

fn command(root: &Path, runtime: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_memex"));
    command
        .args(["sql", "--format", "json", "--threads", "2", "--root"])
        .arg(root)
        .arg("--library")
        .arg(runtime);
    command
}

fn success(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn compare(root: &Path, runtime: &Path, sql: &str, expected: Value) {
    for pushdown in [true, false] {
        let mut command = command(root, runtime);
        if !pushdown {
            command.arg("--no-pushdown");
        }
        assert_eq!(
            success(command.arg(sql).output().unwrap()),
            expected,
            "{runtime:?}, pushdown={pushdown}, {sql}"
        );
    }
}

fn append_events(root: &Path, rows: &[(u64, &str, &str)], delete: Option<u64>) {
    let index = SearchIndex::open_or_create(&root.join("index")).unwrap();
    let mut writer = index.writer().unwrap();
    writer.set_merge_policy(Box::new(tantivy::merge_policy::NoMergePolicy));
    if let Some(id) = delete {
        writer.delete_term(tantivy::Term::from_field_u64(index.fields.doc_id, id));
    }
    for &(doc_id, event, text) in rows {
        index
            .add_record(
                &mut writer,
                &Record {
                    source: SourceKind::Codex,
                    doc_id,
                    ts: 1000 + doc_id,
                    project: "beta".into(),
                    session_id: "shared-session".into(),
                    turn_id: doc_id as u32,
                    role: "user".into(),
                    text: text.into(),
                    tool_name: None,
                    tool_input: None,
                    tool_output: None,
                    links: RecordLinks {
                        event_id: Some(event.into()),
                        ..Default::default()
                    },
                    source_path: "/fixture/shared.jsonl".into(),
                },
            )
            .unwrap();
    }
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
}

fn build_trigrams(root: &Path) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_memex"))
        .args(["index", "trigrams", "--threads", "2", "--root"])
        .arg(root)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn trigram_pushdown_preserves_exact_sql_and_handles_index_changes() {
    let (root, _) = fixture();
    let path = root.path();
    append_events(
        path,
        &[
            (6, "upper", "ORCHID and Kit"),
            (7, "separate", "orc rch chi hid"),
            (8, "other", "an unrelated record"),
        ],
        None,
    );
    let aggregate = "select count(*) as events,
        count(*) filter (where contains(lower(text), 'orchid')) as hits from memex.events";
    let expected = json!([{"events":8,"hits":3}]);
    for runtime in runtimes() {
        compare(path, &runtime, aggregate, expected.clone());
    }
    assert!(!build_trigrams(path).starts_with("Built trigram indexes for 0 "));
    assert!(build_trigrams(path).starts_with("Built trigram indexes for 0 "));
    for runtime in runtimes() {
        compare(path, &runtime, aggregate, expected.clone());
        compare(
            path,
            &runtime,
            r#"SELECT COUNT(*) FILTER(WHERE lower(text) LIKE '%orchid%') AS "it's matched",
                COUNT(*) FILTER(WHERE contains(text, 'doesn''t match')) AS misses
                FROM MEMEX.EVENTS"#,
            json!([{"it's matched":3,"misses":0}]),
        );
        compare(
            path,
            &runtime,
            "select count(*) as events, count(*) filter (where contains(lower(text), 'orchid')) as hits
             from memex.events where project = 'alpha'",
            json!([{"events":2,"hits":1}]),
        );
        let aggregate_plan = success(
            command(path, &runtime)
                .arg(format!("  ExPlAiN ANALYZE {aggregate}"))
                .output()
                .unwrap(),
        );
        assert!(
            aggregate_plan.to_string().contains("4 rows"),
            "{aggregate_plan}"
        );
        let multi = command(path, &runtime)
            .arg(format!("{aggregate}; select 1"))
            .output()
            .unwrap();
        assert!(!multi.status.success());
        compare(
            path,
            &runtime,
            "select event_id from memex.events where text like '%orchid%' order by event_id",
            json!([{"event_id":"call-a"},{"event_id":"reply-a"}]),
        );
        compare(
            path,
            &runtime,
            "select event_id from memex.events where contains(lower(text), 'kit')",
            json!([{"event_id":"upper"}]),
        );
        compare(
            path,
            &runtime,
            "select event_id from memex.events where contains(text, 'Kit')",
            json!([{"event_id":"upper"}]),
        );
        compare(
            path,
            &runtime,
            "select count(*) as n from memex.events where contains(lower(text), 'or') or event_id = 'other'",
            json!([{"n":5}]),
        );
        let plan = success(command(path, &runtime).arg(
            "explain analyze select count(*) from memex.events where contains(lower(text), 'orchid')"
        ).output().unwrap());
        assert!(plan.to_string().contains("4 rows"), "{plan}");
    }

    append_events(path, &[(9, "fresh", "orchid from a new segment")], Some(1));
    for runtime in runtimes() {
        compare(path, &runtime, aggregate, expected.clone());
        compare(
            path,
            &runtime,
            "select event_id from memex.events
            where contains(lower(text), 'orchid') order by event_id",
            json!([{"event_id":"fresh"},{"event_id":"reply-a"},{"event_id":"upper"}]),
        );
    }
    assert!(!build_trigrams(path).starts_with("Built trigram indexes for 0 "));
}

#[test]
fn differently_filtered_self_joins_and_scans_return_their_own_rows() {
    let (root, _) = fixture();
    for runtime in runtimes() {
        compare(
            root.path(),
            &runtime,
            "select a.event_id as request, b.event_id as reply
             from memex.events a join memex.events b
               on a.session_id = b.session_id and a.event_id = b.parent_tool_use_id
             where a.project = 'alpha' and b.project = 'beta'
               and a.role = 'tool_use' and b.role = 'tool_result' order by request",
            json!([{"request":"call-a","reply":"reply-a"},{"request":"call-b","reply":"reply-b"}]),
        );
        compare(
            root.path(),
            &runtime,
            "select (select count(*) from memex.events where project = 'alpha') as a,
                    (select count(*) from memex.events where project = 'beta') as b",
            json!([{"a":2,"b":3}]),
        );
        compare(
            root.path(),
            &runtime,
            "with e as not materialized (select * from memex.events)
             select 'alpha' as project, count(*) as n from e where project = 'alpha'
             union all select 'beta', count(*) from e where project = 'beta'
             order by project",
            json!([{"project":"alpha","n":2},{"project":"beta","n":3}]),
        );
        // A positional argument is the affected form in DuckDB #27753.
        compare(
            root.path(),
            &runtime,
            "select (select count(*) from memex_search('orchid') where project = 'alpha') as a,
                    (select count(*) from memex_search('orchid') where project = 'beta') as b,
                    (select count(*) from memex_search('orchid') where project = 'other') as c",
            json!([{"a":1,"b":1,"c":0}]),
        );
    }
}

#[test]
fn sql_cli_handles_ranges_residuals_payloads_and_input_modes() {
    let (root, record_id) = fixture();
    for runtime in runtimes() {
        compare(
            root.path(),
            &runtime,
            "select doc_id, ts_ms from memex.events where ts_ms >= 1001 and ts_ms < 1003 order by doc_id",
            json!([{"doc_id":2,"ts_ms":1001},{"doc_id":3,"ts_ms":1002}]),
        );
        compare(
            root.path(),
            &runtime,
            "select doc_id, event_id from memex.events
             where ts_ms > 1000 and ts_ms <= 1003 and (tool is null or contains(text, 'response'))
             order by doc_id",
            json!([{"doc_id":3,"event_id":"reply-a"},{"doc_id":4,"event_id":"reply-b"}]),
        );
        compare(
            root.path(),
            &runtime,
            "select event_id, text, record_id, tool_output,
                    json_extract_string(tool_input, '$.kind') as kind
             from memex_search('orchid') where project = 'alpha'",
            json!([{"event_id":"call-a","text":"orchid search with a long Unicode payload 🦀",
                    "record_id":record_id,"tool_output":null,"kind":"orchid"}]),
        );
        compare(
            root.path(),
            &runtime,
            "select count(*) as n from memex.events where project = 'absent'",
            json!([{"n":0}]),
        );

        let mut child = command(root.path(), &runtime)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"select count(*) as n from memex.events;")
            .unwrap();
        assert_eq!(success(child.wait_with_output().unwrap()), json!([{"n":5}]));

        for query in [
            "select 1; select 2",
            "set disabled_optimizers = ''",
            "select * from read_csv('/missing.csv')",
        ] {
            let output = command(root.path(), &runtime).arg(query).output().unwrap();
            assert!(!output.status.success(), "unexpected success for {query}");
            assert!(output.stdout.is_empty());
        }
    }
}
