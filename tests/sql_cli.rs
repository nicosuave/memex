#[path = "sql_cli/federation.rs"]
mod federation;

use memex::analytics::{analytics_path, backfill_from_index};
use memex::config::Paths;
use memex::index::SearchIndex;
use memex::retrieval::canonical_record_id;
use memex::state::PendingIngest;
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
    let first_id = fixture_at(root.path());
    (root, first_id)
}

fn fixture_at(root: &Path) -> String {
    let paths = Paths::new(Some(root.to_owned())).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    seed_fixture(&index, 0)
}

fn seed_fixture(index: &SearchIndex, decoys: usize) -> String {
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
    .chain(std::iter::repeat_n(
        ("beta", "user", "decoy", None, "unselected payload"),
        decoys,
    ))
    .chain((decoys > 0).then_some(("beta", "user", "crossed", None, "crossed keys")))
    .enumerate()
    {
        let (session_id, source_path) = match event {
            "call-b" | "reply-b" => ("other-session", "/fixture/other.jsonl"),
            "decoy" => ("decoy-session", "/fixture/decoy.jsonl"),
            "crossed" => ("shared-session", "/fixture/other.jsonl"),
            _ => ("shared-session", "/fixture/shared.jsonl"),
        };
        let row = Record {
            source: SourceKind::Codex,
            doc_id: (id + 1) as u64,
            ts: 1000 + id as u64,
            project: project.into(),
            session_id: session_id.into(),
            turn_id: id as u32,
            role: role.into(),
            text: text.into(),
            tool_name: (role != "user").then(|| "example".into()),
            tool_input: (role == "tool_use").then(|| r#"{"kind":"orchid"}"#.into()),
            tool_output: (role == "tool_result").then(|| format!("output for {event}")),
            links: RecordLinks {
                message_origin: (role == "tool_use").then_some(memex::types::MessageOrigin::Model),
                event_id: Some(event.into()),
                parent_tool_use_id: parent.map(String::from),
                conversation_kind: (session_id == "other-session").then(|| "subagent".into()),
                ..Default::default()
            },
            source_path: source_path.into(),
        };
        if id == 0 {
            first_id = canonical_record_id(&row);
        }
        index.add_record(&mut writer, &row).unwrap();
    }
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
    first_id
}

#[test]
fn event_metadata_queries_work_with_fast_and_stored_fields() {
    let (root, _) = fixture();
    let index = SearchIndex::open_or_create(&root.path().join("index")).unwrap();
    let mut schema = serde_json::to_value(index.index.schema()).unwrap();
    let mut fast_fields = 0;
    for field in schema.as_array_mut().unwrap() {
        if matches!(
            field["name"].as_str(),
            Some("project" | "role" | "tool_name" | "conversation_kind")
        ) {
            assert_eq!(field["options"]["fast"], true);
            field["options"]["fast"] = json!(false);
            fast_fields += 1;
        }
    }
    assert_eq!(fast_fields, 4);
    let legacy = tempfile::tempdir().unwrap();
    let path = legacy.path().join("index");
    std::fs::create_dir(&path).unwrap();
    let schema = serde_json::from_value(schema).unwrap();
    drop(tantivy::Index::create_in_dir(&path, schema).unwrap());
    seed_fixture(&SearchIndex::open_or_create(&path).unwrap(), 0);

    for runtime in runtimes() {
        for path in [root.path(), legacy.path()] {
            compare(
                path,
                &runtime,
                "select message_origin, count(*) as n from memex.events group by all order by message_origin nulls last",
                json!([{"message_origin":"model","n":2},{"message_origin":null,"n":3}]),
            );
            compare(
                path,
                &runtime,
                "select event_id from memex_search('orchid') where message_origin = 'model'",
                json!([{"event_id":"call-a"}]),
            );
            compare(
                path,
                &runtime,
                "select role, count(*) as n from memex.events where ts_ms >= 1001
                 group by role order by role",
                json!([{"role":"tool_result","n":2},{"role":"tool_use","n":1},{"role":"user","n":1}]),
            );
            compare(
                path,
                &runtime,
                "select project, role, tool, conversation_kind, count(*) as n
                 from memex.events group by all order by min(doc_id)",
                json!([
                    {"project":"alpha","role":"tool_use","tool":"example","conversation_kind":null,"n":1},
                    {"project":"alpha","role":"tool_use","tool":"example","conversation_kind":"subagent","n":1},
                    {"project":"beta","role":"tool_result","tool":"example","conversation_kind":null,"n":1},
                    {"project":"beta","role":"tool_result","tool":"example","conversation_kind":"subagent","n":1},
                    {"project":"beta","role":"user","tool":null,"conversation_kind":null,"n":1}
                ]),
            );
            for (predicate, rows) in [
                ("role in ('user', 'tool_use')", 3),
                ("'user' = role or role = 'tool_use'", 3),
                (
                    "(role = 'user' or role = 'tool_use') and role in ('user', 'tool_result')",
                    1,
                ),
                ("role in ('user', null)", 1),
                ("tool = 'example' or role = 'user'", 5),
                ("role collate nocase in ('USER', 'TOOL_USE')", 3),
            ] {
                compare(
                    path,
                    &runtime,
                    &format!("select count(*) as n from memex.events where {predicate}"),
                    json!([{"n": rows}]),
                );
            }
            let plan = success(
                command(path, &runtime)
                    .arg("explain analyze select count(*) from memex.events where role in ('user', 'tool_use')")
                    .output()
                    .unwrap(),
            );
            assert!(!plan.to_string().contains("5 rows"), "{plan}");
        }
    }
}

#[test]
fn session_catalog_joins_live_sqlite_and_tantivy() {
    for runtime in runtimes() {
        check_session_catalog(&runtime);
    }
}

fn check_session_catalog(runtime: &Path) {
    let fixture = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(fixture.path().join("session's catalog"))).unwrap();
    fixture_at(&paths.root);
    let home = fixture.path().join("empty-home");
    std::fs::create_dir(&home).unwrap();
    let sql = || {
        let mut child = command(&paths.root, runtime);
        child.env("HOME", &home).env("USERPROFILE", &home);
        child
    };
    let missing = sql()
        .arg("select count(*) from memex.sessions")
        .output()
        .unwrap();
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("session catalog is missing"));
    let catalog = analytics_path(&paths.state);
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    backfill_from_index(&catalog, &index).unwrap();
    let db = rusqlite::Connection::open(&catalog).unwrap();
    let query = "select s.repo_project, count(*) as event_count
                 from memex.events e join memex.sessions s
                 using (source, session_id, source_path) group by s.repo_project";
    for repository in ["initial-repo", "updated-repo"] {
        db.execute("update sessions set repo_project = ?1", [repository])
            .unwrap();
        let output = sql().arg(query).output().unwrap();
        assert_eq!(
            success(output),
            json!([{"repo_project": repository, "event_count": 5}])
        );
    }

    db.execute("update sessions set started_at = -1, label = NULL", [])
        .unwrap();
    let values = sql()
        .arg("select min(started_at) as first, count(label) as labels from memex.sessions")
        .output()
        .unwrap();
    assert_eq!(success(values), json!([{"first": -1, "labels": 0}]));

    let unrelated = fixture.path().join("unrelated.csv");
    std::fs::write(&unrelated, "id\n1\n").unwrap();
    let filename = unrelated.to_str().unwrap().replace('\'', "''");
    let output = sql()
        .arg(format!("select * from read_csv('{filename}')"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("file system operations are disabled"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let output = sql()
        .arg("explain analyze update memex.sessions set label = 'not written'")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("base table"), "{error}");

    PendingIngest {
        next_doc_id: 6,
        source_paths: vec!["/fixture/shared.jsonl".into()],
        vector_delete_paths: Vec::new(),
        session_scopes: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    }
    .save(&paths.state.join("ingest.pending.json"))
    .unwrap();
    let output = sql().arg(query).output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("pending ingest recovery"));
    assert_eq!(
        success(
            sql()
                .arg("select count(*) as events from memex.events")
                .output()
                .unwrap()
        ),
        json!([{"events": 5}])
    );
}

#[test]
fn session_catalog_pushes_indexed_filters_into_a_projected_scan() {
    if runtimes().is_empty() {
        return;
    }
    let (root, _) = fixture();
    let paths = Paths::new(Some(root.path().to_owned())).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let catalog = analytics_path(&paths.state);
    backfill_from_index(&catalog, &index).unwrap();
    let sqlite = rusqlite::Connection::open(&catalog).unwrap();
    sqlite
        .execute_batch(
            "update sessions set repo_project = 'Selected', label = 'target', started_at = -7
             where session_id = 'shared-session';
             with recursive ids(n) as (values (1) union all select n + 1 from ids where n < 4096)
             insert into sessions
               (source, session_id, source_path, project, repo_project, started_at, last_at)
             select 'codex', 'catalog-' || n, '/test/' || n, 'decoy', 'Other', n, n from ids;",
        )
        .unwrap();

    for runtime in runtimes() {
        let query = "select label from memex.sessions where repo_project = 'Selected'";
        compare(root.path(), &runtime, query, json!([{"label":"target"}]));
        let explain = format!("explain analyze {query}");
        let optimized = success(
            command(root.path(), &runtime)
                .arg(&explain)
                .output()
                .unwrap(),
        );
        let plan = optimized[0]["explain_value"].as_str().unwrap();
        assert!(plan.contains("repo_project"), "{plan}");
        assert!(plan.contains("label"), "{plan}");
        assert!(!plan.contains("4,098 rows"), "{plan}");
        let ordinary = success(
            command(root.path(), &runtime)
                .arg("--no-pushdown")
                .arg(&explain)
                .output()
                .unwrap(),
        );
        assert!(
            ordinary[0]["explain_value"]
                .as_str()
                .unwrap()
                .contains("4,098 rows")
        );

        let query = "select label from memex.sessions
                     where started_at between -8 and -6
                       and (repo_project in ('Selected', 'Another') or repo_project is null)";
        compare(root.path(), &runtime, query, json!([{"label":"target"}]));
        let query = "select label from memex.sessions
                     where repo_project collate nocase = 'selected' and label is not null";
        compare(root.path(), &runtime, query, json!([{"label":"target"}]));
        let query = "select a.label, b.repo_project
                     from memex.sessions a cross join memex.sessions b
                     where a.session_id = 'shared-session' and b.session_id = 'catalog-4096'";
        compare(
            root.path(),
            &runtime,
            query,
            json!([{"label":"target","repo_project":"Other"}]),
        );
    }
}

#[test]
fn runtime_session_join_filters_narrow_the_scan_before_reading_payloads() {
    let Some(runtime) =
        std::env::var_os("MEMEX_SQL_TEST_RUNTIME_FILTER_LIBRARY").map(PathBuf::from)
    else {
        return;
    };
    let root = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(root.path().to_owned())).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    // Put the crossing row beyond a scan batch of records that a static text filter can reject.
    seed_fixture(&index, 4_096);
    let catalog = analytics_path(&paths.state);
    backfill_from_index(&catalog, &index).unwrap();
    let sqlite = rusqlite::Connection::open(&catalog).unwrap();
    assert_eq!(
        sqlite
            .execute(
                "delete from sessions where session_id = 'shared-session'
                 and source_path = '/fixture/other.jsonl'",
                [],
            )
            .unwrap(),
        1
    );
    sqlite
        .execute(
            "update sessions set repo_project = 'selected' where session_id != 'decoy-session'",
            [],
        )
        .unwrap();

    let query = "select e.doc_id, e.text
                 from memex.events e join memex.sessions s using (source, session_id, source_path)
                 where s.repo_project = 'selected' order by e.doc_id";
    let mut no_pushdown = command(root.path(), &runtime);
    let expected = success(
        no_pushdown
            .arg("--no-pushdown")
            .arg(query)
            .output()
            .unwrap(),
    );
    assert_eq!(expected.as_array().unwrap().len(), 5);
    compare(root.path(), &runtime, query, expected);

    let explain = format!("explain analyze {query}");
    let optimized = success(
        command(root.path(), &runtime)
            .arg(&explain)
            .output()
            .unwrap(),
    );
    let plan = optimized[0]["explain_value"].as_str().unwrap();
    assert!(plan.contains("Dynamic Filters:"), "{plan}");
    assert!(plan.contains("6 rows"), "{plan}");
    assert!(plan.contains("5 rows"), "{plan}");
    assert!(!plan.contains("4,102 rows"), "{plan}");
    let unoptimized = success(
        command(root.path(), &runtime)
            .arg("--no-pushdown")
            .arg(&explain)
            .output()
            .unwrap(),
    );
    assert!(
        unoptimized[0]["explain_value"]
            .as_str()
            .unwrap()
            .contains("4,102 rows")
    );

    sqlite
        .execute(
            "update sessions set repo_project = 'other' where session_id = 'other-session'",
            [],
        )
        .unwrap();
    let selected = success(command(root.path(), &runtime).arg(query).output().unwrap());
    assert_eq!(selected.as_array().unwrap().len(), 3);
    compare(root.path(), &runtime, query, selected);

    compare(
        root.path(),
        &runtime,
        "select count(*) as events, count(s.session_id) as matched
         from memex.events e left join memex.sessions s
         on e.source = s.source and e.session_id = s.session_id and e.source_path = s.source_path
         and s.repo_project = 'selected'",
        json!([{"events": 4102, "matched": 3}]),
    );

    compare(
        root.path(),
        &runtime,
        "select doc_id from memex.events where text like 'crossed%' and text <> role",
        json!([{"doc_id": 4102}]),
    );
    compare(
        root.path(),
        &runtime,
        "select count(*) as n from memex.events where text like 'missing%'",
        json!([{"n": 0}]),
    );

    let reverse = "select s.session_id from memex.sessions s
                   join (select source, session_id, source_path from memex.events
                         where role = 'tool_use' order by doc_id limit 1) e
                   using (source, session_id, source_path)";
    compare(
        root.path(),
        &runtime,
        reverse,
        json!([{"session_id": "shared-session"}]),
    );
    let reverse_plan = success(
        command(root.path(), &runtime)
            .arg(format!("explain analyze {reverse}"))
            .output()
            .unwrap(),
    );
    assert!(
        reverse_plan[0]["explain_value"]
            .as_str()
            .unwrap()
            .contains("Dynamic Filters:"),
        "{reverse_plan}"
    );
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
            "select session_id, source_path, count(*) as events from memex.events
             group by session_id, source_path order by session_id",
            json!([
                {"session_id":"other-session","source_path":"/fixture/other.jsonl","events":2},
                {"session_id":"shared-session","source_path":"/fixture/shared.jsonl","events":3}
            ]),
        );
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
