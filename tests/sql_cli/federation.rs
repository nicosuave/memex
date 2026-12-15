#![cfg(unix)]
use super::*;
use std::io::Read;
use std::os::unix::fs::PermissionsExt;

fn read_frame(input: &mut impl Read, limit: usize) -> Option<Value> {
    let mut header = [0; 4];
    if input.read(&mut header[..1]).unwrap() == 0 {
        return None;
    }
    input.read_exact(&mut header[1..]).unwrap();
    let header = u32::from_le_bytes(header);
    let size = (header & 0x7fff_ffff) as usize;
    assert!(size <= limit);
    let mut frame = vec![0; size];
    input.read_exact(&mut frame).unwrap();
    if header & 0x8000_0000 != 0 {
        frame = zstd::bulk::decompress(&frame, limit).unwrap();
    }
    Some(serde_json::from_slice(&frame).unwrap())
}

#[test]
fn one_peer_query_keeps_both_snapshots_across_ingestion() {
    let (root, _) = fixture();
    let paths = Paths::new(Some(root.path().into())).unwrap();
    let catalog = analytics_path(&paths.state);
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    backfill_from_index(&catalog, &index).unwrap();
    let db = rusqlite::Connection::open(&catalog).unwrap();
    db.execute_batch("pragma journal_mode=wal").unwrap();
    // Exercise a compressed response through the raw protocol reader.
    let before = "before".repeat(1024);
    db.execute("update sessions set label=?1", [&before])
        .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_memex"))
        .args(["rpc", "--sql-stream", "--root"])
        .arg(root.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut exchange = |request: Value| {
        let bytes = serde_json::to_vec(&request).unwrap();
        let input = child.stdin.as_mut().unwrap();
        input
            .write_all(&(bytes.len() as u32).to_le_bytes())
            .unwrap();
        input.write_all(&bytes).unwrap();
        read_frame(child.stdout.as_mut().unwrap(), 64 * 1024 * 1024).unwrap()
    };
    let pinned = exchange(json!({"Pin":{"version":2,"pushdown":true}}));
    assert_eq!(pinned["Pinned"]["events"], 5);
    assert_eq!(pinned["Pinned"]["message_origin"], true);
    append_events(root.path(), &[(99, "later", "new body")], None);
    db.execute("update sessions set label='after'", []).unwrap();
    let counts = exchange(
        json!({"Aggregate":{"scope":memex::sql_index::Scope::default(),"fts":null,"groups":["Role"],"measures":[]}}),
    );
    assert_eq!(
        counts["Partials"],
        json!([{"keys":["tool_result"],"rows":2,"values":[]},{"keys":["tool_use"],"rows":2,"values":[]},{"keys":["user"],"rows":1,"values":[]}])
    );
    let sessions = exchange(json!({"Sessions":{"projection":[10],"predicates":[]}}));
    assert_eq!(sessions["Page"]["cells"], json!([before, before]));
    let events = exchange(
        json!({"Events":{"scope":memex::sql_index::Scope::default(),"fts":null,"projection":["Doc"]}}),
    );
    assert_eq!(events["Page"]["cells"].as_array().unwrap().len(), 5);
    let invalid = exchange(json!({"Sessions":{"projection":[99],"predicates":[]}}));
    assert!(
        invalid["Error"]
            .as_str()
            .unwrap()
            .contains("invalid session catalog column")
    );
    drop(child.stdin.take());
    assert!(child.wait().unwrap().success());
}

struct Machines {
    local: tempfile::TempDir,
    peer: tempfile::TempDir,
}

impl Machines {
    fn new() -> Self {
        let (local, _) = fixture();
        let (peer, _) = fixture();
        for (root, repo) in [(&local, "here"), (&peer, "there")] {
            let paths = Paths::new(Some(root.path().into())).unwrap();
            let catalog = analytics_path(&paths.state);
            let index = SearchIndex::open_or_create(&paths.index).unwrap();
            backfill_from_index(&catalog, &index).unwrap();
            rusqlite::Connection::open(catalog)
                .unwrap()
                .execute(
                    "update sessions set repo_project=?1, started_at=-42, label=null",
                    [repo],
                )
                .unwrap();
        }
        let machines = Self { local, peer };
        machines.configure(machines.local.path(), &["local", "mini", "mini"]);
        machines
    }

    fn configure(&self, root: &Path, defaults: &[&str]) {
        std::fs::write(
            root.join("config.toml"),
            format!(
                r#"
[multi_machine]
default = {defaults:?}
timeout_seconds = 3
[[multi_machine.transcript_origins]]
machine = "mini"
path_prefix = "/fixture/"
origin = "import"
[[multi_machine.transcript_origins]]
machine = "mini"
path_prefix = "/fixture/shared."
origin = "old'host"
[[machines]]
id = "mini"
ssh = "fixture-host"
command = "/custom/memex"
"#
            ),
        )
        .unwrap();
        // Only stand in for the transport. Both ends run the built CLI.
        let ssh = root.join("ssh");
        std::fs::write(
            &ssh,
            r#"#!/bin/sh
while [ "$1" != "--" ]; do shift; done
[ "$2" = "fixture-host" ] && [ "$3" = "/custom/memex rpc --sql-stream" ] || exit 112
echo connected >> "$MEMEX_PEER_ROOT/connections"
case "$MEMEX_PEER_MODE" in
    old) exit 2 ;;
    stall) exec sleep 10 ;;
    replies) cat "$MEMEX_PEER_ROOT/replies"; exec cat >/dev/null ;;
    legacy)
        # Capture each short, uncompressed request before sending its reply.
        tee "$MEMEX_PEER_ROOT/requests" | (for frame in pinned page; do
            set -- $(dd bs=1 count=4 2>/dev/null | od -An -tu1)
            [ "$#" -eq 4 ] && [ "$3" = 0 ] && [ "$4" = 0 ] || exit 113
            dd bs=1 count=$(( $1 + 256 * $2 )) >/dev/null 2>&1
            cat "$MEMEX_PEER_ROOT/$frame"
        done)
        exit $? ;;
    trace) tee "$MEMEX_PEER_ROOT/requests" | "$MEMEX_BIN" rpc --sql-stream --root "$MEMEX_PEER_ROOT"; exit $? ;;
esac
exec "$MEMEX_BIN" rpc --sql-stream --root "$MEMEX_PEER_ROOT"
"#,
        )
        .unwrap();
        std::fs::set_permissions(ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn requests(&self) -> Vec<Value> {
        let mut data = std::fs::File::open(self.peer.path().join("requests")).unwrap();
        std::iter::from_fn(|| read_frame(&mut data, memex::machine::MAX_RPC_REQUEST_BYTES))
            .collect()
    }

    fn sql(&self, root: &Path, runtime: &Path) -> Command {
        let mut cmd = command(root, runtime);
        let mut path = vec![root.to_owned()];
        path.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap()));
        cmd.env("PATH", std::env::join_paths(path).unwrap())
            .env("MEMEX_BIN", env!("CARGO_BIN_EXE_memex"))
            .env("MEMEX_PEER_ROOT", self.peer.path());
        cmd
    }
}

#[test]
fn long_keys_and_large_filter_plans_keep_duckdb_residuals() {
    for runtime in runtimes() {
        let machines = Machines::new();
        let root = machines.local.path();
        let long_key = "x".repeat(tantivy::tokenizer::MAX_TOKEN_LEN + 1);
        append_events(machines.peer.path(), &[(99, &long_key, "long key")], None);
        let run = |sql: &str| {
            let file = root.join("query.sql");
            std::fs::write(&file, sql).unwrap();
            success(
                machines
                    .sql(root, &runtime)
                    .env("MEMEX_PEER_MODE", "trace")
                    .args(["--machine", "mini", "--file"])
                    .arg(file)
                    .output()
                    .unwrap(),
            )
        };
        for predicate in [
            format!("event_id = '{long_key}'"),
            format!("event_id in ('absent','{long_key}')"),
        ] {
            assert_eq!(
                run(&format!(
                    "select count(*) n from memex.events where {predicate}"
                )),
                json!([{"n":1}])
            );
            assert_eq!(
                run(&format!(
                    "select doc_id from memex.events where {predicate}"
                )),
                json!([{"doc_id":99}])
            );
        }
        let small = "a".repeat(8192);
        assert_eq!(
            run(&format!(
                "select count(*) n from memex.events where project='{small}'"
            )),
            json!([{"n":0}])
        );
        assert_eq!(
            machines.requests()[1]["Aggregate"]["scope"]["strings"]["Project"],
            json!([small])
        );

        // Each individual key fits the index. The encoded list exceeds the RPC budget.
        let large = (0..100)
            .map(|n| format!("'{n}{}'", "z".repeat(43_000)))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(
            run(&format!(
                "select count(*) n from memex.events where event_id in ('call-a',{large})"
            )),
            json!([{"n":1}])
        );
        assert_eq!(
            run("select doc_id from memex.events where project = repeat('a',4200000)"),
            json!([])
        );
        assert_eq!(
            run("select label from memex.sessions where label = repeat('a',4200000)"),
            json!([])
        );
        let mut nested = "session_id='shared-session'".to_string();
        for i in 0..44 {
            nested = if i % 2 == 0 {
                format!("({nested} and source='codex')")
            } else {
                format!("({nested} or project='absent{i}')")
            };
        }
        assert_eq!(
            run(&format!(
                "select session_id from memex.sessions where {nested}"
            )),
            json!([{"session_id":"shared-session"}])
        );
        assert_eq!(
            run("select sum(length(text)) from memex.events limit 0"),
            json!([])
        );
        assert_eq!(machines.requests().len(), 1);
    }
}

#[test]
fn older_peers_return_null_for_message_origin() {
    for runtime in runtimes() {
        let machines = Machines::new();
        for (name, frame) in [
            (
                "pinned",
                json!({"Pinned":{"version":2,"events":1,"sessions":{"Ok":1},"trigrams":false,"indexed":[]}}),
            ),
            // Older peers only understand the requested text column.
            ("page", json!({"Page":{"next":null,"cells":["old prompt"]}})),
        ] {
            let bytes = serde_json::to_vec(&frame).unwrap();
            let mut reply = (bytes.len() as u32).to_le_bytes().to_vec();
            reply.extend(bytes);
            std::fs::write(machines.peer.path().join(name), reply).unwrap();
        }
        let run = |query: &str| {
            let output = machines
                .sql(machines.local.path(), &runtime)
                .env("MEMEX_PEER_MODE", "legacy")
                .args(["--machine", "mini", query])
                .output()
                .unwrap();
            let rows = success(output);
            assert_eq!(
                machines.requests()[1]["Events"]["projection"],
                json!(["Text"])
            );
            rows
        };
        assert_eq!(
            run("select text, message_origin from memex.events"),
            json!([{"text":"old prompt","message_origin":null}])
        );
        assert_eq!(
            run(
                "select sum(length(message_origin)) as n, sum(length(text)) as chars from memex.events"
            ),
            json!([{"n":null,"chars":"10"}])
        );
        let measures = (0..18)
            .map(|i| format!("sum(length(text)) as n{i}"))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(
            run(&format!("select {measures} from memex.events"))[0]["n17"],
            "10"
        );
    }
}

#[test]
fn malformed_peer_pages_fail_instead_of_truncating_or_repeating() {
    for runtime in runtimes() {
        let machines = Machines::new();
        let pinned = json!({"Pinned":{"version":2,"events":2,"sessions":{"Ok":1},"trigrams":false,"indexed":[]}});
        for (pages, reason) in [
            (
                vec![json!({"next":null, "cells":["a"]})],
                "before the pinned row count",
            ),
            (
                vec![json!({"next":null, "cells":["a","b","c"]})],
                "more rows",
            ),
            (vec![json!({"cells":["a","b"]})], "missing field"),
            (
                vec![json!({"next":1,"cells":["a"]}); 2],
                "invalid SQL scan page",
            ),
        ] {
            let mut replies = Vec::new();
            for frame in std::iter::once(pinned.clone())
                .chain(pages.into_iter().map(|page| json!({"Page":page})))
            {
                let bytes = serde_json::to_vec(&frame).unwrap();
                replies.extend((bytes.len() as u32).to_le_bytes());
                replies.extend(bytes);
            }
            std::fs::write(machines.peer.path().join("replies"), replies).unwrap();
            let output = machines
                .sql(machines.local.path(), &runtime)
                .env("MEMEX_PEER_MODE", "replies")
                .args(["--machine", "mini", "select text from memex.events"])
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !output.status.success() && stderr.contains(reason) && !stderr.contains("INTERNAL"),
                "{stderr}"
            );
        }
    }
}

#[test]
fn damaged_generation_never_creates_or_uses_a_legacy_peer_index() {
    for runtime in runtimes() {
        let machines = Machines::new();
        let index = machines.peer.path().join("index");
        for pointer in ["", "../invalid"] {
            std::fs::write(index.join("CURRENT"), pointer).unwrap();
            let output = machines
                .sql(machines.local.path(), &runtime)
                .arg("select count(*) from memex.events")
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !output.status.success()
                    && output.stdout.is_empty()
                    && stderr.contains("CURRENT")
                    && stderr.contains("mini"),
                "{stderr}"
            );
            if pointer.is_empty() {
                std::fs::remove_file(index.join("meta.json")).unwrap();
            }
            assert!(!index.join("meta.json").exists());
        }
    }
}

#[test]
fn table_qualifiers_and_display_names_have_native_binding_rules() {
    for runtime in runtimes() {
        let machines = Machines::new();
        for target in ["local", "mini"] {
            let run = |query: &str| {
                machines
                    .sql(machines.local.path(), &runtime)
                    .args(["--machine", target, query])
                    .output()
                    .unwrap()
            };
            let qualified = "select memex_events.doc_id as id, memex_search.role, memex_session_catalog.session_id as session
                from memex_events() join memex_search('orchid') using(doc_id)
                join memex_session_catalog() on memex_session_catalog.session_id=memex_events.session_id
                order by id limit 1";
            assert_eq!(
                success(run(qualified)),
                json!([{"id":1,"role":"tool_use","session":"shared-session"}])
            );
            let query = r#"select role as "count_star()", count(*) from memex.events group by role order by "count_star()" limit 1"#;
            assert_eq!(
                success(run(query)),
                json!([{"count_star()":"tool_result","count_star()_1":2}])
            );
            for query in [
                r#"select count(*) from memex.events order by "count_star()""#,
                r#"select min(doc_id) from memex.events order by "min(doc_id)""#,
            ] {
                let output = run(query);
                assert!(
                    !output.status.success()
                        && String::from_utf8_lossy(&output.stderr).contains("Binder Error")
                );
            }
        }
    }
}

#[test]
fn catalog_diagnostics_include_all_missing_machines() {
    for runtime in runtimes() {
        let machines = Machines::new();
        for root in [&machines.local, &machines.peer] {
            std::fs::remove_file(analytics_path(&root.path().join("state"))).unwrap();
        }
        for table in [
            "MEMEX.SESSIONS",
            "Memex.Sessions",
            "memex_session_catalog()",
        ] {
            let output = machines
                .sql(machines.local.path(), &runtime)
                .arg(format!("select * from {table}"))
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !output.status.success()
                    && stderr.contains("local:")
                    && stderr.contains("mini:")
                    && stderr.contains("analytics-backfill"),
                "{stderr}"
            );
        }
    }
}

#[test]
fn sql_includes_enabled_peers_without_an_explicit_default_list() {
    for runtime in runtimes() {
        let machines = Machines::new();
        let root = machines.local.path();
        machines.configure(root, &[]);
        let query =
            "select machine, count(*) as n from memex.events group by machine order by machine";
        let result = machines.sql(root, &runtime).arg(query).output().unwrap();
        assert_eq!(
            success(result),
            json!([{"machine":"local","n":5},{"machine":"mini","n":5}])
        );
    }
}

#[test]
fn global_joins_search_and_aggregates_keep_machine_identity() {
    for runtime in runtimes() {
        let machines = Machines::new();
        let root = machines.local.path();
        let sql = || machines.sql(root, &runtime);
        let count = "select count(*) as n from memex.events";
        assert_eq!(
            success(sql().args(["--machine", "local", count]).output().unwrap()),
            json!([{"n":5}])
        );
        let calls = machines.peer.path().join("connections");
        assert!(!calls.exists());
        let query = "select machine, s.repo_project, min(started_at) as start_ms, count(*) as n
            from memex.events e join memex.sessions s using (machine, source, session_id, source_path)
            where e.role in ('user','tool_use') and s.label is null and s.started_at between -50 and 0
            group by all order by machine";
        assert_eq!(
            success(sql().arg(query).output().unwrap()),
            json!([{"machine":"local","repo_project":"here","start_ms":-42,"n":3},
                   {"machine":"mini","repo_project":"there","start_ms":-42,"n":3}])
        );
        assert_eq!(std::fs::read_to_string(&calls).unwrap(), "connected\n");
        assert_eq!(
            success(
                sql()
                    .arg(
                        "select machine, count(*) as n from memex.events
                      where message_origin = 'model' group by machine order by machine"
                    )
                    .output()
                    .unwrap()
            ),
            json!([{"machine":"local","n":2},{"machine":"mini","n":2}])
        );
        assert_eq!(
            success(
                sql()
                    .arg(
                        "select machine, origin_machine, count(*) as n from memex.sessions
                 group by all order by machine, origin_machine"
                    )
                    .output()
                    .unwrap()
            ),
            json!([{"machine":"local","origin_machine":null,"n":2},
                {"machine":"mini","origin_machine":"import","n":1},
                {"machine":"mini","origin_machine":"old'host","n":1}])
        );
        for pushdown in [true, false] {
            let run = |query: &str| {
                let mut cmd = sql();
                cmd.args([
                    "--machine",
                    "mini",
                    "--machine",
                    "local",
                    "--machine",
                    "mini",
                ]);
                if !pushdown {
                    cmd.arg("--no-pushdown");
                }
                success(cmd.arg(query).output().unwrap())
            };
            assert_eq!(
                run(
                    "select count(*) as n, count(distinct record_id) as unique_rows from memex.events"
                ),
                json!([{"n":10,"unique_rows":5}])
            );
            assert_eq!(
                run(
                    "select machine, text from memex_search('orchid') where ts_ms < 1002 order by machine desc limit 1"
                ),
                json!([{"machine":"mini","text":"orchid search with a long Unicode payload 🦀"}])
            );
            assert_eq!(
                run(
                    "select count(*) as n from memex.events a join memex.events b using (event_id)
                where a.machine='local' and b.machine='mini'"
                ),
                json!([{"n":5}])
            );
            assert_eq!(run("select count(*) as n from memex.sessions
                where (repo_project = 'there' or label is not null) and session_id='shared-session'"), json!([{"n":1}]));
        }
    }
}

#[test]
fn partial_counts_match_row_scans_after_deletes_and_global_limits() {
    for runtime in runtimes() {
        let machines = Machines::new();
        append_events(machines.peer.path(), &[(9, "fresh", "orchid")], Some(1));
        let run = |sql: &str, pushdown: bool| {
            let mut command = machines.sql(machines.local.path(), &runtime);
            if !pushdown {
                command.arg("--no-pushdown");
            }
            success(command.arg(sql).output().unwrap())
        };
        for query in [
            "select count(*), min(ts_ms), max(doc_id), sum(turn_id), sum(length(text)), sum(length(tool)) as tool_chars from memex.events",
            "select sum(length(tool)) as chars, min(ts_ms) as earliest from memex.events where role='user'",
            "select count(*), sum(length(text)), max(doc_id) from memex.events where role='missing'",
            "select sum(distinct ts_ms), avg(ts_ms) from memex.events",
        ] {
            assert_eq!(run(query, true), run(query, false), "{query}");
        }
        for (query, expected) in [
            (
                "select role, count(*) as n from memex.events group by role order by count(*) desc, role limit 2",
                json!([{"role":"tool_result","n":4},{"role":"tool_use","n":3}]),
            ),
            (
                "select machine, source, project, role, count(*) as n from memex.events
              where ts_ms between 1000 and 1003 and role in ('tool_use','user')
              group by all order by machine",
                json!([{"machine":"local","source":"codex","project":"alpha","role":"tool_use","n":2},
                       {"machine":"mini","source":"codex","project":"alpha","role":"tool_use","n":1}]),
            ),
            (
                "select source as role, count(*) n from memex.events where ts_ms < 1005 group by source order by source",
                json!([{"role":"codex","n":9}]),
            ),
            (
                "select role, count(*) from memex_search('orchid') group by 1 order by 1",
                json!([{"role":"tool_result","count_star()":2},{"role":"tool_use","count_star()":1},{"role":"user","count_star()":1}]),
            ),
            (
                "select count(*) n from memex.events where ts_ms < 0",
                json!([{"n":0}]),
            ),
            (
                "select count(*) n from memex.events where project = 'alpha' and project = 'beta'",
                json!([{"n":0}]),
            ),
            (
                "select machine, count(*) n from memex.events where role = 'absent' group by machine",
                json!([]),
            ),
            (
                "select count(*) n from memex.events where role='user' or tool is null",
                json!([{"n":3}]),
            ),
            (
                "select role, count(distinct record_id) as n from memex.events group by role order by role",
                json!([{"role":"tool_result","n":2},{"role":"tool_use","n":2},{"role":"user","n":2}]),
            ),
        ] {
            for pushdown in [true, false] {
                assert_eq!(
                    run(query, pushdown),
                    expected,
                    "{query}, pushdown={pushdown}"
                );
            }
        }
    }
}

#[test]
fn partial_sums_wider_than_u64_fall_back_without_losing_precision() {
    for runtime in runtimes() {
        let machines = Machines::new();
        let high = (1_u64 << 63) + 1;
        append_events(
            machines.peer.path(),
            &[(high, "first", "a"), (high + 1, "second", "b")],
            None,
        );
        let run = |query: &str| {
            success(
                machines
                    .sql(machines.local.path(), &runtime)
                    .env("MEMEX_PEER_MODE", "trace")
                    .arg(query)
                    .output()
                    .unwrap(),
            )
        };
        assert_eq!(
            run("select max(doc_id) as n from memex.events"),
            json!([{"n":high + 1}])
        );
        assert_eq!(machines.requests().len(), 2);
        assert_eq!(
            run("select sum(doc_id) as n from memex.events"),
            json!([{"n":"18446744073709551649"}])
        );
        let frames = machines.requests();
        assert_eq!(frames.len(), 3);
        assert!(frames[1].get("Aggregate").is_some());
        assert!(frames[2].get("Events").is_some());
    }
}

#[test]
fn incomplete_peer_dictionary_reuses_the_pinned_scan_and_preserves_nulls() {
    for runtime in runtimes() {
        let machines = Machines::new();
        let index = SearchIndex::open_or_create(&machines.peer.path().join("index")).unwrap();
        let mut writer = index.writer().unwrap();
        // A legacy segment without a role term cannot be counted from postings.
        let mut doc = tantivy::TantivyDocument::default();
        doc.add_u64(index.fields.doc_id, 99);
        doc.add_text(index.fields.project, "O'Brien");
        writer.add_document(doc).unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();

        let output = machines
            .sql(machines.local.path(), &runtime)
            .env("MEMEX_PEER_MODE", "trace")
            .arg(
                "select role, count(*) n from memex.events group by role order by role nulls first",
            )
            .output()
            .unwrap();
        assert_eq!(
            success(output),
            json!([{"role":null,"n":1},{"role":"tool_result","n":4},
            {"role":"tool_use","n":4},{"role":"user","n":2}])
        );
        let frames = machines.requests();
        assert_eq!(frames.len(), 3);
        assert!(frames[1].get("Aggregate").is_some());
        assert!(frames[2].get("Events").is_some());
        assert_eq!(
            std::fs::read_to_string(machines.peer.path().join("connections")).unwrap(),
            "connected\n"
        );

        let output = machines
            .sql(machines.local.path(), &runtime)
            .arg("select project, count(*) n from memex.events group by project order by project")
            .output()
            .unwrap();
        assert_eq!(
            success(output),
            json!([{"project":"O'Brien","n":1},{"project":"alpha","n":4},{"project":"beta","n":6}])
        );
    }
}

#[test]
fn remote_scans_page_and_send_only_the_needed_columns_and_keys() {
    let libraries = runtimes();
    if libraries.is_empty() {
        return;
    }
    let machines = Machines::new();
    let root = machines.local.path();
    let index = SearchIndex::open_or_create(&machines.peer.path().join("index")).unwrap();
    seed_fixture(&index, 33_000);
    for runtime in libraries {
        let run = |query: &str| {
            success(
                machines
                    .sql(root, &runtime)
                    .env("MEMEX_PEER_MODE", "trace")
                    .args(["--machine", "mini", query])
                    .output()
                    .unwrap(),
            )
        };
        assert_eq!(
            run("select count(*) as n, max(ts_ms) as last_ms from memex.events"),
            json!([{"n":33011, "last_ms":34005}])
        );
        let requests = || machines.requests();
        assert_eq!(
            requests()[1]["Aggregate"]["measures"],
            json!([{"Max":"Ts"}])
        );
        assert_eq!(
            run(
                "select sum(length(text)) as n from memex.events where role = 'tool_use' and ts_ms = 1000"
            ),
            json!([{"n":"86"}])
        );
        let frames = requests();
        assert_eq!(frames.len(), 2);
        assert_eq!(
            frames[1]["Aggregate"]["measures"],
            json!([{"SumLength":"Text"}])
        );
        assert_eq!(
            run("select count(ts_ms) as n, max(ts_ms) as last_ms from memex.events"),
            json!([{"n":33011, "last_ms":34005}])
        );
        assert!(requests().iter().any(|f| f.get("Next").is_some()));
        for (table, n) in [("events", 33011), ("sessions", 2)] {
            assert_eq!(
                run(&format!("select count(*) from memex.{table}")),
                json!([{"count_star()":n}])
            );
            let frames = requests();
            assert_eq!(frames.len(), 1, "{frames:?}");
            assert!(frames[0].get("Pin").is_some());
        }
        assert_eq!(
            run("select count(*) as n from memex.events where session_id='other-session'"),
            json!([{"n":4}])
        );
        let frames = requests();
        assert_eq!(frames.len(), 2);
        assert_eq!(
            frames[1]["Aggregate"]["scope"]["strings"]["Session"],
            json!(["other-session"])
        );
        assert_eq!(
            run(
                "select role, count(*) as n from memex.events where ts_ms < 1004 group by role order by role"
            ),
            json!([{"role":"tool_result","n":4},{"role":"tool_use","n":4}])
        );
        let frames = requests();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[1]["Aggregate"]["groups"], json!(["Role"]));
        assert_eq!(
            frames[1]["Aggregate"]["scope"]["numbers"]["Ts"],
            json!([0, 1003])
        );
        assert_eq!(
            run(
                "select count(*) as n from memex_search('orchid') where role in ('tool_use','tool_result')"
            ),
            json!([{"n":4}])
        );
        assert_eq!(requests()[1]["Aggregate"]["fts"], "orchid");
        assert_eq!(
            run("select count(doc_id) as n from memex.events where session_id='other-session'"),
            json!([{"n":4}])
        );
        let frames = requests();
        let events = &frames[1]["Events"];
        assert_eq!(
            events["scope"]["strings"]["Session"],
            json!(["other-session"])
        );
        assert_eq!(events["projection"].as_array().unwrap().len(), 1);
        assert!(!events["projection"].to_string().contains("Text"));
        assert_eq!(
            run("select machine, started_at from memex.sessions where session_id='other-session'"),
            json!([{"machine":"mini","started_at":-42}])
        );
        let frames = requests();
        assert!(
            frames[1]["Sessions"]["predicates"]
                .to_string()
                .contains("other-session")
        );
        assert!(
            frames[1]["Sessions"]["projection"]
                .as_array()
                .unwrap()
                .len()
                <= 2
        );
    }
}

#[test]
fn remote_only_needs_no_local_index_and_reports_peer_failures() {
    for runtime in runtimes() {
        let machines = Machines::new();
        let root = tempfile::tempdir().unwrap();
        machines.configure(root.path(), &["mini"]);
        let sql = || machines.sql(root.path(), &runtime);
        let count = "select count(*) as n from memex.events";
        assert_eq!(
            success(sql().arg(count).output().unwrap()),
            json!([{"n":5}])
        );
        assert!(!root.path().join("index/CURRENT").exists());
        for (mode, message) in [("old", "upgrade"), ("stall", "timed out")] {
            let output = machines
                .sql(machines.local.path(), &runtime)
                .env("MEMEX_PEER_MODE", mode)
                .arg(count)
                .output()
                .unwrap();
            assert!(!output.status.success() && output.stdout.is_empty());
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("mini") && stderr.contains(message),
                "{stderr}"
            );
        }
        let error = sql()
            .args(["--machine", "unknown", count])
            .output()
            .unwrap();
        assert!(!error.status.success());
        assert!(String::from_utf8_lossy(&error.stderr).contains("unknown machine"));
        let peer_paths = Paths::new(Some(machines.peer.path().into())).unwrap();
        std::fs::remove_file(analytics_path(&peer_paths.state)).unwrap();
        let output = sql()
            .args(["--machine", "mini", "select count(*) from memex.sessions"])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success()
                && stderr.contains("mini")
                && stderr.contains("catalog is missing"),
            "{stderr}"
        );
        assert_eq!(
            success(sql().args(["--machine", "mini", count]).output().unwrap()),
            json!([{"n":5}])
        );
    }
}
