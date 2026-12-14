use memex::analytics::{analytics_path, backfill_from_index};
use memex::config::Paths;
use memex::index::SearchIndex;
use memex::memory::{MemoryDiscoveryOptions, MemoryStore};
use memex::retrieval::canonical_record_id;
use memex::types::{Record, RecordLinks, SourceKind};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::path::Path;
use std::process::{Command, Output};

fn fixture() -> (tempfile::TempDir, Vec<Record>) {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().to_path_buf())).unwrap();
    std::fs::write(
        temp.path().join("config.toml"),
        "auto_index_on_search = false\n",
    )
    .unwrap();
    let records = vec![
        record(1, "αβγδε".into()),
        record(
            2,
            format!("{} late_needle evidence", "padding ".repeat(5000)),
        ),
        record(3, "final outcome".into()),
    ];
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut writer = index.writer().unwrap();
    for record in &records {
        index.add_record(&mut writer, record).unwrap();
    }
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
    (temp, records)
}

fn seed_memory(root: &Path) -> (String, std::path::PathBuf) {
    let paths = Paths::new(Some(root.to_path_buf())).unwrap();
    let projects = root.join("fixture-claude/projects");
    let source = projects.join("-work-retrieval-cli/memory/MEMORY.md");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    let workspace = root.join("work/retrieval-cli");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(
        projects.join("-work-retrieval-cli/session.jsonl"),
        format!(
            "{}\n",
            json!({
                "type": "user",
                "sessionId": "memory-scope-session",
                "timestamp": "2026-09-01T00:00:00Z",
                "cwd": workspace.to_string_lossy(),
                "message": {"role":"user","content":"memory scope"}
            })
        ),
    )
    .unwrap();
    let content = format!(
        "# CLI memory\n\nlate_needle durable memory evidence.\n{}",
        "café 🦀 ".repeat(10_000)
    );
    std::fs::write(&source, &content).unwrap();
    MemoryStore::new(paths.root.join("memory/documents.json"))
        .refresh(&MemoryDiscoveryOptions {
            claude_project_roots: vec![projects],
            codex_homes: vec![],
            enabled_sources: HashSet::from([SourceKind::Claude]),
            exclude_patterns: vec![],
        })
        .unwrap();
    (content, workspace)
}

#[test]
fn memory_cli_search_formats_mixed_discriminators_and_full_reads() {
    let (root, _) = fixture();
    let (expected_document, workspace) = seed_memory(root.path());

    let memories = values(
        root.path(),
        &[
            "search",
            "late_needle memory",
            "--content",
            "memories",
            "--source",
            "claude",
            "--machine",
            "local",
            "--recency-weight",
            "0",
        ],
    );
    assert!(!memories.is_empty());
    let hit = &memories[0];
    assert!(hit["memory_id"].as_str().is_some());
    assert!(hit["content_version"].as_str().is_some());
    assert!(hit["section_ref"].as_str().is_some());
    assert!(hit.get("session_id").is_none());

    let absolute = values(
        root.path(),
        &[
            "search",
            "late_needle",
            "--content",
            "memories",
            "--cwd",
            workspace.to_str().unwrap(),
            "--machine",
            "local",
            "--recency-weight",
            "0",
        ],
    );
    let relative_output = Command::new(env!("CARGO_BIN_EXE_memex"))
        .current_dir(&workspace)
        .args([
            "search",
            "late_needle",
            "--content",
            "memories",
            "--cwd",
            ".",
            "--machine",
            "local",
            "--recency-weight",
            "0",
            "--root",
        ])
        .arg(root.path())
        .output()
        .unwrap();
    assert!(
        relative_output.status.success(),
        "{}",
        String::from_utf8_lossy(&relative_output.stderr)
    );
    let relative = String::from_utf8(relative_output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert!(!absolute.is_empty());
    assert_eq!(relative, absolute);

    for projection in [vec!["--fields", "memory_id,text"], vec!["--full"]] {
        let mut args = vec![
            "search",
            "late_needle memory",
            "--content",
            "memories",
            "--machine",
            "local",
            "--recency-weight",
            "0",
        ];
        args.extend(projection);
        let projected = values(root.path(), &args);
        assert!(
            projected[0]["text"]
                .as_str()
                .is_some_and(|text| text.contains("late_needle durable memory evidence")),
            "{projected:?}"
        );
    }

    let memory_id = hit["memory_id"].as_str().unwrap();
    let content_version = hit["content_version"].as_str().unwrap();
    let full = json_output(
        root.path(),
        &[
            "show",
            "--memory-id",
            memory_id,
            "--content-version",
            content_version,
            "--full",
        ],
    );
    assert_eq!(full["text"], expected_document);
    assert_eq!(full["content"]["truncated"], false);
    assert_eq!(full["next_offset_chars"], Value::Null);

    let toon = run(
        root.path(),
        &[
            "search",
            "late_needle memory",
            "--content",
            "memories",
            "--source",
            "claude",
            "--machine",
            "local",
            "--recency-weight",
            "0",
            "--format",
            "toon",
        ],
    );
    assert!(
        toon.status.success(),
        "{}",
        String::from_utf8_lossy(&toon.stderr)
    );
    let decoded: Value =
        toon_format::decode_default(std::str::from_utf8(&toon.stdout).unwrap()).unwrap();
    assert_eq!(decoded["results"], serde_json::json!(memories));

    let mixed = values(
        root.path(),
        &[
            "search",
            "late_needle",
            "--content",
            "all",
            "--machine",
            "local",
            "--no-update-check",
        ],
    );
    let kinds = mixed
        .iter()
        .filter_map(|value| value["kind"].as_str())
        .collect::<HashSet<_>>();
    assert_eq!(kinds, HashSet::from(["conversation", "memory"]));
}

fn record(id: u64, text: String) -> Record {
    Record {
        source: SourceKind::Codex,
        doc_id: id,
        ts: id * 1000,
        project: "test".into(),
        session_id: "session".into(),
        turn_id: id as u32,
        role: "assistant".into(),
        text,
        tool_name: None,
        tool_input: None,
        tool_output: None,
        links: RecordLinks {
            event_id: Some(format!("event-{id}")),
            ..Default::default()
        },
        source_path: "/tmp/fixture.jsonl".into(),
    }
}

fn run(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_memex"))
        .args(args)
        .arg("--root")
        .arg(root)
        .output()
        .unwrap()
}

fn values(root: &Path, args: &[&str]) -> Vec<Value> {
    let out = run(root, args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn json_output(root: &Path, args: &[&str]) -> Value {
    let out = run(root, args);
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap_or_else(|error| {
        panic!(
            "{args:?} did not emit one JSON value: {error}: {}",
            String::from_utf8_lossy(&out.stdout)
        )
    })
}

#[test]
fn message_origin_survives_index_search_and_bounded_reads() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("memex");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("config.toml"), "auto_index_on_search = false\n").unwrap();
    let inputs = [
        (
            ".claude/projects/demo/claude-test.jsonl",
            json!({
                "type":"attachment","sessionId":"claude-test","uuid":"queued",
                "attachment":{"type":"queued_command","prompt":"origincheck peer","origin":{"kind":"peer"}}
            }),
        ),
        (
            ".codex/sessions/rollout-2026-10-01T10-00-00-01a0d14f-ec4f-7ec1-abae-b9c7d4951878.jsonl",
            json!({
                "type":"response_item","payload":{"type":"message","role":"user","content":[
                    {"type":"input_text","text":"<earlier_conversation>origincheck history</earlier_conversation>"},
                    {"type":"input_text","text":"origincheck question"}
                ]}
            }),
        ),
        (
            ".gemini/antigravity-cli/brain/agy-test/.system_generated/logs/transcript_full.jsonl",
            json!({
                "type":"USER_INPUT","status":"DONE","source":"USER_EXPLICIT","step_index":0,
                "content":"<USER_REQUEST><codex-instructions>origincheck instructions</codex-instructions>origincheck prompt</USER_REQUEST>"
            }),
        ),
    ];
    for (path, input) in inputs {
        let path = home.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, format!("{input}\n")).unwrap();
    }
    let output = Command::new(env!("CARGO_BIN_EXE_memex"))
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .args([
            "--no-update-check",
            "index",
            "--no-embeddings",
            "--only-source",
            "claude",
            "--only-source",
            "codex",
            "--only-source",
            "antigravity",
            "--root",
        ])
        .arg(&root)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let search = ["search", "origincheck", "--machine", "local"];
    let hits = values(&root, &search);
    assert_eq!(hits.len(), 5, "{hits:?}");
    let full = values(&root, &[&search[..], &["--full"]].concat());
    for (source, role, origin, text) in [
        ("claude", "user", "agent", "origincheck peer"),
        ("codex", "user", "human", "origincheck question"),
        (
            "codex",
            "system",
            "injected",
            "<earlier_conversation>origincheck history</earlier_conversation>",
        ),
        ("antigravity", "user", "human", "origincheck prompt"),
        (
            "antigravity",
            "system",
            "injected",
            "<codex-instructions>origincheck instructions</codex-instructions>",
        ),
    ] {
        let hit = hits
            .iter()
            .find(|h| h["source"] == source && h["role"] == role)
            .unwrap();
        assert_eq!(hit["message_origin"], origin);
        let id = hit["record_id"].as_str().unwrap();
        let complete = full.iter().find(|h| h["record_id"] == id).unwrap();
        assert_eq!(complete["message_origin"], origin);
        assert_eq!(complete["text"], text);
        let show = json_output(&root, &["show", "--record-id", id, "--max-chars", "1"]);
        assert_eq!(show["record"]["message_origin"], origin);
        assert_eq!(show["content"]["truncated"], true);
    }
    let fields = values(
        &root,
        &[
            &search[..],
            &[
                "--role",
                "user",
                "--source",
                "claude",
                "--fields",
                "message_origin",
            ],
        ]
        .concat(),
    );
    assert_eq!(fields, [json!({"message_origin":"agent"})]);
}

#[test]
fn search_defaults_to_compact_match_centered_references_and_full_is_explicit() {
    let (root, records) = fixture();
    let hits = values(
        root.path(),
        &["search", "late_needle", "--machine", "local"],
    );
    assert_eq!(hits.len(), 1);
    let hit = &hits[0];
    assert!(hit.get("text").is_none());
    assert!(hit.get("message_origin").is_none());
    assert!(hit["snippet"].as_str().unwrap().contains("late_needle"));
    assert!(hit["snippet"].as_str().unwrap().chars().count() <= 400);
    assert_eq!(hit["machine"], "local");
    assert_eq!(hit["record_id"], canonical_record_id(&records[1]));
    assert_eq!(hit["session_id"], "session");
    assert_eq!(hit["source_path"], "/tmp/fixture.jsonl");
    assert!(serde_json::to_string(hit).unwrap().len() < 2000);
    let full = values(
        root.path(),
        &["search", "late_needle", "--machine", "local", "--full"],
    );
    assert_eq!(full[0]["text"], records[1].text);
    let projected = values(
        root.path(),
        &[
            "search",
            "late_needle",
            "--machine",
            "local",
            "--fields",
            "text,doc_id",
        ],
    );
    assert_eq!(projected[0].as_object().unwrap().len(), 2);
    let text = projected[0]["text"].as_str().unwrap();
    assert!(
        text.chars().count() <= memex::machine::SEARCH_TEXT_BUDGET + 2,
        "{}",
        text.chars().count()
    );
    assert!(records[1].text.chars().count() > memex::machine::SEARCH_TEXT_BUDGET);
    assert!(
        text.starts_with('…') && text.contains("late_needle"),
        "{text}"
    );
}

#[test]
fn stable_record_reads_continue_without_losing_unicode() {
    let (root, records) = fixture();
    let id = canonical_record_id(&records[0]);
    let first = values(
        root.path(),
        &["show", "--record-id", &id, "--max-chars", "2"],
    );
    assert_eq!(first[0]["record"]["text"], "αβ");
    assert_eq!(first[0]["content"]["returned_chars"], 2);
    assert_eq!(first[0]["content"]["continuations"][0]["offset_chars"], 2);
    let second = values(
        root.path(),
        &[
            "show",
            "--record-id",
            &id,
            "--field",
            "text",
            "--offset-chars",
            "2",
            "--max-chars",
            "3",
        ],
    );
    assert_eq!(second[0]["record"]["text"], "γδε");
    assert_eq!(second[0]["content"]["truncated"], false);
    let full = values(root.path(), &["show", "2", "--full"]);
    assert_eq!(full[0]["record"]["text"], records[1].text);
    let default = values(root.path(), &["show", "2"]);
    assert_eq!(
        default[0]["record"]["text"]
            .as_str()
            .unwrap()
            .chars()
            .count(),
        16_000
    );
    assert_eq!(default[0]["content"]["truncated"], true);
    assert!(
        !run(root.path(), &["show", "1", "--max-chars", "0"])
            .status
            .success()
    );
    assert!(
        !run(
            root.path(),
            &["show", "1", "--field", "text", "--offset-chars", "6"]
        )
        .status
        .success()
    );
}

#[test]
fn session_and_context_page_metadata_preserve_unread_records() {
    let (root, _) = fixture();
    let session = values(root.path(), &["session", "session", "--max-chars", "5"]);
    assert_eq!(session.len(), 2);
    assert_eq!(session[0]["record"]["doc_id"], 1);
    assert_eq!(session[1]["type"], "page");
    assert_eq!(session[1]["next_offset"], 1);
    let next = values(
        root.path(),
        &["session", "session", "--offset", "1", "--max-chars", "4"],
    );
    assert_eq!(next[0]["record"]["doc_id"], 2);
    assert_eq!(next[0]["content"]["continuations"][0]["offset_chars"], 4);
    assert_eq!(next[1]["next_offset"], 2);
    let context = values(
        root.path(),
        &[
            "context",
            "--doc-id",
            "2",
            "--machine",
            "local",
            "--max-chars",
            "5",
        ],
    );
    assert_eq!(context[0]["records"].as_array().unwrap().len(), 1);
    assert_eq!(context[0]["records"][0]["record"]["doc_id"], 2);
    assert_eq!(context[0]["order"], "anchor_first");
    assert_eq!(context[0]["next_offset"], 1);
    assert_eq!(context[0]["total"], 3);
    let next = values(root.path(), &["context", "--doc-id", "2", "--offset", "2"]);
    assert_eq!(next[0]["records"][0]["record"]["doc_id"], 3);
    assert!(next[0]["next_offset"].is_null());
    let full = values(root.path(), &["session", "session", "--full"]);
    assert_eq!(full.len(), 3);
    assert!(full.iter().all(|item| item.get("type").is_none()));
}

#[test]
fn hydrate_applies_one_budget_in_input_order_and_preserves_continuation() {
    let (root, _) = fixture();
    let request = root.path().join("requests.jsonl");
    std::fs::write(&request, "{\"session_id\":\"session\",\"offset\":0,\"limit\":3}\n{\"session_id\":\"session\",\"offset\":2,\"limit\":1}\n").unwrap();
    let out = values(
        root.path(),
        &[
            "session",
            "batch",
            request.to_str().unwrap(),
            "--max-chars",
            "7",
        ],
    );
    assert_eq!(out.len(), 2);
    assert_eq!(out[0]["records"].as_array().unwrap().len(), 2);
    assert_eq!(out[0]["records"][1]["text"], "pa");
    assert_eq!(out[0]["next_offset"], 2);
    assert_eq!(out[1]["records"], serde_json::json!([]));
    assert_eq!(out[1]["next_offset"], 2);

    let legacy = values(
        root.path(),
        &["hydrate", request.to_str().unwrap(), "--max-chars", "7"],
    );
    assert_eq!(legacy, out);
}

#[test]
fn cli_rejects_conflicting_or_ambiguous_read_options() {
    let (root, _) = fixture();
    for args in [
        vec!["show", "1", "--record-id", "rid1_other"],
        vec!["show", "1", "--full", "--max-chars", "2"],
        vec!["search", "needle", "--full", "--fields", "text"],
    ] {
        assert!(
            !run(root.path(), &args).status.success(),
            "accepted {args:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn remote_context_and_stable_reads_use_the_originating_machine() {
    use std::os::unix::fs::PermissionsExt;
    let (remote, records) = fixture();
    let local = tempfile::tempdir().unwrap();
    let fake_bin = tempfile::tempdir().unwrap();
    let binary = env!("CARGO_BIN_EXE_memex");
    let command = binary.replace('\\', "\\\\").replace('"', "\\\"");
    std::fs::write(
        local.path().join("config.toml"),
        format!(
            r#"auto_index_on_search = false
[multi_machine]
timeout_seconds = 10
[[machines]]
id = "remote"
command = "{command}"
[machines.control]
type = "ssh"
host = "fixture-host"
[machines.index]
type = "remote"
"#
        ),
    )
    .unwrap();
    let ssh = fake_bin.path().join("ssh");
    std::fs::write(
        &ssh,
        r#"#!/bin/sh
for argument in "$@"; do
  remote_command="$argument"
done
exec sh -c "$remote_command --root \"$MEMEX_TEST_REMOTE_ROOT\""
"#,
    )
    .unwrap();
    std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
    let inherited = std::env::var_os("PATH").unwrap_or_default();
    let mut paths = vec![fake_bin.path().to_path_buf()];
    paths.extend(std::env::split_paths(&inherited));
    let path = std::env::join_paths(paths).unwrap();
    let id = canonical_record_id(&records[1]);
    for args in [
        vec![
            "context",
            "--record-id",
            &id,
            "--before",
            "0",
            "--after",
            "0",
        ],
        vec!["show", "--record-id", &id],
        vec!["show", "2"],
    ] {
        let output = Command::new(binary)
            .args(&args)
            .args(["--machine", "remote", "--max-chars", "4", "--root"])
            .arg(local.path())
            .env("PATH", &path)
            .env("MEMEX_TEST_REMOTE_ROOT", remote.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["machine"], "remote");
        let item = if args[0] == "context" {
            &value["records"][0]
        } else {
            &value
        };
        assert_eq!(item["record_id"], id);
        assert_eq!(item["record"]["text"], "padd");
        assert_eq!(item["content"]["truncated"], true);
    }
}

#[test]
fn tool_payload_continuations_can_be_used_directly_as_field_selectors() {
    let (root, _) = fixture();
    let paths = Paths::new(Some(root.path().to_path_buf())).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut tool = record(4, "abc".into());
    tool.tool_input = Some("λμν".into());
    tool.tool_output = Some("result".into());
    let mut writer = index.writer().unwrap();
    index.add_record(&mut writer, &tool).unwrap();
    writer.commit().unwrap();
    drop(writer);
    let page = values(root.path(), &["show", "4", "--max-chars", "4"]);
    assert_eq!(page[0]["record"]["text"], "abc");
    assert_eq!(page[0]["record"]["tool_input"], "λ");
    let next = &page[0]["content"]["continuations"][0];
    let offset = next["offset_chars"].to_string();
    let second = values(
        root.path(),
        &[
            "show",
            "4",
            "--field",
            next["field"].as_str().unwrap(),
            "--offset-chars",
            &offset,
        ],
    );
    assert_eq!(second[0]["record"]["tool_input"], "μν");
    assert_eq!(second[0]["content"]["truncated"], false);
}

#[test]
fn rpc_serializes_bounded_bodies_before_transport() {
    use std::io::Write;
    use std::process::Stdio;
    let (root, records) = fixture();
    let selector = serde_json::to_value(memex::retrieval::ContextSelector::doc_id(2)).unwrap();
    for request in [
        serde_json::json!({"op":"read_record","selector":selector,"field":"text","offset_chars":0,"max_chars":4}),
        serde_json::json!({"op":"read_context","selector":selector,"options":{"before":1,"after":1,"expand_interactions":false},"offset":0,"max_chars":4}),
        serde_json::json!({"op":"read_session_pages","requests":[{"session_id":"session","source_path":"","offset":1,"limit":2}],"max_chars":4}),
    ] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_memex"))
            .args(["rpc", "--root"])
            .arg(root.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(
                serde_json::to_string(&serde_json::json!({"protocol":1,"request":request}))
                    .unwrap()
                    .as_bytes(),
            )
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            out.stdout.len() < 3000,
            "bounded response included a large body"
        );
        let value: Value = serde_json::from_slice(&out.stdout).unwrap();
        let payload = &value["response"];
        let item = match payload["kind"].as_str().unwrap() {
            "bounded_record" => &payload["record"],
            "bounded_context" => &payload["context"]["records"][0],
            "bounded_session_pages" => &payload["pages"][0]["records"][0],
            other => panic!("unexpected {other}: {payload}"),
        };
        assert_eq!(item["record_id"], canonical_record_id(&records[1]));
        assert_eq!(item["record"]["text"], "padd");
        assert_eq!(item["content"]["continuations"][0]["offset_chars"], 4);
    }
}

#[test]
fn search_toon_preserves_json_values_for_all_projections() {
    let (root, _) = fixture();
    for projection in [
        vec![],
        vec!["--full"],
        vec!["--fields", "doc_id,record_id,snippet"],
    ] {
        let mut args = vec!["search", "late_needle OR outcome", "--machine", "local"];
        args.extend(projection);
        let expected = values(root.path(), &args);
        args.extend(["--format", "toon"]);
        let out = run(root.path(), &args);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let decoded: Value =
            toon_format::decode_default(std::str::from_utf8(&out.stdout).unwrap()).unwrap();
        assert_eq!(decoded["results"], serde_json::json!(expected));
    }
    let empty = run(
        root.path(),
        &[
            "search",
            "nonexistentterm",
            "--machine",
            "local",
            "--format",
            "toon",
        ],
    );
    assert!(empty.status.success());
    let decoded: Value =
        toon_format::decode_default(std::str::from_utf8(&empty.stdout).unwrap()).unwrap();
    assert_eq!(decoded, serde_json::json!({"results": []}));
}

#[test]
fn search_formats_preserve_escaping_large_ids_and_existing_flags() {
    let (root, _) = fixture();
    let paths = Paths::new(Some(root.path().to_path_buf())).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut writer = index.writer().unwrap();
    let mut special = record(
        4,
        "specialneedle: \"quoted\", slash\\ and\nnew line 界".into(),
    );
    special.doc_id = u64::MAX;
    special.tool_output = Some("true,null,123\n[brackets]".into());
    index.add_record(&mut writer, &special).unwrap();
    writer.commit().unwrap();
    let base = ["search", "specialneedle", "--machine", "local", "--full"];
    let expected = values(root.path(), &base);
    for flag in [
        vec!["--format", "jsonl"],
        vec!["--format", "json"],
        vec!["--json-array"],
        vec!["--format", "toon"],
    ] {
        let mut args = base.to_vec();
        args.extend(&flag);
        let out = run(root.path(), &args);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = std::str::from_utf8(&out.stdout).unwrap();
        let actual: Value = match flag.as_slice() {
            ["--format", "toon"] => {
                toon_format::decode_default::<Value>(text).unwrap()["results"].clone()
            }
            ["--format", "jsonl"] => {
                serde_json::json!([serde_json::from_str::<Value>(text).unwrap()])
            }
            _ => serde_json::from_str(text).unwrap(),
        };
        assert_eq!(actual, serde_json::json!(expected));
    }
    assert!(
        run(root.path(), &["search", "specialneedle", "-v"])
            .status
            .success()
    );
    for extra in ["--json-array", "--verbose"] {
        assert!(
            !run(
                root.path(),
                &["search", "specialneedle", "--format", "toon", extra]
            )
            .status
            .success()
        );
    }
    assert!(
        !run(
            root.path(),
            &["search", "specialneedle", "--format", "invalid"]
        )
        .status
        .success()
    );
}

#[test]
fn canonical_search_options_match_their_legacy_equivalents() {
    let (root, _) = fixture();
    let base = ["search", "late_needle", "--machine", "local"];
    let lexical = values(root.path(), &base);

    let mut explicit_lexical = base.to_vec();
    explicit_lexical.extend(["--mode", "lexical"]);
    assert_eq!(values(root.path(), &explicit_lexical), lexical);

    let mut json = base.to_vec();
    json.extend(["--format", "json"]);
    let mut legacy_json = base.to_vec();
    legacy_json.push("--json-array");
    assert_eq!(
        json_output(root.path(), &json),
        json_output(root.path(), &legacy_json)
    );

    let mut pretty = json.clone();
    pretty.push("--pretty");
    let pretty_out = run(root.path(), &pretty);
    assert!(pretty_out.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&pretty_out.stdout).unwrap(),
        json_output(root.path(), &json)
    );
    assert!(
        String::from_utf8(pretty_out.stdout)
            .unwrap()
            .contains("\n  {")
    );

    let mut invalid_pretty = base.to_vec();
    invalid_pretty.push("--pretty");
    assert!(!run(root.path(), &invalid_pretty).status.success());
    let mut explicit_invalid_pretty = base.to_vec();
    explicit_invalid_pretty.extend(["--format", "jsonl", "--pretty"]);
    assert!(!run(root.path(), &explicit_invalid_pretty).status.success());

    let mut canonical_text = base.to_vec();
    canonical_text.extend(["--format", "text"]);
    let mut legacy_text = base.to_vec();
    legacy_text.push("-v");
    assert_eq!(
        run(root.path(), &canonical_text).stdout,
        run(root.path(), &legacy_text).stdout
    );
}

#[test]
fn bounded_record_and_context_formats_preserve_the_same_json_value() {
    let (root, records) = fixture();
    let id = canonical_record_id(&records[1]);
    for base in [
        vec!["show", "--record-id", &id, "--max-chars", "4"],
        vec![
            "context",
            "--record-id",
            &id,
            "--before",
            "0",
            "--after",
            "0",
            "--max-chars",
            "4",
        ],
    ] {
        let expected = json_output(root.path(), &base);

        let mut jsonl = base.clone();
        jsonl.extend(["--format", "jsonl"]);
        assert_eq!(json_output(root.path(), &jsonl), expected);

        let mut json = base.clone();
        json.extend(["--format", "json"]);
        assert_eq!(json_output(root.path(), &json), expected);

        let mut pretty = base.clone();
        pretty.push("--pretty");
        let pretty_out = run(root.path(), &pretty);
        assert!(pretty_out.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&pretty_out.stdout).unwrap(),
            expected
        );
        assert!(
            String::from_utf8(pretty_out.stdout)
                .unwrap()
                .contains("\n  \"")
        );

        let mut legacy_pretty = base.clone();
        legacy_pretty.push("-v");
        assert_eq!(
            json_output(root.path(), &legacy_pretty),
            json_output(root.path(), &pretty)
        );

        let mut text = base;
        text.extend(["--format", "text"]);
        let text_out = run(root.path(), &text);
        assert!(
            text_out.status.success(),
            "{}",
            String::from_utf8_lossy(&text_out.stderr)
        );
        assert!(!text_out.stdout.is_empty());
        assert!(serde_json::from_slice::<Value>(&text_out.stdout).is_err());
        let rendered = String::from_utf8(text_out.stdout).unwrap();
        assert!(rendered.contains("session"));
        assert!(rendered.contains("padd"));
    }
}

#[test]
fn session_json_wraps_the_jsonl_entries_including_the_page_marker() {
    let (root, _) = fixture();
    let base = ["session", "session", "--max-chars", "5"];
    let expected = values(root.path(), &base);
    assert_eq!(expected.len(), 2);
    assert_eq!(expected[1]["type"], "page");

    let mut explicit_jsonl = base.to_vec();
    explicit_jsonl.extend(["--format", "jsonl"]);
    assert_eq!(values(root.path(), &explicit_jsonl), expected);

    let mut json = base.to_vec();
    json.extend(["--format", "json"]);
    assert_eq!(json_output(root.path(), &json), serde_json::json!(expected));

    let mut pretty = json.clone();
    pretty.push("--pretty");
    let pretty_out = run(root.path(), &pretty);
    assert!(pretty_out.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&pretty_out.stdout).unwrap(),
        serde_json::json!(expected)
    );

    let mut invalid_pretty = base.to_vec();
    invalid_pretty.push("--pretty");
    assert!(!run(root.path(), &invalid_pretty).status.success());
    let mut explicit_invalid_pretty = base.to_vec();
    explicit_invalid_pretty.extend(["--format", "jsonl", "--pretty"]);
    assert!(!run(root.path(), &explicit_invalid_pretty).status.success());

    let mut text = base.to_vec();
    text.extend(["--format", "text"]);
    let mut legacy_text = base.to_vec();
    legacy_text.push("-v");
    assert_eq!(
        run(root.path(), &text).stdout,
        run(root.path(), &legacy_text).stdout
    );
}

#[test]
fn session_batch_json_wraps_the_same_pages_as_jsonl() {
    let (root, _) = fixture();
    let request = root.path().join("requests.jsonl");
    std::fs::write(
        &request,
        "{\"session_id\":\"session\",\"offset\":0,\"limit\":1}\n{\"session_id\":\"session\",\"offset\":2,\"limit\":1}\n",
    )
    .unwrap();
    let input = request.to_str().unwrap();
    let base = ["session", "batch", input, "--max-chars", "7"];
    let expected = values(root.path(), &base);
    assert_eq!(expected.len(), 2);

    let mut json = base.to_vec();
    json.extend(["--format", "json"]);
    assert_eq!(json_output(root.path(), &json), serde_json::json!(expected));

    let mut pretty = json;
    pretty.push("--pretty");
    assert_eq!(
        json_output(root.path(), &pretty),
        serde_json::json!(expected)
    );

    let mut invalid_pretty = base.to_vec();
    invalid_pretty.push("--pretty");
    assert!(!run(root.path(), &invalid_pretty).status.success());

    let mut text = base.to_vec();
    text.extend(["--format", "text"]);
    let text_out = run(root.path(), &text);
    assert!(text_out.status.success());
    assert!(serde_json::from_slice::<Value>(&text_out.stdout).is_err());
    let rendered = String::from_utf8(text_out.stdout).unwrap();
    assert!(rendered.contains("session"));
}

#[test]
fn sessions_json_wraps_the_same_entries_as_jsonl() {
    let (root, _) = fixture();
    let paths = Paths::new(Some(root.path().to_path_buf())).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    backfill_from_index(analytics_path(&paths.state), &index).unwrap();

    let base = ["sessions", "--limit", "5"];
    let expected = values(root.path(), &base);
    assert_eq!(expected.len(), 1);
    assert_eq!(expected[0]["session_id"], "session");

    let mut json = base.to_vec();
    json.extend(["--format", "json"]);
    assert_eq!(json_output(root.path(), &json), serde_json::json!(expected));

    let mut legacy_json = base.to_vec();
    legacy_json.push("--json-array");
    assert_eq!(
        json_output(root.path(), &legacy_json),
        serde_json::json!(expected)
    );

    let mut pretty = json;
    pretty.push("--pretty");
    assert_eq!(
        json_output(root.path(), &pretty),
        serde_json::json!(expected)
    );

    let mut invalid_pretty = base.to_vec();
    invalid_pretty.push("--pretty");
    assert!(!run(root.path(), &invalid_pretty).status.success());

    let mut text = base.to_vec();
    text.extend(["--format", "text"]);
    let text_out = run(root.path(), &text);
    assert!(text_out.status.success());
    assert!(serde_json::from_slice::<Value>(&text_out.stdout).is_err());
    let rendered = String::from_utf8(text_out.stdout).unwrap();
    assert!(rendered.contains("session"));
    assert!(rendered.contains("test"));
}

#[test]
fn search_role_accepts_a_set_by_comma_or_repetition() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().to_path_buf())).unwrap();
    std::fs::write(
        temp.path().join("config.toml"),
        "auto_index_on_search = false\n",
    )
    .unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut writer = index.writer().unwrap();
    for (id, role) in [
        (1, "user"),
        (2, "assistant"),
        (3, "tool_use"),
        (4, "tool_result"),
    ] {
        let mut record = record(id, "shared rolefilter needle".into());
        record.role = role.into();
        index.add_record(&mut writer, &record).unwrap();
    }
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();

    let roles = |args: &[&str]| {
        let mut search = vec!["search", "rolefilter", "--machine", "local"];
        search.extend_from_slice(args);
        let mut roles = values(temp.path(), &search)
            .into_iter()
            .map(|hit| hit["role"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        roles.sort();
        roles
    };
    assert_eq!(roles(&["--role", "user,assistant"]), ["assistant", "user"]);
    assert_eq!(
        roles(&["--role", "user", "--role", "tool_result"]),
        ["tool_result", "user"]
    );
    assert_eq!(roles(&["--role", "tool_use"]), ["tool_use"]);
    assert_eq!(roles(&[]), ["assistant", "tool_result", "tool_use", "user"]);
}
