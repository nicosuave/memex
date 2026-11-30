//! Synthetic browser responses exercise the same CLI/native host and index as Chrome.
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Output, Stdio};

const ORIGIN: &str = "chrome-extension://amfpllaajndgonlahakamfickihmpfbp/";

fn command(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_memex"));
    command.args(["--no-update-check", "--non-interactive"]);
    // Only the two browser sources are indexed by browser-history. Reads use
    // auto_index_on_search=false, so these fixtures never discover real histories.
    let _ = root;
    command
}
fn run(root: &Path, args: &[&str]) -> Output {
    command(root)
        .args(args)
        .arg("--root")
        .arg(root)
        .output()
        .unwrap()
}
fn stdout(root: &Path, args: &[&str]) -> String {
    let result = run(root, args);
    assert!(
        result.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap()
}
fn setup() -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("config.toml"),
        "auto_index_on_search = false\nembeddings = false\n",
    )
    .unwrap();
    root
}
fn chatgpt(answer: &str, leaf: &str, updated: i64) -> Value {
    json!({"conversation_id":"shared-id","title":"Orbital itinerary","create_time":1793400000,"update_time":updated,"is_archived":true,"current_node":leaf,"mapping":{
        "root":{"parent":null,"message":null},
        "u":{"parent":"root","message":{"id":"user-1","author":{"role":"user"},"create_time":1793400000,"content":{"content_type":"text","parts":["Visit the heliosphere"]}}},
        "a":{"parent":"u","message":{"id":"assistant-1","author":{"role":"assistant"},"create_time":1793400001,"content":{"content_type":"text","parts":[answer]},"metadata":{"model_slug":"fixture-model"}}},
        "old":{"parent":"u","message":{"id":"old-branch","author":{"role":"assistant"},"content":{"content_type":"text","parts":["Unselected quasarbranch"]}}}
    }})
}
fn claude() -> Value {
    json!({"uuid":"shared-id","name":"Telescope notes","created_at":"2026-11-01T10:00:00Z","updated_at":"2026-11-01T10:01:00Z","is_archived":true,"current_leaf_message_uuid":"a","chat_messages":[
        {"uuid":"u","parent_message_uuid":"00000000-0000-4000-8000-000000000000","sender":"human","created_at":"2026-11-01T10:00:00Z","content":[{"type":"text","text":"Chart a nebula"}]},
        {"uuid":"a","parent_message_uuid":"u","sender":"assistant","created_at":"2026-11-01T10:01:00Z","content":[{"type":"text","text":"The nebula is violet"},{"type":"thinking","thinking":"Private fixture reasoning"},{"type":"tool_use","id":"call","name":"lookup","input":{"target":"nebula"}},{"type":"tool_result","tool_use_id":"call","content":[{"type":"text","text":"Found violet nebula"}]}]},
        {"uuid":"old","parent_message_uuid":"u","sender":"assistant","content":[{"type":"text","text":"Unselected claudealtbranch"}]}
    ]})
}
fn import(root: &Path, provider: &str, value: &Value) -> Value {
    let mut child = host(root);
    let id = value
        .get("conversation_id")
        .or_else(|| value.get("uuid"))
        .unwrap();
    let result = send(
        &mut child,
        json!({"type":"conversation","provider":provider,"id":id,"updated_at":null,"leaf":null,"organization_id":null,"conversation":value}),
    );
    if result["ok"] == true {
        assert_eq!(
            send(&mut child, json!({"type":"finish","provider":provider}))["ok"],
            true
        );
    }
    finish_host(child);
    result
}
fn send(child: &mut std::process::Child, value: Value) -> Value {
    let bytes = serde_json::to_vec(&value).unwrap();
    let writer = child.stdin.as_mut().unwrap();
    writer
        .write_all(&(bytes.len() as u32).to_ne_bytes())
        .unwrap();
    writer.write_all(&bytes).unwrap();
    writer.flush().unwrap();
    let reader = child.stdout.as_mut().unwrap();
    let mut size = [0; 4];
    reader.read_exact(&mut size).unwrap();
    let mut bytes = vec![0; u32::from_ne_bytes(size) as usize];
    reader.read_exact(&mut bytes).unwrap();
    serde_json::from_slice(&bytes).unwrap()
}
fn host(root: &Path) -> std::process::Child {
    command(root)
        .args(["browser-history", "host", "--root"])
        .arg(root)
        .arg(ORIGIN)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}
fn finish_host(mut child: std::process::Child) {
    drop(child.stdin.take());
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn browser_native_import_search_read_update_failure_and_rebuild() {
    let root = setup();
    let root = root.path();
    assert_eq!(
        import(
            root,
            "chatgpt",
            &chatgpt("Bright heliosphere", "a", 1793400002)
        )["ok"],
        true
    );
    assert_eq!(import(root, "claude-ai", &claude())["ok"], true);
    let hits = stdout(
        root,
        &[
            "search",
            "heliosphere",
            "--source",
            "chatgpt",
            "--mode",
            "lexical",
            "--machine",
            "local",
        ],
    );
    assert!(hits.contains("chatgpt:shared-id"), "{hits}");
    assert!(!hits.contains("claude-ai:shared-id"));
    let share = run(root, &["share", "chatgpt:shared-id"]);
    assert!(!share.status.success());
    assert!(String::from_utf8_lossy(&share.stderr).contains("sharing browser-history snapshots"));
    let sessions = stdout(
        root,
        &["sessions", "--format", "json", "--machine", "local"],
    );
    assert!(
        sessions.contains("chatgpt:shared-id") && sessions.contains("claude-ai:shared-id"),
        "{sessions}"
    );
    let content = stdout(
        root,
        &[
            "session",
            "claude-ai:shared-id",
            "--machine",
            "local",
            "--full",
        ],
    );
    assert!(content.contains("violet"), "{content}");
    assert!(!content.contains("Private fixture reasoning") && !content.contains("claudealtbranch"));
    let old_branch = stdout(
        root,
        &[
            "search",
            "quasarbranch",
            "--mode",
            "lexical",
            "--machine",
            "local",
        ],
    );
    assert!(!old_branch.contains("old-branch"));

    // An invalid/cyclic replacement cannot erase the currently readable copy.
    let mut broken = chatgpt("Lost answer", "a", 1793400003);
    broken["mapping"]["u"]["parent"] = json!("a");
    assert_eq!(import(root, "chatgpt", &broken)["ok"], false);
    assert!(
        stdout(
            root,
            &[
                "session",
                "chatgpt:shared-id",
                "--full",
                "--machine",
                "local"
            ]
        )
        .contains("Bright heliosphere")
    );

    // A shorter selected branch replaces the old branch, including on rebuild.
    let changed = chatgpt("Replaced heliosphere", "u", 1793400004);
    assert_eq!(import(root, "chatgpt", &changed)["ok"], true);
    let content = stdout(
        root,
        &[
            "session",
            "chatgpt:shared-id",
            "--full",
            "--machine",
            "local",
        ],
    );
    assert!(
        content.contains("Visit the heliosphere") && !content.contains("Bright heliosphere"),
        "{content}"
    );
    stdout(
        root,
        &[
            "index",
            "rebuild",
            "--only-source",
            "chatgpt",
            "--only-source",
            "claude-ai",
            "--no-embeddings",
        ],
    );
    let content = stdout(
        root,
        &[
            "session",
            "claude-ai:shared-id",
            "--full",
            "--machine",
            "local",
        ],
    );
    assert!(content.contains("violet"));
    assert!(
        stdout(
            root,
            &[
                "search",
                "Orbital",
                "--source",
                "chatgpt",
                "--mode",
                "lexical",
                "--machine",
                "local"
            ]
        )
        .contains("chatgpt:shared-id")
    );
}

#[test]
fn native_protocol_freshness_failure_retry_and_interrupted_finish() {
    let root = setup();
    let root = root.path();
    let check = json!({"type":"check","provider":"chatgpt","id":"shared-id","updated_at":"1793400002","leaf":null,"organization_id":null});
    let detail = json!({"type":"conversation","provider":"chatgpt","id":"shared-id","updated_at":"1793400002","leaf":null,"organization_id":null,"conversation":chatgpt("Native heliosphere", "a",1793400002)});
    let mut child = host(root);
    assert_eq!(send(&mut child, check.clone())["unchanged"], false);
    assert_eq!(send(&mut child, detail.clone())["ok"], true);
    assert_eq!(send(&mut child, check.clone())["unchanged"], true);
    let mut bad = detail.clone();
    bad["conversation"]["mapping"]["u"]["parent"] = json!("missing");
    assert_eq!(send(&mut child, bad)["ok"], false);
    // Disconnect before finish: the durable snapshot survives and the next sync indexes it.
    finish_host(child);
    let mut retry = host(root);
    assert_eq!(send(&mut retry, check)["unchanged"], true);
    assert_eq!(
        send(&mut retry, json!({"type":"finish","provider":"chatgpt"}))["ok"],
        true
    );
    finish_host(retry);
    assert!(
        stdout(
            root,
            &[
                "search",
                "Native",
                "--mode",
                "lexical",
                "--machine",
                "local"
            ]
        )
        .contains("chatgpt:shared-id")
    );
    // A mismatched list/detail timestamp must be fetched again, never marked current.
    let mut child = host(root);
    let mut detail = detail;
    detail["updated_at"] = json!("1793400100");
    assert_eq!(send(&mut child, detail)["ok"], true);
    assert_eq!(
        send(
            &mut child,
            json!({"type":"check","provider":"chatgpt","id":"shared-id","updated_at":"1793400100","leaf":null,"organization_id":null})
        )["unchanged"],
        false
    );
    finish_host(child);
}

#[test]
fn native_claude_organization_identity_and_branch_freshness() {
    let root = setup();
    let root = root.path();
    let mut child = host(root);
    for organization in ["personal", "team"] {
        assert_eq!(
            send(
                &mut child,
                json!({"type":"conversation","provider":"claude-ai","id":"shared-id","updated_at":"2026-11-01T10:01:00Z","leaf":"a","organization_id":organization,"conversation":claude()})
            )["ok"],
            true
        );
        assert_eq!(
            send(
                &mut child,
                json!({"type":"check","provider":"claude-ai","id":"shared-id","updated_at":"2026-11-01T10:01:00Z","leaf":"a","organization_id":organization})
            )["unchanged"],
            true
        );
        assert_eq!(
            send(
                &mut child,
                json!({"type":"check","provider":"claude-ai","id":"shared-id","updated_at":"2026-11-01T10:01:00Z","leaf":"old","organization_id":organization})
            )["unchanged"],
            false
        );
    }
    assert_eq!(
        send(&mut child, json!({"type":"finish","provider":"claude-ai"}))["ok"],
        true
    );
    finish_host(child);
    let sessions = stdout(
        root,
        &["sessions", "--format", "json", "--machine", "local"],
    );
    assert!(
        sessions.contains("claude-ai:personal:shared-id")
            && sessions.contains("claude-ai:team:shared-id"),
        "{sessions}"
    );
}

#[test]
fn browser_tool_roles_arguments_and_untitled_sessions_are_searchable() {
    let root = setup();
    let root = root.path();
    let mut chat = chatgpt("toolonlytoken", "a", 1793400002);
    chat["title"] = json!("");
    chat["mapping"]["a"]["message"]["author"] = json!({"role":"tool","name":"lookup"});
    assert_eq!(import(root, "chatgpt", &chat)["ok"], true);
    let hits = stdout(
        root,
        &[
            "search",
            "toolonlytoken",
            "--role",
            "tool_result",
            "--mode",
            "lexical",
            "--machine",
            "local",
        ],
    );
    assert!(hits.contains("chatgpt:shared-id"), "{hits}");
    let sessions = stdout(
        root,
        &["sessions", "--format", "json", "--machine", "local"],
    );
    assert!(sessions.contains("Visit the heliosphere"), "{sessions}");

    for parent in [
        "00000000-0000-4000-8000-000000000000",
        "00000000-0000-0000-0000-000000000000",
    ] {
        for input in [
            Some(json!({"query":"argumentonlytoken"})),
            Some(json!("argumentonlytoken")),
            Some(json!({})),
            Some(json!("")),
            None,
        ] {
            let mut chat = claude();
            chat["name"] = json!("   ");
            chat["chat_messages"][0]["parent_message_uuid"] = json!(parent);
            let tool = chat["chat_messages"][1]["content"][2]
                .as_object_mut()
                .unwrap();
            tool.insert("name".into(), json!("toolnametoken"));
            let has_argument = input
                .as_ref()
                .is_some_and(|value| value.to_string().contains("argumentonlytoken"));
            match input {
                Some(input) => {
                    tool.insert("input".into(), input);
                }
                None => {
                    tool.remove("input");
                }
            }
            assert_eq!(import(root, "claude-ai", &chat)["ok"], true);
            let mut queries = vec!["toolnametoken"];
            if has_argument {
                queries.push("argumentonlytoken");
            }
            for query in queries {
                let hits = stdout(
                    root,
                    &[
                        "search",
                        query,
                        "--role",
                        "tool_use",
                        "--mode",
                        "lexical",
                        "--machine",
                        "local",
                    ],
                );
                assert!(hits.contains("claude-ai:shared-id"), "{hits}");
            }
            let sessions = stdout(
                root,
                &["sessions", "--format", "json", "--machine", "local"],
            );
            assert!(sessions.contains("Chart a nebula"), "{sessions}");
        }
    }
}
