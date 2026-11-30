use memex::config::Paths;
use memex::index::SearchIndex;
use memex::types::{Record, RecordLinks, SourceKind};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

struct Fixture {
    _temp: tempfile::TempDir,
    repo: PathBuf,
    root: PathBuf,
    sha: String,
}

fn git(repo: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

fn fixture(sessions: usize) -> Fixture {
    fixture_with_noise(sessions, 7, 0, 0)
}

fn fixture_with_noise(
    sessions: usize,
    sha_length: usize,
    noise_records: usize,
    noise_padding: usize,
) -> Fixture {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    let root = temp.path().join("memex");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::create_dir_all(&root).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(repo.join("file.rs"), "first\nsecond\n").unwrap();
    git(&repo, &["add", "file.rs"]);
    git(&repo, &["commit", "-qm", "initial"]);
    let sha = git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(root.join("config.toml"), "auto_index_on_search = false\n").unwrap();
    let paths = Paths::new(Some(root.clone())).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut writer = index.writer().unwrap();
    for n in 0..sessions {
        let session = format!("session-{n}");
        for (turn, role, text) in [
            (0, "user", "Fix the bug".into()),
            (
                1,
                "tool_use",
                json!({"cmd":"git commit -m initial", "workdir":repo}).to_string(),
            ),
            (
                2,
                "tool_result",
                format!(
                    "{}\n{}\n[main {}] initial",
                    &sha[..sha_length],
                    "diagnostic output\n".repeat(if sha_length == 4 { 4500 } else { 40 }),
                    &sha[..sha_length]
                ),
            ),
        ] {
            let record = Record {
                source: SourceKind::Codex,
                doc_id: (n * 3 + turn + 1) as u64,
                ts: turn as u64 + 1,
                project: "fixture".into(),
                session_id: session.clone(),
                turn_id: turn as u32,
                role: role.into(),
                text: text.clone(),
                tool_name: (turn > 0).then(|| "exec_command".into()),
                tool_input: (turn == 1).then_some(text.clone()),
                tool_output: (turn == 2).then_some(text),
                links: RecordLinks {
                    event_id: Some(format!("event-{turn}")),
                    parent_tool_use_id: (turn == 2).then(|| "event-1".into()),
                    ..Default::default()
                },
                source_path: root.join(format!("{session}.jsonl")).display().to_string(),
            };
            index.add_record(&mut writer, &record).unwrap();
        }
    }
    for n in 0..noise_records {
        let text = format!(
            "ordinary mention of {}{}",
            &sha[..4],
            if noise_padding > 0 {
                " noise".repeat(noise_padding)
            } else if n == 0 {
                " noise".repeat(150)
            } else {
                String::new()
            }
        );
        index
            .add_record(
                &mut writer,
                &Record {
                    source: SourceKind::Codex,
                    doc_id: (sessions * 3 + n + 1) as u64,
                    ts: 10,
                    project: "unrelated".into(),
                    session_id: format!("noise-{n}"),
                    turn_id: 0,
                    role: "tool_result".into(),
                    text: text.clone(),
                    tool_name: Some("exec_command".into()),
                    tool_input: None,
                    tool_output: Some(text),
                    links: RecordLinks {
                        parent_tool_use_id: Some("noise-call".into()),
                        ..Default::default()
                    },
                    source_path: root.join(format!("noise-{n}.jsonl")).display().to_string(),
                },
            )
            .unwrap();
    }
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
    Fixture {
        _temp: temp,
        repo,
        root,
        sha,
    }
}

fn why(fixture: &Fixture, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_memex"))
        .args(["--non-interactive", "--no-update-check", "why"])
        .args(args)
        .arg("--repo")
        .arg(&fixture.repo)
        .arg("--root")
        .arg(&fixture.root)
        .args(["--machine", "local"])
        .output()
        .unwrap()
}

fn report(fixture: &Fixture, args: &[&str]) -> Value {
    let output = why(fixture, args);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn commit_query_returns_linked_records_and_real_prompt() {
    let fixture = fixture(1);
    let result = report(&fixture, &["--commit", &fixture.sha[..8]]);
    let commit = &result["commits"][0];
    assert_eq!(commit["sha"], fixture.sha);
    assert_eq!(commit["status"], "matched");
    let link = &commit["links"][0];
    assert_eq!(link["machine"], "local");
    assert_eq!(link["session_id"], "session-0");
    assert_eq!(link["preceding_prompt"]["text"], "Fix the bug");
    for field in ["command", "result", "preceding_prompt"] {
        assert!(
            link[field]["record_id"]
                .as_str()
                .unwrap()
                .starts_with("rid1_")
        );
    }
}

#[test]
fn short_headers_survive_common_prefix_noise_and_exact_candidate_limit() {
    let fixture = fixture_with_noise(1, 4, 300, 0);
    let result = report(&fixture, &["--commit", &fixture.sha, "--limit", "1"]);
    assert_eq!(result["complete"], true);
    assert_eq!(result["warnings"], json!([]));
    assert_eq!(result["commits"][0]["status"], "matched");
    assert_eq!(
        result["commits"][0]["links"][0]["recorded_sha"],
        fixture.sha[..4]
    );
    let missing = fixture_with_noise(0, 4, 300, 0);
    let result = report(&missing, &["--commit", &missing.sha, "--limit", "1"]);
    assert_eq!(result["complete"], true);
    assert_eq!(result["commits"][0]["status"], "unmatched");
}

#[test]
fn exhausted_content_budget_is_incomplete_with_one_warning() {
    let fixture = fixture_with_noise(0, 4, 100, 150);
    let result = report(&fixture, &["--commit", &fixture.sha]);
    assert_eq!(result["complete"], false);
    assert_eq!(result["commits"][0]["status"], "incomplete");
    let warnings = result["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .as_str()
            .unwrap()
            .contains("candidate content read budget reached")
    );
}

#[test]
fn blame_separates_committed_and_worktree_lines() {
    let fixture = fixture(1);
    std::fs::write(fixture.repo.join("file.rs"), "first\nchanged\n").unwrap();
    let result = report(&fixture, &["file.rs:1-2"]);
    assert_eq!(result["commits"][0]["lines"], json!([1]));
    assert_eq!(result["commits"][0]["status"], "matched");
    assert_eq!(result["uncommitted_lines"], json!([2]));
    std::fs::write(fixture.repo.join("new.rs"), "new\nfile\n").unwrap();
    let result = report(&fixture, &["new.rs:1-2"]);
    assert_eq!(result["commits"], json!([]));
    assert_eq!(result["uncommitted_lines"], json!([1, 2]));
    git(&fixture.repo, &["add", "new.rs"]);
    assert_eq!(
        report(&fixture, &["new.rs:1"])["uncommitted_lines"],
        json!([1])
    );
}

#[test]
fn missing_and_multiple_recorded_sessions_are_explicit() {
    let missing = fixture(0);
    assert_eq!(
        report(&missing, &["--commit", &missing.sha])["commits"][0]["status"],
        "unmatched"
    );
    let multiple = fixture(2);
    let result = report(&multiple, &["--commit", &multiple.sha]);
    assert_eq!(result["commits"][0]["status"], "ambiguous");
    assert_eq!(result["commits"][0]["links"].as_array().unwrap().len(), 2);
    let capped = report(&multiple, &["--commit", &multiple.sha, "--limit", "1"]);
    assert_eq!(capped["complete"], false);
    assert_eq!(capped["commits"][0]["status"], "incomplete");
}

#[test]
fn invalid_or_conflicting_selectors_fail() {
    let fixture = fixture(0);
    for args in [
        vec!["--commit", "HEAD"],
        vec!["file.rs:0"],
        vec!["file.rs:3-1"],
        vec!["file.rs:1", "--commit", &fixture.sha],
        vec![],
    ] {
        assert!(!why(&fixture, &args).status.success(), "{args:?}");
    }
}
