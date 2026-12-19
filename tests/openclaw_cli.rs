// These tests isolate all default agent stores by setting HOME.
#![cfg(unix)]

use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::process::Command;

const INDEX: &[&str] = &["index", "--only-source", "openclaw", "--no-embeddings"];
const REBUILD: &[&str] = &[
    "index",
    "rebuild",
    "--only-source",
    "openclaw",
    "--no-embeddings",
];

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

fn setup() -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    fs::create_dir(home.path().join(".memex")).unwrap();
    fs::write(home.path().join(".memex/config.toml"),
        "token_usage = true\nauto_index_on_search = false\nopenclaw_paths = ['~/archives/*/state']\n"
    ).unwrap();
    home
}

// Transcript columns from OpenClaw v2026.12.15 src/state/openclaw-agent-schema.sql.
// Leave the writer open and disable checkpoints to exercise WAL-only commits.
fn database(path: &Path) -> Connection {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let connection = Connection::open(path).unwrap();
    connection
        .execute_batch(
            "
        PRAGMA journal_mode = WAL;
        PRAGMA wal_autocheckpoint = 0;
        PRAGMA foreign_keys = ON;
        CREATE TABLE session_windows (
            session_id TEXT PRIMARY KEY, session_key TEXT NOT NULL,
            created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
        );
        CREATE TABLE transcript_events (
            session_id TEXT REFERENCES session_windows(session_id) ON DELETE CASCADE,
            seq INTEGER NOT NULL, event_json TEXT, created_at INTEGER NOT NULL,
            event_zstd BLOB, event_utf8_bytes INTEGER, navigation_json TEXT,
            PRIMARY KEY (session_id, seq)
        );
        CREATE TABLE session_transcript_archives (
            session_id TEXT NOT NULL, generation TEXT NOT NULL, session_key TEXT NOT NULL,
            reason TEXT NOT NULL, PRIMARY KEY (session_id, generation)
        );
        PRAGMA wal_checkpoint(TRUNCATE);
    ",
        )
        .unwrap();
    connection
}

fn events(id: &str, text: &str, input: u64) -> [String; 3] {
    [
        json!({"type":"session","version":3,"id":id,"timestamp":"2026-07-01T00:00:00Z","cwd":"/workspace/project"}),
        json!({"type":"message","id":"u1","timestamp":1782864001000_i64,
            "message":{"role":"user","content":[{"type":"text","text":text}]}}),
        json!({"type":"message","id":"a1","parentId":"u1","timestamp":1782864002000_i64,
            "message":{"role":"assistant","model":"delivery-mirror",
            "content":[{"type":"text","text":"compressedreply"}],"usage":{"input":input,"output":3}}}),
    ].map(|value| value.to_string())
}

fn insert_session(db: &Connection, id: &str, text: &str) {
    let tx = db.unchecked_transaction().unwrap();
    tx.execute(
        "INSERT INTO session_windows VALUES (?1, 'agent:main:main', 10, 11)",
        [id],
    )
    .unwrap();
    let [header, user, reply] = events(id, text, 2);
    let compressed = zstd::stream::encode_all(reply.as_bytes(), 1).unwrap();
    tx.execute(
        "INSERT INTO transcript_events
            (session_id, seq, event_json, created_at, event_zstd, event_utf8_bytes, navigation_json)
         VALUES (?1, 1, ?2, 10, NULL, NULL, NULL),
                (?1, 2, ?3, 11, NULL, NULL, NULL),
                (?1, 3, NULL, 12, ?4, ?5, ?6)",
        params![id, header, user, compressed, reply.len(),
            r#"{"version":1,"report":{"kind":"leaf"},"navigation":{},"reset":{},"model":{},"modelBytes":0,"modelWithoutCheckpointBytes":0,"withoutCustomDataBytes":0}"#],
    ).unwrap();
    tx.commit().unwrap();
}

fn hits(home: &Path, term: &str) -> Vec<String> {
    let output = run(
        home,
        &["search", term, "--machine", "local", "--format", "jsonl"],
    );
    let mut ids = output
        .lines()
        .map(|line| {
            let hit: Value = serde_json::from_str(line).unwrap();
            assert_eq!(hit["source"], "openclaw");
            hit["session_id"].as_str().unwrap().to_owned()
        })
        .collect::<Vec<_>>();
    ids.sort();
    ids
}

fn assert_tokens(home: &Path, total: u64) {
    let report: Value = serde_json::from_str(&run(
        home,
        &[
            "usage", "--source", "openclaw", "--events", "--format", "json",
        ],
    ))
    .unwrap();
    assert_eq!(report["total_tokens"], total, "{report}");
    assert_eq!(report["warnings"], json!([]));
    for event in report["details"].as_array().unwrap() {
        assert!(event["model"].is_null(), "delivery-mirror is a placeholder");
    }
}

#[test]
fn sqlite_windows_follow_wal_writes_rebuilds_and_exclusions() {
    let temp = setup();
    let home = temp.path();
    let path = home.join(".openclaw/agents/main/agent/openclaw-agent.sqlite");
    let db = database(&path);
    let archive = home.join("archives/team/state/agents/work/agent/openclaw-agent.sqlite");
    let copy = database(&archive);
    let original = fs::read(&path).unwrap();
    insert_session(&db, "live", "clawprobe originaltext");
    insert_session(&copy, "archive", "clawprobe archivedtext");

    let audit: Value =
        serde_json::from_str(&run(home, &["source-audit", "--source", "openclaw"])).unwrap();
    assert_eq!(audit[0]["files"], 2);
    assert_eq!(audit[0]["malformed_json_lines"], 0);
    assert_eq!(audit[0]["unreadable_files"], 0);
    for command in [INDEX, REBUILD] {
        run(home, command);
        assert_eq!(hits(home, "clawprobe"), ["archive", "live"]);
        assert_eq!(hits(home, "compressedreply"), ["archive", "live"]);
        assert_tokens(home, 10);
    }

    // An in-place edit with the same length, row count, sequence and timestamps.
    db.execute("UPDATE transcript_events SET event_json = replace(event_json, 'originaltext', 'modifiedtext')
        WHERE session_id = 'live' AND seq = 2", []).unwrap();
    insert_session(&db, "next", "clawprobe nexttext");
    run(home, INDEX);
    assert!(hits(home, "originaltext").is_empty());
    assert_eq!(hits(home, "modifiedtext"), ["live"]);
    assert_eq!(hits(home, "compressedreply"), ["archive", "live", "next"]);
    assert_tokens(home, 15);

    db.execute("DELETE FROM session_windows WHERE session_id = 'live'", [])
        .unwrap();
    run(home, INDEX);
    assert_eq!(hits(home, "clawprobe"), ["archive", "next"]);
    assert_tokens(home, 10);
    assert_eq!(
        fs::read(&path).unwrap(),
        original,
        "main DB changed during WAL test"
    );

    run(
        home,
        &[REBUILD, &["--exclude", archive.to_str().unwrap()]].concat(),
    );
    assert_eq!(hits(home, "clawprobe"), ["next"]);
}

#[test]
fn cold_archives_work_before_and_during_navigation_backfill() {
    use sha2::{Digest, Sha256};
    let temp = setup();
    let home = temp.path();
    let agent = home.join(".openclaw/agents/main");
    let db = database(&agent.join("agent/openclaw-agent.sqlite"));
    db.execute_batch(
        "
        insert into session_windows values ('cold','agent:main:main',1,1);
        create table session_transcript_cold_archives (
            session_id text primary key, generation text, archive_name text,
            archive_sha256 text, event_count integer, raw_bytes integer,
            archive_bytes integer, last_seq integer, storage text, archive_blob blob);
    ",
    )
    .unwrap();
    let rows = events("cold", "inactiveprobe", 9);
    let mut envelope =
        vec![json!({"kind":"header","version":1,"sessionId":"cold","generation":"g"})];
    for (index, event) in rows.iter().enumerate() {
        envelope
            .push(json!({"kind":"event","row":{"seq":index+1, "event_json":event,"created_at":1}}));
    }
    envelope.push(json!({"kind":"active","row":{"active_position":0,"event_seq":3}}));
    envelope.push(
        json!({"kind":"index","row":{"indexed_seq":3,"needs_rebuild":0,"active_event_count":1}}),
    );
    let text = envelope
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let bytes = zstd::bulk::compress(text.as_bytes(), 1).unwrap();
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let name = format!("{digest}.jsonl.zst");
    db.execute(
        "insert into session_transcript_cold_archives values
        ('cold','g',?1,?2,3,?3,?4,3,'sqlite',?5)",
        params![name, digest, rows.join("\n").len(), bytes.len(), bytes],
    )
    .unwrap();
    run(home, INDEX);
    assert_eq!(hits(home, "compressedreply"), ["cold"]);
    assert!(hits(home, "inactiveprobe").is_empty());
    assert_tokens(home, 12);

    let file = agent.join("sessions/cold").join(name);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, &bytes).unwrap();
    db.execute_batch(
        "update session_transcript_cold_archives set storage='file', archive_blob=null;
        insert into transcript_events values ('cold',1,null,1,null,10,'{}');",
    )
    .unwrap();
    run(home, REBUILD);
    assert_eq!(hits(home, "compressedreply"), ["cold"]);
    assert!(hits(home, "inactiveprobe").is_empty());
    assert_tokens(home, 12);
    insert_session(&db, "hot", "stillavailable");
    assert_tokens(home, 17);
    fs::write(&file, b"short").unwrap();
    let report: Value = serde_json::from_str(&run(
        home,
        &["usage", "--source", "openclaw", "--format", "json"],
    ))
    .unwrap();
    assert!(
        !report["warnings"].as_array().unwrap().is_empty(),
        "{report}"
    );
    assert_eq!(report["total_tokens"], 5, "{report}");
    fs::write(file, bytes).unwrap();
    assert_tokens(home, 17);
}

#[test]
fn only_a_current_branch_index_can_hide_events() {
    let temp = setup();
    let home = temp.path();
    let db = database(&home.join(".openclaw/agents/main/agent/openclaw-agent.sqlite"));
    insert_session(&db, "team/../α", "abandonedbranch");
    db.execute_batch("
        create table session_transcript_index_state (
            session_id text primary key, indexed_seq integer, needs_rebuild integer, active_event_count integer
        );
        create table session_transcript_active_events (
            session_id text, active_position integer, event_seq integer
        );
        insert into session_transcript_index_state values ('team/../α', 3, 0, 1);
        insert into session_transcript_active_events values ('team/../α', 0, 3);
        update transcript_events set event_json=replace(event_json, 'team/../α', 'wrong') where seq=1;
    ").unwrap();
    run(home, INDEX);
    assert!(hits(home, "abandonedbranch").is_empty());
    assert_eq!(hits(home, "compressedreply"), ["team/../α"]);
    db.execute_batch("update session_transcript_index_state set needs_rebuild=1;")
        .unwrap();
    run(home, INDEX);
    assert_eq!(hits(home, "abandonedbranch"), ["team/../α"]);
    db.execute_batch("update session_transcript_index_state set needs_rebuild=0, indexed_seq=2;")
        .unwrap();
    run(home, INDEX);
    assert_eq!(hits(home, "abandonedbranch"), ["team/../α"]);
}

#[test]
fn migrated_and_tombstoned_sessions_do_not_replay_stale_jsonl() {
    let temp = setup();
    let home = temp.path();
    let agent = home.join(".openclaw/agents/main");
    let legacy = agent.join("sessions");
    fs::create_dir_all(&legacy).unwrap();
    for id in ["migrated", "legacy"] {
        fs::write(
            legacy.join(format!("{id}.jsonl")),
            events(id, "oldcopy", 8).join("\n") + "\n",
        )
        .unwrap();
    }
    run(home, INDEX);
    assert_eq!(hits(home, "oldcopy"), ["legacy", "migrated"]);
    assert_tokens(home, 22);

    let db = database(&agent.join("agent/openclaw-agent.sqlite"));
    insert_session(&db, "migrated", "livecopy");
    run(home, INDEX);
    assert_eq!(hits(home, "oldcopy"), ["legacy"]);
    assert_eq!(hits(home, "livecopy"), ["migrated"]);
    assert_tokens(home, 16);

    db.execute_batch("BEGIN;
        DELETE FROM session_windows WHERE session_id = 'migrated';
        INSERT INTO session_transcript_archives VALUES ('migrated', 'g1', 'agent:main:main', 'deleted');
        COMMIT;").unwrap();
    for command in [INDEX, REBUILD] {
        run(home, command);
        assert!(hits(home, "livecopy").is_empty());
        assert_eq!(hits(home, "oldcopy"), ["legacy"]);
        assert_tokens(home, 11);
    }
}
