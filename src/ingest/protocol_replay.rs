use super::*;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::process::Command;
use std::sync::OnceLock;

static EXIT_PHASE: OnceLock<String> = OnceLock::new();
const INTERRUPTED: i32 = 86;

// Only the isolated child arms these hooks. Exit without unwinding Rust
// guards or running staging cleanup, including from the writer thread.
pub(in crate::ingest) fn boundary(phase: &str) {
    if EXIT_PHASE.get().is_some_and(|cut| cut == phase) {
        std::process::exit(INTERRUPTED);
    }
}

fn refresh(root: &Path) {
    let paths = Paths::new(Some(root.join("memex"))).unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![root.join("claude")];
    let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
}

#[test]
#[ignore = "child process of replay_tlc_publications"]
fn interrupted_writer() {
    let Some(root) = std::env::var_os("MEMEX_REPLAY_ROOT") else {
        return;
    };
    EXIT_PHASE
        .set(std::env::var("MEMEX_REPLAY_PHASE").unwrap())
        .unwrap();
    refresh(Path::new(&root));
    panic!("requested boundary was not reached");
}

pub(super) fn interrupt(root: &Path, phase: &str) {
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "ingest::tests::protocol_replay::interrupted_writer",
        ])
        .env("MEMEX_REPLAY_ROOT", root)
        .env("MEMEX_REPLAY_PHASE", phase)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(INTERRUPTED), "exit at {phase}");
}

#[derive(Deserialize)]
struct Trace {
    counterexample: Witness,
}
#[derive(Deserialize)]
struct Witness {
    state: Vec<(usize, Snapshot)>,
}
#[derive(Deserialize)]
struct Revision {
    f: u8,
}
#[derive(Deserialize)]
struct Row {
    src: String,
    id: u64,
    key: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
    phase: String,
    crashes: usize,
    source: Revision,
    checkpoint: Revision,
    next_id: u64,
    pending: Vec<String>,
    reserved: u64,
    vector_intent: bool,
    clean_intent: Vec<String>,
    embed_intent: bool,
    lexical: Vec<Row>,
    catalog: Vec<Row>,
    vectors: Vec<Row>,
}

fn check(paths: &Paths, file: &Path, versions: &[Vec<u8>; 3], expected: &Snapshot) {
    let source_path = |src: &str| match src {
        "f" => file.to_owned(),
        "d" => file.with_file_name("other.jsonl"),
        _ => panic!("unknown source {src}"),
    };
    let mut rows = BTreeMap::new();
    SearchIndex::open_existing(&paths.index)
        .unwrap()
        .for_each_record(|r| {
            let value = (PathBuf::from(r.source_path), r.text);
            assert!(rows.insert(r.doc_id, value).is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(
        rows,
        expected
            .lexical
            .iter()
            .map(|r| (r.id, (source_path(&r.src), r.key.clone())))
            .collect()
    );
    let vectors = VectorIndex::inventory(&paths.vectors).unwrap().unwrap();
    assert_eq!(
        vectors.doc_ids,
        expected.vectors.iter().map(|r| r.id).collect()
    );
    let catalog = AnalyticsStore::open_read_only(analytics_path(&paths.state)).unwrap();
    if expected.pending.is_empty() {
        assert!(catalog.complete().unwrap());
    }
    let sessions = catalog
        .query_sessions_detailed(None, None, None, None, None)
        .unwrap();
    let mut remaining = sessions.len();
    for (src, name) in [("f", "session"), ("d", "other")] {
        let messages = expected.catalog.iter().filter(|row| row.src == src);
        if let Some(first) = messages.clone().min_by_key(|row| row.id) {
            let session = sessions.iter().find(|s| s.session_id == name).unwrap();
            assert_eq!(Path::new(&session.source_path), source_path(src));
            assert_eq!(session.message_count as usize, messages.count());
            assert_eq!(session.label.as_deref(), Some(first.key.as_str()));
            remaining -= 1;
        }
    }
    assert_eq!(remaining, 0);
    let saved = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(saved.next_doc_id, expected.next_id);
    // The original and replacement have equal lengths. Check the saved
    // fingerprint against the model's revision, even after deletion.
    let checkpoint = saved.files.get(file.to_str().unwrap());
    if expected.checkpoint.f == 3 {
        assert!(checkpoint.is_none());
    } else {
        let checkpoint = checkpoint.unwrap();
        let bytes = &versions[expected.checkpoint.f as usize];
        assert_eq!(checkpoint.offset, bytes.len() as u64);
        let prefix = &bytes[..checkpoint.identity.prefix_bytes as usize];
        assert_eq!(
            checkpoint.identity.prefix_sha256,
            Some(format!("{:x}", Sha256::digest(prefix)))
        );
    }
    let pending = PendingIngest::load(&pending_ingest_path(paths)).unwrap();
    assert_eq!(pending.is_none(), expected.pending.is_empty());
    if let Some(marker) = pending {
        let targets = |sources: &[String]| {
            sources
                .iter()
                .map(|s| source_path(s).to_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(marker.next_doc_id, expected.reserved);
        assert_eq!(marker.source_paths, targets(&expected.pending));
        assert_eq!(marker.vector_delete_paths, targets(&expected.clean_intent));
        assert!(marker.session_scopes.is_empty());
        assert_eq!(marker.vector_publication, expected.vector_intent);
        assert_eq!(marker.embedding_publication, Some(expected.embed_intent));
    }
}

fn replay(trace: Trace, revision: u8, cut: &str) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let paths = Paths::new(Some(root.join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let source = root.join("claude");
    fs::create_dir(&source).unwrap();
    let file = source.join("session.jsonl");
    // Separate commits give the initial records the model's deterministic IDs.
    append_claude_message(&file, "a");
    refresh(root);
    append_claude_message(&source.join("other.jsonl"), "x");
    refresh(root);
    let mut vectors = VectorIndex::open_or_create(&paths.vectors, 3, Some("fixture")).unwrap();
    vectors.add(1, &[0.5, 0.25, 0.75]).unwrap();
    vectors.add(2, &[0.25, 0.75, 0.5]).unwrap();
    vectors.save().unwrap();
    drop(vectors);
    let mut versions = [fs::read(&file).unwrap(), Vec::new(), Vec::new()];
    let states = trace.counterexample.state;
    check(&paths, &file, &versions, &states[0].1);
    let mut interrupted = false;
    let mut committed = false;
    for pair in states.windows(2) {
        let (prev, next) = (&pair[0].1, &pair[1].1);
        if next.source.f != prev.source.f {
            match next.source.f {
                1 => append_claude_message(&file, "b"),
                2 => {
                    fs::remove_file(&file).unwrap();
                    append_claude_message(&file, "c");
                }
                3 => fs::remove_file(&file).unwrap(),
                _ => panic!("unsupported source change"),
            }
            if next.source.f != 3 {
                versions[next.source.f as usize] = fs::read(&file).unwrap();
            }
        } else if next.crashes > prev.crashes {
            assert_eq!(prev.phase, cut);
            assert_eq!(prev.source.f, revision);
            interrupt(root, cut);
            check(&paths, &file, &versions, next);
            interrupted = true;
        } else if next.phase == "idle" && prev.phase == "checkpoint" {
            assert!(interrupted);
            interrupt(root, "idle");
            check(&paths, &file, &versions, next);
            refresh(root);
            check(&paths, &file, &versions, next);
            committed = true;
        }
    }
    assert!(interrupted && committed);
}

#[test]
#[ignore = "requires TLC witnesses from scripts/check-tla.sh --traces"]
fn replay_tlc_publications() {
    let traces = PathBuf::from(std::env::var_os("MEMEX_TLC_TRACES").expect("missing TLC traces"));
    for revision in 1..=3 {
        for cut in ["analytics", "lexical", "vectors", "complete", "checkpoint"] {
            let name = format!("{revision}-{cut}.json");
            eprintln!("replaying {name}");
            let trace = serde_json::from_slice(&fs::read(traces.join(name)).unwrap()).unwrap();
            replay(trace, revision, cut);
        }
    }
}
