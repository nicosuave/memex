use super::discovery::{
    FILE_IDENTITY_PREFIX_BYTES, Narrowing, discovered_metadata, file_identity, prepare_refresh,
};
#[cfg(unix)]
use super::discovery::{changed_ns, modified_ns, unchanged_file_metadata};
use super::execution::{
    RecordSender, build_parser_thread_pool, catch_parser_panic, execute_refresh, finish_file_task,
    parse_claude_file, parse_codex_session, parse_copilot_session, parse_pi_file, record_channel,
};
use super::publication::{
    EmbedBudget, open_vector_index_for_ingest, prepare_pending_ingest_recovery, recover_checkpoint,
};
use crate::analytics::backfill_from_index;

fn run_writer_fixture(
    index: SearchIndex,
    writer: tantivy::IndexWriter,
    rx: Receiver<Record>,
    decision: Receiver<WriterDecision>,
    deletes: Vec<String>,
    context: WriterContext,
) -> Result<WriterOutcome> {
    drop(writer);
    writer_loop(index, rx, decision, deletes, context)
}

use super::*;
use crate::config::{IndexedToolContentLimits, Paths};
use crate::embed::{EmbedRuntimeConfig, ModelChoice};
use crate::index::SearchIndex;
use crate::state::IngestState;
use crate::state::checkpoint::FileLoadScope;
use crate::test_support::{EnvVarGuard, env_lock};
use crate::vector::VectorIndex;
use std::fs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[path = "differential_tests.rs"]
mod differential_tests;
#[path = "parser_version_tests.rs"]
mod parser_version_tests;
#[path = "protocol_replay.rs"]
pub(super) mod protocol_replay;

pub(super) fn ingest_options(embeddings: bool, model: ModelChoice) -> IngestOptions {
    IngestOptions {
        claude_sources: vec![PathBuf::from("/does/not/exist")],
        exclude_patterns: Vec::new(),
        include_agents: false,
        include_reasoning: false,
        include_codex: false,
        include_opencode: false,
        include_cursor: false,
        include_pi: false,
        include_omp: false,
        include_openclaw: false,
        include_copilot: false,
        include_grok: false,
        include_hermes: false,
        include_jcode: false,
        include_muse: false,
        include_antigravity: false,
        antigravity_paths: None,
        extra_paths: Default::default(),
        include_bob: false,
        include_zcode: false,
        include_kilocode: false,
        include_kimi: false,
        include_goose: false,
        include_chatgpt: false,
        include_claude_ai: false,
        include_kiro: false,
        embeddings,
        backfill_embeddings: false,
        model,
        embed_runtime: EmbedRuntimeConfig::default(),
        tool_content_limits: IndexedToolContentLimits::default(),
        embedding_budget: None,
        redaction: std::sync::Arc::new(crate::redact::Redactor::disabled()),
    }
}

#[test]
fn torn_jsonl_checkpoint_survives_completion_truncation_and_append() {
    use std::io::Write;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("claude-projects");
    let project = root.join("project");
    fs::create_dir_all(&project).unwrap();
    let path = project.join("session.jsonl");
    let prefix = "{\"type\":\"user\",\"message\":{\"content\":\"prefix\"}}\n";
    let tail = r#"{"type":"user","message":{"content":"completed"}}"#;
    let mut writer = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap();
    writer.write_all(prefix.as_bytes()).unwrap();
    writer
        .write_all(&tail.as_bytes()[..tail.len() - 2])
        .unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![root];
    let ingest = || ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    let saved_state = || {
        IngestState::load(&paths.state.join("ingest.json"))
            .unwrap()
            .files[&path.to_string_lossy().into_owned()]
            .clone()
    };
    let texts = || {
        let index = open_search_index(&paths);
        let mut texts = Vec::new();
        index
            .for_each_record(|record| {
                texts.push(record.text.clone());
                Ok(())
            })
            .unwrap();
        texts.sort();
        texts
    };
    assert_eq!(ingest().records_added, 1);
    assert_eq!(saved_state().offset, prefix.len() as u64);
    assert_eq!(texts(), ["prefix"]);
    assert_eq!(ingest().records_added, 0);
    writer
        .write_all(&tail.as_bytes()[tail.len() - 2..])
        .unwrap();
    assert_eq!(ingest().records_added, 1);
    assert_eq!(texts(), ["completed", "prefix"]);
    assert_eq!(saved_state().offset, path.metadata().unwrap().len());

    let replacement = r#"{"type":"user","message":{"content":"replacement"}}"#;
    writer.set_len(0).unwrap();
    writer
        .write_all(&replacement.as_bytes()[..replacement.len() - 2])
        .unwrap();
    assert_eq!(ingest().records_added, 0);
    assert!(texts().is_empty());
    assert_eq!(saved_state().offset, 0);
    assert_eq!(saved_state().turn_id, 0);
    writer
        .write_all(&replacement.as_bytes()[replacement.len() - 2..])
        .unwrap();
    assert_eq!(ingest().records_added, 1);
    writer.write_all(format!("\n{tail}\n").as_bytes()).unwrap();
    assert_eq!(ingest().records_added, 1);
    assert_eq!(texts(), ["completed", "replacement"]);
    assert_eq!(saved_state().turn_id, 2);
    assert_eq!(ingest().records_added, 0);
}

/// A refresh of a few megabytes and a few hundred records is indexed by one worker, so it
/// publishes one segment instead of one per indexing thread.
#[test]
fn multi_megabyte_append_publishes_one_segment() {
    use std::io::Write;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("claude-projects");
    let project = root.join("project");
    fs::create_dir_all(&project).unwrap();
    let path = project.join("session.jsonl");
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![root];
    let append = |records: std::ops::Range<usize>| {
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        for record in records {
            let line = serde_json::json!({
                "type": "user",
                "uuid": format!("record-{record}"),
                "timestamp": "2026-11-01T00:00:00Z",
                "message": {
                    "role": "user",
                    "content": format!("record {record} ").repeat(1500),
                },
            });
            writeln!(file, "{line}").unwrap();
        }
    };
    let segments = || {
        open_search_index(&paths)
            .index
            .searchable_segment_ids()
            .unwrap()
    };

    append(0..1);
    assert_eq!(
        ingest_all(&paths, &open_search_index(&paths), &options, &lease)
            .unwrap()
            .records_added,
        1
    );
    let before = segments();
    let appended_bytes = {
        let start = path.metadata().unwrap().len();
        append(1..301);
        path.metadata().unwrap().len() - start
    };
    assert!(appended_bytes > 4 * 1024 * 1024, "{appended_bytes} bytes");

    assert_eq!(
        ingest_all(&paths, &open_search_index(&paths), &options, &lease)
            .unwrap()
            .records_added,
        300
    );
    let after = segments();
    assert!(before.iter().all(|id| after.contains(id)));
    assert_eq!(after.len(), before.len() + 1);
}

#[test]
fn exclusion_filters_new_and_previously_indexed_transcripts() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let claude_root = tmp.path().join("claude-projects");
    let keep_dir = claude_root.join("-Users-nico-Code-personal");
    let drop_dir = claude_root.join("-Users-nico-Code-client-x");
    fs::create_dir_all(&keep_dir).expect("create keep dir");
    fs::create_dir_all(&drop_dir).expect("create drop dir");
    let keep_file = keep_dir.join("keep.jsonl");
    let drop_file = drop_dir.join("drop.jsonl");
    let line = br#"{"type":"user","message":{"role":"user","content":[{"type":"text","text":"hello"}]},"uuid":"u1","timestamp":"2024-01-01T00:00:00Z"}
"#;
    fs::write(&keep_file, line).expect("write keep");
    fs::write(&drop_file, line).expect("write drop");

    let paths = Paths::new(Some(tmp.path().join("memex-root"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = open_search_index(&paths);

    // First run with no exclusions indexes both transcripts.
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![claude_root.clone()];
    let lease = ingest_lease(&paths);
    let report = ingest_all(&paths, &index, &options, &lease).expect("first ingest");
    assert_eq!(report.records_added, 2);
    assert!(index.doc_count().expect("doc count") >= 2);

    // Adding an exclusion removes the previously indexed transcript and
    // never indexes newly discovered files under matched paths.
    let drop_pattern = format!("{}/*-client-*/*.jsonl", claude_root.to_string_lossy());
    options.exclude_patterns = vec![drop_pattern];
    let new_drop = drop_dir.join("new-drop.jsonl");
    fs::write(&new_drop, line).expect("write new drop");
    let report = ingest_all(&paths, &index, &options, &lease).expect("second ingest");
    assert_eq!(
        report.records_added, 0,
        "excluded files must not be indexed"
    );

    let mut remaining = Vec::new();
    index
        .for_each_record(|record| {
            remaining.push(record.source_path.clone());
            Ok(())
        })
        .expect("collect remaining records");
    assert!(
        remaining.iter().all(|p| !p.contains("-client-")),
        "excluded transcripts must be purged from the index, got: {remaining:?}"
    );
    assert!(
        remaining.iter().any(|p| p.contains("keep.jsonl")),
        "non-excluded transcripts must remain indexed, got: {remaining:?}"
    );

    // Ingest state must not retain entries for excluded paths.
    let state = IngestState::load(&paths.state.join("ingest.json")).expect("load state");
    assert!(
        state.files.keys().all(|k| !k.contains("-client-")),
        "excluded paths must be pruned from ingest state"
    );
}

#[test]
fn memory_edits_refresh_inside_transcript_scan_ttl_without_creating_sessions() {
    let tmp = tempfile::tempdir().unwrap();
    let claude = tmp.path().join("claude/projects");
    let project = claude.join("-work-project");
    let memory = project.join("memory/MEMORY.md");
    fs::create_dir_all(memory.parent().unwrap()).unwrap();
    fs::write(project.join("session.jsonl"),
            "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"a conversation\"},\"uuid\":\"u1\"}\n"
        ).unwrap();
    fs::write(
        &memory,
        "# Decisions\n\nOriginal middle paragraph.\n\n## Retired\nOld decision.\n",
    )
    .unwrap();
    let paths = Paths::new(Some(tmp.path().join("data"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![claude];
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    let store = crate::memory::MemoryStore::new(paths.root.join("memory/documents.json"));
    let original = store.load().unwrap();
    assert_eq!(original.documents.len(), 1);
    let original_id = original.documents[0].stable_id.clone();
    let original_version = original.documents[0].version_sha256.clone();
    let published = SearchIndex::open_or_create(&paths.index).unwrap();
    assert_eq!(
        published.doc_count().unwrap(),
        1,
        "memories must not become transcript records"
    );

    fs::write(&memory, "# Decisions\n\nRevised middle paragraph.\n").unwrap();
    assert!(can_skip_fresh_scan(&paths, &published, &options, 3600).unwrap());
    assert!(
        ingest_if_stale(
            &paths,
            &published,
            &options,
            Freshness::Bounded { ttl_seconds: 3600 },
            &lease,
            None
        )
        .unwrap()
        .is_none()
    );
    let updated = store.load().unwrap();
    assert_eq!(updated.documents[0].stable_id, original_id);
    assert_ne!(updated.documents[0].version_sha256, original_version);
    assert!(!updated.documents[0].content.contains("Retired"));
    assert!(updated.documents[0].content.contains("Revised middle"));
    assert_eq!(published.doc_count().unwrap(), 1);

    fs::remove_file(memory).unwrap();
    ingest_if_stale(
        &paths,
        &published,
        &options,
        Freshness::Bounded { ttl_seconds: 3600 },
        &lease,
        None,
    )
    .unwrap();
    assert!(store.load().unwrap().documents.is_empty());
}

#[test]
fn memory_refresh_skips_embedding_while_another_writer_holds_the_lease() {
    let tmp = tempfile::tempdir().unwrap();
    let claude = tmp.path().join("claude/projects");
    let memory = claude.join("-work-project/memory/MEMORY.md");
    fs::create_dir_all(memory.parent().unwrap()).unwrap();
    fs::write(&memory, "# Decisions\n\nEmbed this section later.\n").unwrap();
    let paths = Paths::new(Some(tmp.path().join("data"))).unwrap();
    paths.ensure_dirs().unwrap();
    let model = ModelChoice::Remote("test-model".to_string());
    let mut options = ingest_options(true, model.clone());
    options.claude_sources = vec![claude];
    // Any embedding request against this endpoint fails, so a refresh that succeeds
    // with it did not try to embed.
    options.embed_runtime = unroutable_remote_runtime(None);
    let repositories = crate::repository::RepositoryResolver::default();
    let memory_vectors_current = || {
        crate::memory_search::embed_memory(&paths, &model, &unroutable_remote_runtime(None), None)
            .is_ok_and(|embedded| embedded == 0)
    };

    let backfill = match IngestLease::try_acquire_embedding(&paths, "test backfill").unwrap() {
        crate::lease::LeaseAttempt::Acquired(lease) => lease,
        crate::lease::LeaseAttempt::Busy(_) => panic!("embedding lease should be free"),
    };
    let started = std::time::Instant::now();
    refresh_memories(&paths, &options, &repositories).unwrap();
    assert!(
        started.elapsed() < crate::lease::INGEST_LEASE_TIMEOUT / 4,
        "refresh waited {:?} for the embedding lease",
        started.elapsed()
    );
    let store = crate::memory::MemoryStore::new(paths.root.join("memory/documents.json"));
    assert_eq!(store.load().unwrap().documents.len(), 1);
    assert!(!memory_vectors_current());

    drop(backfill);
    let (base_url, server) = serve_test_embeddings();
    let remote = options.embed_runtime.remote.as_mut().unwrap();
    remote.endpoint.base_url = base_url;
    refresh_memories(&paths, &options, &repositories).unwrap();
    assert!(memory_vectors_current());
    assert!(server.join().unwrap() > 0);
}

#[test]
fn ingest_discovers_claude_transcripts_across_multiple_roots() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let first_root = tmp.path().join("claude-one").join("projects");
    let second_root = tmp.path().join("claude-two").join("projects");
    let first_project = first_root.join("-Users-nico-Code-first");
    let second_project = second_root.join("-Users-nico-Code-second");
    fs::create_dir_all(&first_project).expect("create first project");
    fs::create_dir_all(&second_project).expect("create second project");
    fs::write(
        first_project.join("first.jsonl"),
        r#"{"type":"user","message":{"role":"user","content":"first root"},"uuid":"u1"}
"#,
    )
    .expect("write first transcript");
    fs::write(
        second_project.join("second.jsonl"),
        r#"{"type":"user","message":{"role":"user","content":"second root"},"uuid":"u2"}
"#,
    )
    .expect("write second transcript");

    let paths = Paths::new(Some(tmp.path().join("memex-root"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = open_search_index(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![first_root, second_root];

    let lease = ingest_lease(&paths);
    let report = ingest_all(&paths, &index, &options, &lease).expect("ingest");

    assert_eq!(report.files_scanned, 2);
    assert_eq!(report.records_added, 2);
}

#[test]
fn exclusion_glob_star_matches_path_separators() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let nested = tmp.path().join("work/deep/project/session.jsonl");
    let patterns = vec![format!("{}/work/**", tmp.path().to_string_lossy())];
    let excluder = PathExcluder::build(&patterns).expect("build excluder");
    assert!(excluder.is_excluded(&nested));
    assert!(!excluder.is_excluded(&tmp.path().join("other/session.jsonl")));
}

#[test]
fn exclusion_invalid_pattern_is_rejected() {
    let result = PathExcluder::build(&["[unclosed".to_string()]);
    assert!(result.is_err());
}

#[test]
fn exclusion_empty_patterns_match_nothing() {
    let excluder = PathExcluder::build(&[]).expect("build excluder");
    assert!(!excluder.is_excluded(Path::new("/anything/at/all.jsonl")));
}

fn save_vector_store(paths: &Paths, model: &str, dimensions: usize) {
    let mut vector = VectorIndex::open_or_create(&paths.vectors, dimensions, Some(model))
        .expect("open vector store");
    vector.add(1, &vec![0.0; dimensions]).expect("add vector");
    vector.save().unwrap();
}

fn open_search_index(paths: &Paths) -> SearchIndex {
    fs::create_dir_all(&paths.index).expect("create index dir");
    SearchIndex::open_or_create(&paths.index).expect("open search index")
}

fn ingest_lease(paths: &Paths) -> IngestLease {
    IngestLease::acquire(paths, "test ingest", Duration::from_secs(1))
        .expect("acquire ingest lease")
}

fn save_search_records(paths: &Paths, records: &[Record]) -> SearchIndex {
    let index = open_search_index(paths);
    let mut writer = index.writer().expect("open index writer");
    for record in records {
        index.add_record(&mut writer, record).expect("add record");
    }
    writer.commit().expect("commit records");
    index
}

fn mark_analytics_complete(paths: &Paths) {
    AnalyticsStore::open(analytics_path(&paths.state))
        .expect("open analytics")
        .mark_complete()
        .expect("mark analytics complete");
}

fn assert_recovers_cross_store_crash(lexical_advanced: bool) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let claude_root = tmp.path().join("claude-projects");
    let project = claude_root.join("-Users-nico-Code-memex");
    fs::create_dir_all(&project).expect("create project");
    let transcript = project.join("session.jsonl");
    fs::write(
            &transcript,
            r#"{"type":"user","uuid":"original","sessionId":"original-session","timestamp":"2026-08-08T10:00:00Z","message":{"content":"original"}}
"#,
        )
        .expect("write original transcript");

    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let mut options = ingest_options(false, ModelChoice::default());
    options.claude_sources = vec![claude_root];
    {
        let index =
            SearchIndex::open_or_create_for_ingest(&paths.index).expect("initial generation");
        let lease = ingest_lease(&paths);
        ingest_all(&paths, &index, &options, &lease).expect("initial ingest");
    }
    save_vector_store(&paths, "unavailable-test-model", 4);

    fs::write(
            &transcript,
            r#"{"type":"user","uuid":"recovered","sessionId":"recovered-session","timestamp":"2026-08-08T11:00:00Z","message":{"content":"recovered"}}
"#,
        )
        .expect("write recovered transcript");
    let source_path = transcript.to_string_lossy().to_string();
    PendingIngest {
        next_doc_id: 100,
        source_paths: vec![source_path.clone()],
        session_scopes: Vec::new(),
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_ingest_path(&paths), &ingest_lease(&paths))
    .expect("save interrupted ingest marker");

    let mut interrupted = record(99, "user", "interrupted");
    interrupted.session_id = "interrupted-session".to_string();
    interrupted.source_path = source_path.clone();
    if lexical_advanced {
        let index = SearchIndex::open_or_create_for_ingest(&paths.index)
            .expect("interrupted lexical generation");
        let mut writer = index.writer().expect("lexical writer");
        index.delete_by_source_path(&mut writer, &source_path);
        index
            .add_record(&mut writer, &interrupted)
            .expect("stage interrupted record");
        writer.commit().expect("commit interrupted lexical state");
        writer.wait_merging_threads().expect("finish lexical write");
        index
            .publish_generation()
            .expect("publish interrupted lexical state");
    } else {
        let mut analytics = AnalyticsWriter::open(analytics_path(&paths.state))
            .expect("interrupted analytics writer");
        analytics
            .delete_source_path(&source_path)
            .expect("delete old analytics row");
        analytics
            .record(&interrupted)
            .expect("stage interrupted analytics row");
        analytics
            .flush()
            .expect("commit interrupted analytics state");
    }

    {
        let index =
            SearchIndex::open_or_create_for_ingest(&paths.index).expect("recovery generation");
        let lease = ingest_lease(&paths);
        ingest_all(&paths, &index, &options, &lease).expect("recover interrupted ingest");
    }

    let index = SearchIndex::open_or_create(&paths.index).expect("published recovery index");
    let mut records = Vec::new();
    index
        .for_each_record(|record| {
            if record.source_path == source_path {
                records.push(record);
            }
            Ok(())
        })
        .expect("collect recovered records");
    assert_eq!(records.len(), 1, "source path must not be duplicated");
    assert_eq!(records[0].session_id, "session");
    assert_eq!(records[0].text, "recovered");
    assert!(records[0].doc_id >= 100);

    let analytics = AnalyticsStore::open(analytics_path(&paths.state)).expect("analytics");
    let sessions = analytics
        .query_sessions_detailed(None, None, None, None, None)
        .expect("query recovered analytics");
    assert_eq!(sessions.len(), 1, "analytics must not retain stale rows");
    assert_eq!(sessions[0].session_id, "session");
    assert_eq!(sessions[0].source_path, source_path);
    assert_eq!(sessions[0].message_count, 1);

    let state = IngestState::load(&paths.state.join("ingest.json")).expect("ingest state");
    assert!(state.next_doc_id > records[0].doc_id);
    assert!(state.files.contains_key(&source_path));
    assert_eq!(
        PendingIngest::load(&pending_ingest_path(&paths)).expect("pending marker"),
        None
    );
    // ID 1 is gone in both crash orders. No embedder is available, so
    // recovery must retire that vector without trying to embed its replacement.
    let vectors = VectorIndex::open(&paths.vectors).unwrap();
    assert!(vectors.is_empty());
    assert_eq!(vectors.model(), Some("unavailable-test-model"));
}

#[test]
fn recovery_reconciles_analytics_commit_before_lexical_publish() {
    assert_recovers_cross_store_crash(false);
}

#[test]
fn recovery_reconciles_lexical_publish_before_analytics_commit() {
    assert_recovers_cross_store_crash(true);
}

fn assert_recovers_vector_crash(publish_interrupted_vectors: bool, embedding_publication: bool) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let claude_root = tmp.path().join("claude-projects");
    let project = claude_root.join("-Users-nico-Code-memex");
    fs::create_dir_all(&project).expect("create project");
    let transcript = project.join("session.jsonl");
    fs::write(
            &transcript,
            r#"{"type":"user","uuid":"original","sessionId":"session","timestamp":"2026-08-08T10:00:00Z","message":{"content":"original"}}
"#,
        )
        .expect("write original transcript");

    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let mut options = ingest_options(true, ModelChoice::potion());
    options.claude_sources = vec![claude_root];
    {
        let index =
            SearchIndex::open_or_create_for_ingest(&paths.index).expect("initial generation");
        let lease = ingest_lease(&paths);
        ingest_all(&paths, &index, &options, &lease).expect("initial ingest");
    }
    let original_vector_pointer =
        fs::read(paths.vectors.join("current.json")).expect("original vector pointer");
    let original_vectors = VectorIndex::inventory(&paths.vectors)
        .expect("original vector inventory")
        .expect("original vectors");
    assert_eq!(original_vectors.doc_ids.len(), 1);

    fs::write(
            &transcript,
            r#"{"type":"user","uuid":"recovered","sessionId":"session","timestamp":"2026-08-08T11:00:00Z","message":{"content":"recovered"}}
"#,
        )
        .expect("write recovered transcript");
    let source_path = transcript.to_string_lossy().to_string();
    PendingIngest {
        next_doc_id: 100,
        source_paths: vec![source_path.clone()],
        vector_delete_paths: Vec::new(),
        session_scopes: Vec::new(),
        vector_publication: true,
        embedding_publication: Some(embedding_publication),
    }
    .save_with_lease(&pending_ingest_path(&paths), &ingest_lease(&paths))
    .expect("save interrupted ingest marker");

    let mut interrupted = record(99, "user", "interrupted");
    interrupted.session_id = "interrupted-session".to_string();
    interrupted.source_path = source_path.clone();

    // The writer stages vector files before publishing either pointer.
    let mut interrupted_vectors = VectorIndex::open(&paths.vectors).expect("active vectors");
    interrupted_vectors
        .add(99, &vec![0.0; original_vectors.dimensions])
        .expect("add interrupted vector");
    let staged_vectors = interrupted_vectors
        .stage()
        .expect("stage interrupted vectors");
    assert_eq!(
        fs::read_dir(paths.vectors.join("generations"))
            .expect("vector generations")
            .count(),
        2,
        "a process crash can leave one unpublished generation"
    );

    let interrupted_index = SearchIndex::open_or_create_for_ingest(&paths.index)
        .expect("interrupted lexical generation");
    let mut writer = interrupted_index.writer().expect("lexical writer");
    interrupted_index.delete_by_source_path(&mut writer, &source_path);
    interrupted_index
        .add_record(&mut writer, &interrupted)
        .expect("stage interrupted record");
    writer.commit().expect("commit interrupted lexical state");
    writer.wait_merging_threads().expect("finish lexical write");
    interrupted_index
        .publish_generation()
        .expect("publish interrupted lexical state");

    if publish_interrupted_vectors {
        staged_vectors
            .publish()
            .expect("publish interrupted vectors");
        let active = VectorIndex::inventory(&paths.vectors)
            .expect("interrupted vector inventory")
            .expect("interrupted vectors");
        assert!(active.doc_ids.contains(&99));
    } else {
        assert_eq!(
            fs::read(paths.vectors.join("current.json")).expect("active vector pointer"),
            original_vector_pointer,
            "staging vector files must not expose them before vector publication"
        );
        assert_eq!(
            VectorIndex::inventory(&paths.vectors)
                .expect("active vector inventory")
                .expect("active vectors")
                .doc_ids,
            original_vectors.doc_ids
        );
        std::mem::forget(staged_vectors);
    }

    options.embeddings = false;
    {
        let index =
            SearchIndex::open_or_create_for_ingest(&paths.index).expect("recovery generation");
        let lease = ingest_lease(&paths);
        ingest_all(&paths, &index, &options, &lease).expect("recover interrupted ingest");
    }

    let index = SearchIndex::open_or_create(&paths.index).expect("published recovery index");
    let mut records = Vec::new();
    index
        .for_each_record(|record| {
            if record.source_path == source_path {
                records.push(record);
            }
            Ok(())
        })
        .expect("collect recovered records");
    assert_eq!(records.len(), 1, "source path must not be duplicated");
    assert_eq!(records[0].text, "recovered");
    assert!(records[0].doc_id >= 100);

    let vectors = VectorIndex::inventory(&paths.vectors)
        .expect("recovered vector inventory")
        .expect("recovered vectors");
    assert_eq!(vectors.doc_ids, HashSet::from([records[0].doc_id]));
    assert!(!vectors.doc_ids.contains(&99));
    assert_eq!(
        fs::read_dir(paths.vectors.join("generations"))
            .expect("recovered vector generations")
            .count(),
        1,
        "successful recovery must collect the unpublished generation"
    );

    let analytics = AnalyticsStore::open(analytics_path(&paths.state)).expect("analytics");
    let sessions = analytics
        .query_sessions_detailed(None, None, None, None, None)
        .expect("query recovered analytics");
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].source_path, source_path);
    assert_eq!(sessions[0].message_count, 1);
    assert_eq!(
        PendingIngest::load(&pending_ingest_path(&paths)).expect("pending marker"),
        None
    );
}

#[test]
fn recovery_reconciles_lexical_publish_before_vector_publish() {
    assert_recovers_vector_crash(false, true);
}

#[test]
fn recovery_removes_vectors_published_before_marker_clear() {
    assert_recovers_vector_crash(true, true);
}

#[test]
fn vector_only_pending_ingest_is_completed_when_embeddings_are_disabled() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = save_search_records(
        &paths,
        &[record(1, "user", "first"), record(2, "assistant", "second")],
    );
    index
        .publish_generation_if_uninitialized()
        .expect("publish initial lexical generation");
    save_vector_store(&paths, "potion", 256);
    PendingIngest {
        next_doc_id: 3,
        source_paths: Vec::new(),
        session_scopes: Vec::new(),
        vector_delete_paths: Vec::new(),
        vector_publication: true,
        embedding_publication: Some(true),
    }
    .save(&pending_ingest_path(&paths))
    .expect("save vector-only pending marker");

    let index = SearchIndex::open_or_create_for_ingest(&paths.index).expect("recovery generation");
    let lease = ingest_lease(&paths);
    IngestState {
        next_doc_id: 3,
        ..IngestState::default()
    }
    .save_with_lease(&paths.state.join("ingest.json"), &lease)
    .unwrap();
    let options = ingest_options(false, ModelChoice::potion());
    ingest_all(&paths, &index, &options, &lease).expect("finish vector recovery");

    let vectors = VectorIndex::inventory(&paths.vectors)
        .expect("vector inventory")
        .expect("vectors");
    assert_eq!(vectors.doc_ids, HashSet::from([1, 2]));
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert!(
        state.files.is_empty(),
        "vector-only recovery needs no file upserts"
    );
    assert_eq!(state.next_doc_id, 3);
    assert_eq!(
        PendingIngest::load(&pending_ingest_path(&paths)).expect("pending marker"),
        None
    );
}

#[test]
fn vector_recovery_runs_when_pending_session_scopes_are_present() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = save_search_records(
        &paths,
        &[record(1, "user", "first"), record(2, "assistant", "second")],
    );
    index
        .publish_generation_if_uninitialized()
        .expect("publish initial lexical generation");
    let mut vectors = VectorIndex::open_or_create(&paths.vectors, 256, Some("potion"))
        .expect("create interrupted vectors");
    vectors.add(1, &vec![0.0; 256]).expect("add live vector");
    vectors.add(99, &vec![0.0; 256]).expect("add stale vector");
    vectors.save().expect("save interrupted vectors");
    PendingIngest {
        next_doc_id: 3,
        source_paths: Vec::new(),
        session_scopes: vec![SessionScope {
            source_path: "/unavailable/opencode.db".to_string(),
            session_id: "deferred-session".to_string(),
        }],
        vector_delete_paths: Vec::new(),
        vector_publication: true,
        embedding_publication: Some(true),
    }
    .save(&pending_ingest_path(&paths))
    .expect("save pending vector publication with deferred scope");

    let index = SearchIndex::open_or_create_for_ingest(&paths.index).expect("recovery generation");
    let lease = ingest_lease(&paths);
    IngestState {
        next_doc_id: 3,
        ..IngestState::default()
    }
    .save_with_lease(&paths.state.join("ingest.json"), &lease)
    .unwrap();
    let options = ingest_options(false, ModelChoice::potion());
    ingest_all(&paths, &index, &options, &lease).expect("finish vector recovery");

    let vectors = VectorIndex::inventory(&paths.vectors)
        .expect("vector inventory")
        .expect("vectors");
    assert_eq!(vectors.doc_ids, HashSet::from([1, 2]));
    let pending = PendingIngest::load(&pending_ingest_path(&paths))
        .unwrap()
        .unwrap();
    assert_eq!(pending.next_doc_id, 3);
    assert!(pending.source_paths.is_empty());
    assert!(!pending.vector_publication);
    assert_eq!(
        pending.session_scopes,
        vec![SessionScope {
            source_path: "/unavailable/opencode.db".to_string(),
            session_id: "deferred-session".to_string(),
        }]
    );
    assert!(!pending_ingest_path(&paths).exists());
}

#[test]
fn parser_pool_leaves_global_rayon_available_under_backpressure() {
    let parser_pool = build_parser_thread_pool(2).expect("build parser pool");
    let (tx, rx) = bounded::<usize>(1);
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let consumer = std::thread::spawn(move || {
        let first = rx.recv().expect("receive first parser result");
        let sum: usize = (0..1_000usize).into_par_iter().sum();
        let count = 1 + rx.iter().count();
        done_tx.send((first, sum, count)).expect("report result");
    });

    parser_pool.install(|| {
        (0..4usize)
            .into_par_iter()
            .for_each(|value| tx.send(value).expect("send parser result"));
    });
    drop(tx);

    let (_first, sum, count) = done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("global Rayon work should not deadlock behind parser backpressure");
    consumer.join().expect("join consumer");
    assert_eq!(sum, (0..1_000usize).sum::<usize>());
    assert_eq!(count, 4);
}

fn incremental_task(
    path: &Path,
    source: SourceKind,
    offset: u64,
    turn_id: u32,
    pending_tool_calls: HashMap<String, PendingToolCall>,
) -> FileTask {
    let metadata = path.metadata().expect("transcript metadata");
    FileTask {
        codex_metadata_offsets: None,
        path: path.to_path_buf(),
        source,
        offset,
        turn_id,
        legacy_turn_id: Some(turn_id),
        claude_background: None,
        claude_agent_copies: Vec::new(),
        size: metadata.len(),
        mtime: metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs() as i64)
            .unwrap_or(0),
        change: FileChange::Append,
        pending_tool_calls,
        identity: file_identity(
            path,
            &metadata,
            metadata.len().min(FILE_IDENTITY_PREFIX_BYTES as u64) as usize,
        ),
        parser_version: crate::sources::index_state_version(source),
    }
}

fn parser_channels() -> (
    RecordSender,
    Receiver<Record>,
    Sender<FileUpdate>,
    Receiver<FileUpdate>,
) {
    let (raw_tx_record, rx_record) = unbounded();
    let (tx_update, rx_update) = unbounded();
    (
        RecordSender::new(raw_tx_record, IndexedToolContentLimits::default()),
        rx_record,
        tx_update,
        rx_update,
    )
}

fn record(doc_id: u64, role: &str, text: &str) -> Record {
    Record {
        source: SourceKind::Claude,
        doc_id,
        ts: doc_id,
        project: "project".to_string(),
        session_id: "session".to_string(),
        turn_id: doc_id as u32,
        role: role.to_string(),
        text: text.to_string(),
        tool_name: None,
        tool_input: None,
        tool_output: None,
        links: RecordLinks::default(),
        source_path: format!("source-{doc_id}.jsonl"),
    }
}

#[test]
fn record_channel_applies_backpressure_at_capacity() {
    let (tx_record, _rx_record) = record_channel();
    for doc_id in 0..RECORD_CHANNEL_CAPACITY {
        tx_record
            .try_send(record(doc_id as u64, "assistant", "text"))
            .expect("record within channel capacity");
    }

    let result = tx_record.try_send(record(RECORD_CHANNEL_CAPACITY as u64, "assistant", "text"));
    assert!(matches!(
        result,
        Err(crossbeam_channel::TrySendError::Full(_))
    ));
}

#[test]
fn transcript_removed_after_discovery_is_skipped() {
    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("removed.jsonl");
    fs::write(&path, "{}\n").expect("seed transcript");
    let metadata = path.metadata().expect("transcript metadata");
    let (task, skip) =
        discovery::prepare_file_task(path.clone(), SourceKind::Claude, false, &metadata, None);
    assert!(!skip);
    fs::remove_file(&path).expect("remove transcript after discovery");
    assert!(
        discovered_metadata(&path)
            .expect("missing metadata should not fail")
            .is_none()
    );

    let (raw_tx_record, _rx_record) = unbounded();
    let tx_record = RecordSender::new(raw_tx_record, IndexedToolContentLimits::default());
    let (tx_update, _rx_update) = unbounded();
    let next_doc_id = AtomicU64::new(1);
    let progress = Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], false));
    let skipped = AtomicUsize::new(0);

    let parse_result = parse_claude_file(
        &task,
        false,
        &tx_record,
        &tx_update,
        &next_doc_id,
        &progress,
    );
    finish_file_task(&task, &progress, &skipped, true, parse_result)
        .expect("removed transcript should be skipped");

    assert_eq!(skipped.load(Ordering::Relaxed), 1);
}

#[test]
fn disappearing_replacement_cancels_publication_after_discovery() {
    for recovering in [true, false] {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("claude");
        fs::create_dir(&source).unwrap();
        let transcript = source.join("session.jsonl");
        append_claude_message(&transcript, "original");
        let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let lease = ingest_lease(&paths);
        let mut options = ingest_options(false, ModelChoice::gemma());
        options.claude_sources = vec![source.clone()];
        let open = || SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &open(), &options, &lease).unwrap();
        let state_path = paths.state.join("ingest.json");
        let before = IngestState::load(&state_path).unwrap();
        let marker = pending_ingest_path(&paths);
        let pending = recovering.then(|| PendingIngest {
            next_doc_id: before.next_doc_id,
            source_paths: vec![transcript.to_string_lossy().into_owned()],
            session_scopes: vec![],
            vector_delete_paths: vec![],
            vector_publication: false,
            embedding_publication: Some(false),
        });
        if let Some(intent) = &pending {
            intent.save_with_lease(&marker, &lease).unwrap();
        }
        fs::remove_file(&transcript).unwrap();
        append_claude_message(&transcript, "new");
        let index = open();
        let pool = parser_thread_pool().unwrap();
        let recovered = recover_checkpoint(&paths, &index, &lease, None).unwrap();
        let prepared = prepare_refresh(
            &paths,
            &index,
            &options,
            &pool,
            recovered,
            Narrowing::None,
            None,
        )
        .unwrap();
        assert_eq!(prepared.tasks.len(), 1);
        assert_eq!(prepared.delete_paths, [transcript.to_string_lossy()]);
        let offline = temp.path().join("offline");
        fs::rename(&source, &offline).unwrap();
        let error = execute_refresh(
            prepared,
            &paths,
            &index,
            &options,
            Arc::new(crate::repository::RepositoryResolver::default()),
            &pool,
        )
        .unwrap_err();
        assert_eq!(
            error.is::<failures::ParseFailures>(),
            !recovering,
            "{error:#}"
        );
        assert_eq!(indexed_texts(&paths), ["original"]);
        assert_eq!(IngestState::load(&state_path).unwrap().files, before.files);
        assert_eq!(PendingIngest::load(&marker).unwrap(), pending);
        fs::rename(offline, &source).unwrap();
        ingest_all(&paths, &open(), &options, &lease).unwrap();
        assert_eq!(indexed_texts(&paths), ["new"]);
        assert!(PendingIngest::load(&marker).unwrap().is_none());
    }
}

#[test]
fn writer_initialization_error_is_not_masked_by_disconnected_channel() {
    let temp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(temp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let claude_root = temp.path().join("claude");
    let project = claude_root.join("-tmp-project");
    fs::create_dir_all(&project).expect("create project");
    fs::write(
            project.join("session.jsonl"),
            r#"{"type":"user","uuid":"u1","sessionId":"session","timestamp":"2026-07-26T17:00:00Z","message":{"content":"hello"}}"#,
        )
        .expect("write transcript");
    let index = SearchIndex::open_or_create(&paths.index).expect("index");
    let _existing_writer = index.writer().expect("existing writer");
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::default());
    options.claude_sources = vec![claude_root];

    let error = ingest_all(&paths, &index, &options, &lease).expect_err("writer collision");
    let message = format!("{error:#}");

    assert!(message.contains("failed to initialize the Tantivy index writer"));
    assert!(!message.contains("disconnected channel"));
}

#[test]
fn cancelled_writer_does_not_publish_staged_records() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = save_search_records(&paths, &[record(1, "user", "existing")]);
    backfill_from_index(analytics_path(&paths.state), &index).expect("seed analytics");
    let (tx_record, rx_record) = unbounded();
    tx_record
        .send(record(2, "user", "staged"))
        .expect("send staged record");
    drop(tx_record);
    let (decision_tx, decision_rx) = bounded(1);
    decision_tx.send(WriterDecision::Cancel).expect("cancel");
    let ctx = WriterContext {
        paths: paths.clone(),
        input_bytes: None,
        embedding_budget: None,
        embeddings: false,
        do_backfill_embeddings: false,
        reset_vector_store: false,
        progress: Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], false)),
        model: ModelChoice::default(),
        embed_runtime: EmbedRuntimeConfig::default(),
        tool_content_limits: IndexedToolContentLimits::default(),
        reconcile_vector_ids: false,
        scope_targets: Vec::new(),
        opencode_session_cwds: HashMap::new(),
        repositories: Arc::new(crate::repository::RepositoryResolver::default()),
        codex_metadata_checkpoints: HashMap::new(),
        vector_delete_paths: HashSet::new(),
    };
    let writer = index.writer().expect("writer");

    let outcome = run_writer_fixture(
        index.clone(),
        writer,
        rx_record,
        decision_rx,
        vec!["source-1.jsonl".to_string()],
        ctx,
    )
    .expect("cancel writer");

    assert_eq!(outcome, WriterOutcome::Cancelled);
    assert_eq!(index.doc_count().expect("document count"), 1);
    let existing = index
        .get_by_doc_id(1)
        .expect("existing lexical lookup")
        .expect("existing lexical record");
    assert_eq!(existing.source_path, "source-1.jsonl");
    let analytics = AnalyticsStore::open(analytics_path(&paths.state)).expect("analytics");
    let sessions = analytics
        .query_sessions_detailed(None, None, None, None, None)
        .expect("analytics sessions");
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].source_path, "source-1.jsonl");
}

#[test]
fn checkpoint_only_writer_skips_embedding_initialization() {
    let tmp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let mut writer = index.writer().unwrap();
    // A non-embeddable role keeps the vector store vacuously covered, so the
    // empty stream still takes the checkpoint-only path with embeddings on.
    index
        .add_record(&mut writer, &record(1, "reasoning", "existing"))
        .unwrap();
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
    index.publish_generation().unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let generation = fs::read(paths.index.join("CURRENT")).unwrap();
    let (records, rx) = unbounded();
    drop(records);
    let (decision, decisions) = bounded(1);
    decision
        .send(WriterDecision::Commit {
            session_cwds: Vec::new(),
        })
        .unwrap();
    let outcome = writer_loop(
        index,
        rx,
        decisions,
        Vec::new(),
        WriterContext {
            paths: paths.clone(),
            embedding_budget: None,
            input_bytes: Some(0),
            embeddings: true,
            do_backfill_embeddings: false,
            reset_vector_store: false,
            progress: Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], true)),
            model: ModelChoice::gemma(),
            embed_runtime: EmbedRuntimeConfig::default(),
            tool_content_limits: IndexedToolContentLimits::default(),
            reconcile_vector_ids: false,
            scope_targets: Vec::new(),
            opencode_session_cwds: HashMap::new(),
            repositories: Arc::new(crate::repository::RepositoryResolver::default()),
            codex_metadata_checkpoints: HashMap::new(),
            vector_delete_paths: HashSet::new(),
        },
    )
    .unwrap();
    assert_eq!(outcome, WriterOutcome::CheckpointsOnly);
    assert_eq!(fs::read(paths.index.join("CURRENT")).unwrap(), generation);
    assert!(!VectorIndex::exists(&paths.vectors));
}

#[test]
fn replacement_excludes_first_backfill_without_marking_vector_work() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let (replacement, publish) = execution::vector_publication_lease(&paths, false, true).unwrap();
    assert!(!publish);
    assert!(matches!(
        IngestLease::try_acquire_embedding(&paths, "backfill").unwrap(),
        crate::lease::LeaseAttempt::Busy(_)
    ));
    drop(replacement);
    let _worker =
        IngestLease::acquire_embedding(&paths, "backfill", Duration::from_secs(1)).unwrap();
    let (append, publish) = execution::vector_publication_lease(&paths, false, false).unwrap();
    assert!(append.is_none() && !publish);
    assert!(
        execution::vector_publication_lease(&paths, false, true)
            .unwrap_err()
            .is::<crate::lease::EmbeddingBusy>()
    );
}

#[test]
fn replacing_transcript_removes_its_old_vectors() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "original");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut ids = Vec::new();
    index
        .for_each_record(|record| {
            ids.push(record.doc_id);
            Ok(())
        })
        .unwrap();
    let mut vectors = VectorIndex::open_or_create(&paths.vectors, 256, Some("potion")).unwrap();
    for id in &ids {
        vectors.add(*id, &vec![0.1; 256]).unwrap();
    }
    vectors.save().unwrap();
    drop(vectors);
    fs::remove_file(&transcript).unwrap();
    append_claude_message(&transcript, "replacement");
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let vectors = VectorIndex::open(&paths.vectors).unwrap();
    assert!(ids.iter().all(|id| !vectors.contains(*id)));
    assert_eq!(indexed_texts(&paths), ["replacement"]);
}

#[test]
fn enabling_embeddings_backfills_an_unchanged_lexical_index() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    append_claude_message(&source.join("session.jsonl"), "existing searchable message");
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::potion());
    options.claude_sources = vec![source];
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    assert!(!VectorIndex::exists(&paths.vectors));
    options.embeddings = true;
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(report.records_added, 0);
    assert_eq!(report.records_embedded, 1);
    assert_eq!(VectorIndex::open(&paths.vectors).unwrap().len(), 1);
}

#[test]
fn progress_only_append_does_not_skip_missing_embeddings() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "existing searchable message");
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::potion());
    options.claude_sources = vec![source];
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    assert!(!VectorIndex::exists(&paths.vectors));
    // A progress event dirties the transcript but yields no records, so the
    // writer stream is empty while source changes suppress the execution-layer
    // vector coverage check.
    append_claude_progress(&transcript);
    options.embeddings = true;
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(report.records_added, 0);
    assert_eq!(report.records_embedded, 1);
    assert_eq!(VectorIndex::open(&paths.vectors).unwrap().len(), 1);
}

#[test]
fn parser_cancellation_preserves_active_vectors() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    save_vector_store(&paths, "potion", 256);
    let original_pointer =
        fs::read(paths.vectors.join("current.json")).expect("original vector pointer");
    let original_inventory = VectorIndex::inventory(&paths.vectors)
        .expect("original inventory")
        .expect("original vectors");

    let index = open_search_index(&paths);
    let (tx_record, rx_record) = unbounded();
    for offset in 0..crate::embed::DEFAULT_EMBED_BATCH_SIZE {
        tx_record
            .send(record(100 + offset as u64, "user", "staged replacement"))
            .expect("send staged embedding record");
    }
    drop(tx_record);
    let (decision_tx, decision_rx) = bounded(1);
    // This is the decision ingest_all sends when any parser fails.
    decision_tx
        .send(WriterDecision::Cancel)
        .expect("cancel after parser failure");
    let ctx = WriterContext {
        paths: paths.clone(),
        input_bytes: None,
        embedding_budget: None,
        embeddings: true,
        do_backfill_embeddings: false,
        reset_vector_store: true,
        progress: Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], true)),
        model: ModelChoice::potion(),
        embed_runtime: EmbedRuntimeConfig::default(),
        tool_content_limits: IndexedToolContentLimits::default(),
        reconcile_vector_ids: false,
        scope_targets: Vec::new(),
        opencode_session_cwds: HashMap::new(),
        repositories: Arc::new(crate::repository::RepositoryResolver::default()),
        codex_metadata_checkpoints: HashMap::new(),
        vector_delete_paths: HashSet::new(),
    };
    let writer = index.writer().expect("writer");

    let outcome = run_writer_fixture(index, writer, rx_record, decision_rx, Vec::new(), ctx)
        .expect("cancel writer");

    assert_eq!(outcome, WriterOutcome::Cancelled);
    assert_eq!(
        fs::read(paths.vectors.join("current.json")).expect("active vector pointer"),
        original_pointer
    );
    let published = VectorIndex::inventory(&paths.vectors)
        .expect("published inventory")
        .expect("published vectors");
    assert_eq!(published.doc_ids, original_inventory.doc_ids);
    assert_eq!(published.vector_count, original_inventory.vector_count);
}

#[test]
fn record_sender_caps_tool_payloads_but_keeps_plain_text() {
    let limits = IndexedToolContentLimits {
        input_bytes: 1024,
        output_bytes: 2048,
    };
    let plain_text = format!("plain-begin{}plain-end", "w".repeat(4096));
    let plain = record(1, "assistant", &plain_text);

    let mut tool_use = record(
        2,
        "tool_use",
        &format!("input-begin{}input-end", "🦀".repeat(2048)),
    );
    tool_use.tool_input = Some(tool_use.text.clone());
    let mut tool_result = record(
        3,
        "tool_result",
        &format!("output-begin{}output-end", "y".repeat(4096)),
    );
    tool_result.tool_output = Some(tool_result.text.clone());
    let role_only_tool_result = record(
        4,
        "tool_result",
        &format!("role-output-begin{}role-output-end", "z".repeat(4096)),
    );

    let (raw_tx, rx) = unbounded();
    let tx = RecordSender::new(raw_tx, limits);
    tx.send(plain).expect("queue plain record");
    tx.send(tool_use).expect("queue tool-use record");
    tx.send(tool_result).expect("queue tool-result record");
    tx.send(role_only_tool_result)
        .expect("queue role-only tool-result record");
    drop(tx);
    let records = rx.iter().collect::<Vec<_>>();

    assert_eq!(records[0].text, plain_text);
    assert_truncated_content(
        &records[1].text,
        limits.input_bytes,
        "input-begin",
        "input-end",
    );
    assert_truncated_content(
        records[1].tool_input.as_deref().expect("tool input"),
        limits.input_bytes,
        "input-begin",
        "input-end",
    );
    assert_truncated_content(
        &records[2].text,
        limits.output_bytes,
        "output-begin",
        "output-end",
    );
    assert_truncated_content(
        records[2].tool_output.as_deref().expect("tool output"),
        limits.output_bytes,
        "output-begin",
        "output-end",
    );
    assert_truncated_content(
        &records[3].text,
        limits.output_bytes,
        "role-output-begin",
        "role-output-end",
    );
}

fn assert_truncated_content(content: &str, max_bytes: usize, prefix: &str, suffix: &str) {
    assert!(content.len() <= max_bytes);
    assert!(content.starts_with(prefix));
    assert!(content.contains("bytes truncated"));
    assert!(content.ends_with(suffix));
}

fn fresh_scan_cache() -> ScanCache {
    let last_scan_ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time")
        .as_secs();
    ScanCache {
        last_scan_ts,
        file_count: 0,
        total_bytes: 0,
    }
}

#[test]
fn database_races_are_failed_but_successful_inventory_absence_is_confirmed() {
    assert_eq!(
        classify_opencode_database_outcome(None, true, true),
        OpencodeDatabaseOutcome::Failed
    );
    assert_eq!(
        classify_opencode_database_outcome(None, false, true),
        OpencodeDatabaseOutcome::ConfirmedAbsent
    );
    assert_eq!(
        classify_opencode_database_outcome(None, false, false),
        OpencodeDatabaseOutcome::Failed
    );
}

#[test]
fn failed_database_owner_has_priority_over_ready_duplicate() {
    let mut owners = HashMap::new();
    claim_opencode_session_owner(&mut owners, "session".to_string(), "/failed.db");
    claim_opencode_session_owner(&mut owners, "session".to_string(), "/ready.db");
    assert_eq!(
        owners.get("session").map(String::as_str),
        Some("/failed.db")
    );
}

#[test]
fn prepublication_pending_intent_keeps_active_and_deferred_scopes() {
    let active = SessionScope {
        source_path: "/ready.db".to_string(),
        session_id: "active".to_string(),
    };
    let deferred = SessionScope {
        source_path: "/failed.db".to_string(),
        session_id: "deferred".to_string(),
    };
    let scopes = pending_scope_union(
        std::slice::from_ref(&active),
        &[deferred.clone(), active.clone()],
    );
    assert_eq!(scopes, vec![deferred, active]);
}

#[test]
fn no_publish_refresh_retains_deferred_scopes_and_updates_cache_atomically() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let index = save_search_records(&paths, &[record(1, "user", "original")]);
    index.publish_generation_if_uninitialized().unwrap();
    let lease = ingest_lease(&paths);
    IngestState {
        next_doc_id: 2,
        ..Default::default()
    }
    .save_with_lease(&paths.state.join("ingest.json"), &lease)
    .unwrap();
    let first = SessionScope {
        source_path: "/deferred-a.db".to_string(),
        session_id: "a".to_string(),
    };
    let second = SessionScope {
        source_path: "/deferred-b.db".to_string(),
        session_id: "b".to_string(),
    };
    PendingIngest {
        next_doc_id: 50,
        source_paths: Vec::new(),
        session_scopes: vec![second.clone(), first.clone(), second.clone()],
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_ingest_path(&paths), &lease)
    .unwrap();
    let options = ingest_options(false, ModelChoice::gemma());
    let index = open_search_index(&paths);
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(report.records_added, 0);
    assert_eq!(indexed_texts(&paths), ["original"]);
    let header = CheckpointReader::open(&paths.state.join("ingest.json"))
        .unwrap()
        .header()
        .unwrap();
    assert_eq!(header.next_doc_id, 50);
    assert!(header.scan_cache.is_fresh(3600));
    assert_eq!(header.scan_cache.file_count, 0);
    assert_eq!(
        header.pending,
        Some(PendingIngest {
            next_doc_id: 50,
            source_paths: Vec::new(),
            session_scopes: vec![first, second],
            vector_delete_paths: Vec::new(),
            vector_publication: false,
            embedding_publication: Some(false),
        })
    );
    assert!(!pending_ingest_path(&paths).exists());
}

#[test]
fn first_opencode_replay_only_removes_a_confirmed_missing_database() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("opencode");
    let _env = EnvVarGuard::set_os(&[("OPENCODE_DATA_DIR", Some(root.as_os_str()))]);
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_opencode = true;
    let mut message = record(1, "user", "interrupted");
    message.source = SourceKind::Opencode;
    message.source_path = root.join("opencode.db").to_string_lossy().into_owned();
    let scope = SessionScope {
        source_path: message.source_path.clone(),
        session_id: message.session_id.clone(),
    };
    let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    let mut writer = index.writer().unwrap();
    index.add_record(&mut writer, &message).unwrap();
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
    index.publish_generation().unwrap();
    save_vector_store(&paths, "fixture", 3);
    let pointer = fs::read(paths.vectors.join("current.json")).unwrap();
    IngestState::default()
        .save_with_lease(&paths.state.join("ingest.json"), &lease)
        .unwrap();
    PendingIngest {
        next_doc_id: 2,
        source_paths: vec![],
        vector_delete_paths: vec![],
        session_scopes: vec![scope.clone()],
        vector_publication: true,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_ingest_path(&paths), &lease)
    .unwrap();
    let refresh = || {
        let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap();
    };
    refresh();
    assert_eq!(indexed_texts(&paths), ["interrupted"]);
    assert_eq!(
        fs::read(paths.vectors.join("current.json")).unwrap(),
        pointer
    );
    assert_eq!(
        PendingIngest::load(&pending_ingest_path(&paths))
            .unwrap()
            .unwrap()
            .session_scopes,
        [scope]
    );
    fs::create_dir(&root).unwrap();
    refresh();
    assert!(indexed_texts(&paths).is_empty());
    assert!(VectorIndex::open(&paths.vectors).unwrap().is_empty());
    assert!(
        PendingIngest::load(&pending_ingest_path(&paths))
            .unwrap()
            .is_none()
    );
}

#[test]
fn pending_session_scopes_retain_database_state_for_recovery() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let database_path = temp
        .path()
        .join("opencode.db")
        .to_string_lossy()
        .to_string();
    let scope = SessionScope {
        source_path: database_path.clone(),
        session_id: "session".to_string(),
    };
    let mut state = IngestState::default();
    state.opencode_databases.insert(
        database_path.clone(),
        crate::state::OpencodeDatabaseState {
            owned_session_ids: ["session".to_string()].into_iter().collect(),
            ..Default::default()
        },
    );
    let lease = ingest_lease(&paths);
    PendingIngest {
        next_doc_id: 1,
        source_paths: Vec::new(),
        session_scopes: vec![scope],
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_ingest_path(&paths), &lease)
    .unwrap();
    let state_path = paths.state.join("ingest.json");
    state.save_with_lease(&state_path, &lease).unwrap();
    let mut state = CheckpointSession::open(&state_path, &lease, false, None).unwrap();
    prepare_pending_ingest_recovery(&mut state).expect("pending recovery");
    assert!(state.opencode_databases.contains_key(&database_path));

    PendingIngest::clear_with_lease(&pending_ingest_path(&paths), &lease).unwrap();
    PendingIngest {
        next_doc_id: 1,
        source_paths: vec![database_path.clone()],
        session_scopes: Vec::new(),
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_ingest_path(&paths), &lease)
    .unwrap();
    prepare_pending_ingest_recovery(&mut state).expect("full-path pending recovery");
    state
        .commit_intent(&PendingIngest {
            next_doc_id: 1,
            source_paths: vec![database_path.clone()],
            session_scopes: Vec::new(),
            vector_delete_paths: Vec::new(),
            vector_publication: false,
            embedding_publication: Some(false),
        })
        .unwrap();
    prepare_pending_ingest_recovery(&mut state).expect("full-path pending recovery");
    assert!(!state.opencode_databases.contains_key(&database_path));
}

#[test]
fn opencode_v2_discovery_persists_session_cursors() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("opencode.db");
    let db = rusqlite::Connection::open(&db_path).unwrap();
    db.execute_batch(
        "CREATE TABLE session (
            id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT,
            time_created INTEGER, time_updated INTEGER
         );
         CREATE TABLE message (
            id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT
         );
         CREATE TABLE part (
            id TEXT PRIMARY KEY, message_id TEXT, data TEXT
         );
         CREATE TABLE event (id TEXT NOT NULL, aggregate_id TEXT NOT NULL);
         CREATE TABLE session_v2 (
            id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT NOT NULL,
            time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL
         );
         CREATE TABLE session_message (
            id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
            seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
            time_updated INTEGER NOT NULL, data TEXT NOT NULL
         );
         INSERT INTO session VALUES ('s_child', NULL, '/repo', 1, 2);
         INSERT INTO message VALUES ('m_1', 's_child', 100, '{\"role\":\"assistant\"}');
         INSERT INTO part VALUES ('p_1', 'm_1', '{\"type\":\"text\",\"text\":\"hi\"}');
         INSERT INTO event VALUES ('e_1', 's_child');
         INSERT INTO session_v2 VALUES ('s_child', NULL, '/repo', 1, 200);
         INSERT INTO session_message VALUES ('sm_1', 's_child', 'user', 1, 100, 100, '{\"text\":\"hello\"}');
         INSERT INTO session_message VALUES ('sm_2', 's_child', 'assistant', 2, 200, 200, '{\"text\":\"hi\"}');",
    )
    .unwrap();
    drop(db);

    let _env = EnvVarGuard::set_os(&[("OPENCODE_DATA_DIR", Some(temp.path().as_os_str()))]);
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = open_search_index(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_opencode = true;
    let state_path = paths.state.join("ingest.json");
    let mut state = CheckpointSession::open(&state_path, &lease, true, None).unwrap();
    let next_doc_id = Arc::new(AtomicU64::new(1));

    let discovery = discovery::discover_opencode(
        &paths,
        &index,
        &options,
        None,
        &mut state,
        &None,
        &next_doc_id,
    )
    .unwrap()
    .expect("opencode discovery");

    // The discovery write-through must copy the scan's per-session cursors verbatim so the next
    // incremental run can detect in-place `session_message` changes.
    let key = db_path.to_string_lossy().to_string();
    let persisted = discovery
        .database_states
        .get(&key)
        .expect("persisted database state");
    assert_eq!(
        persisted.parser_version,
        crate::sources::opencode::DATABASE_STATE_VERSION
    );
    assert!(persisted.owned_session_ids.contains("s_child"));
    assert_eq!(
        persisted.session_cursors["s_child"],
        crate::state::OpencodeSessionCursor {
            max_seq: 2,
            max_time_updated: 200,
            row_count: 2,
            event_sequence: None,
        }
    );
}

#[test]
fn stale_opencode_spools_are_cleaned_without_touching_other_state() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let stale = paths.state.join(format!("{OPENCODE_SPOOL_PREFIX}stale"));
    let unrelated = paths.state.join("unrelated");
    fs::write(&stale, b"stale").unwrap();
    fs::write(&unrelated, b"keep").unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    ingest_all(
        &paths,
        &index,
        &ingest_options(false, ModelChoice::default()),
        &ingest_lease(&paths),
    )
    .unwrap();
    assert!(!stale.exists());
    assert_eq!(fs::read(unrelated).unwrap(), b"keep");
}

#[test]
fn empty_index_rebuild_persists_cleared_database_state() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let database_path = temp
        .path()
        .join("opencode.db")
        .to_string_lossy()
        .to_string();
    let mut state = IngestState {
        next_doc_id: 57,
        ..IngestState::default()
    };
    state.opencode_databases.insert(
        database_path,
        crate::state::OpencodeDatabaseState::default(),
    );
    state.save(&paths.state.join("ingest.json")).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    ingest_all(
        &paths,
        &index,
        &ingest_options(false, ModelChoice::default()),
        &ingest_lease(&paths),
    )
    .unwrap();
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert!(state.opencode_databases.is_empty());
    assert_eq!(state.next_doc_id, 57);
}

#[test]
fn recovery_finishes_last_record_deletion_with_other_file_checkpoints() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "only message");
    let progress = source.join("progress.jsonl");
    append_claude_progress(&progress);
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let before = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(before.files.len(), 2);
    let mut vectors = VectorIndex::open_or_create(&paths.vectors, 3, Some("fixture")).unwrap();
    index
        .for_each_record(|record| vectors.add(record.doc_id, &[0.25, 0.5, 0.75]))
        .unwrap();
    assert_eq!(vectors.len(), 1);
    vectors.save().unwrap();
    drop(vectors);

    // Last record deleted and CURRENT flipped, but vectors still point to
    // the old generation. The progress-only file keeps its checkpoint.
    fs::remove_file(&transcript).unwrap();
    let path = transcript.to_string_lossy().into_owned();
    PendingIngest {
        next_doc_id: before.next_doc_id,
        source_paths: vec![path.clone()],
        vector_delete_paths: vec![path.clone()],
        session_scopes: vec![],
        vector_publication: true,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_ingest_path(&paths), &lease)
    .unwrap();
    let interrupted = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    let mut writer = interrupted.writer().unwrap();
    interrupted.delete_by_source_path(&mut writer, &path);
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
    interrupted.publish_generation().unwrap();

    let recovery = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    assert_eq!(recovery.doc_count().unwrap(), 0);
    ingest_all(&paths, &recovery, &options, &lease).unwrap();
    assert!(VectorIndex::open(&paths.vectors).unwrap().is_empty());
    assert!(
        PendingIngest::load(&pending_ingest_path(&paths))
            .unwrap()
            .is_none()
    );
    let after = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(after.files.len(), 1);
    assert!(after.files.contains_key(progress.to_str().unwrap()));
}

#[test]
fn replay_of_the_only_file_cannot_discard_vectors_when_current_is_missing() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "original");
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    drop(index);
    save_vector_store(&paths, "fixture", 3);
    let pointer = fs::read(paths.vectors.join("current.json")).unwrap();
    append_claude_message(&transcript, "append");
    let pending = PendingIngest {
        next_doc_id: 3,
        source_paths: vec![transcript.to_string_lossy().into_owned()],
        vector_delete_paths: vec![],
        session_scopes: vec![],
        vector_publication: false,
        embedding_publication: Some(false),
    };
    pending
        .save_with_lease(&pending_ingest_path(&paths), &lease)
        .unwrap();
    fs::remove_file(paths.index.join("CURRENT")).unwrap();
    let empty = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    let error = ingest_all(&paths, &empty, &options, &lease).unwrap_err();
    assert!(error.to_string().contains("refusing to discard"));
    assert_eq!(
        fs::read(paths.vectors.join("current.json")).unwrap(),
        pointer
    );
    assert_eq!(
        PendingIngest::load(&pending_ingest_path(&paths)).unwrap(),
        Some(pending)
    );
}

#[test]
fn empty_index_recovery_preserves_existing_vectors_and_checkpoint() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut state = IngestState {
        next_doc_id: 57,
        ..IngestState::default()
    };
    state.opencode_databases.insert(
        "previous.db".into(),
        crate::state::OpencodeDatabaseState::default(),
    );
    state.save(&paths.state.join("ingest.json")).unwrap();
    let mut vectors = VectorIndex::open_or_create(&paths.vectors, 3, Some("fixture")).unwrap();
    vectors.add(56, &[0.25, 0.5, 0.75]).unwrap();
    vectors.save().unwrap();
    let pointer = fs::read(paths.vectors.join("current.json")).unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let error = ingest_all(
        &paths,
        &index,
        &ingest_options(false, ModelChoice::default()),
        &ingest_lease(&paths),
    )
    .unwrap_err();
    assert!(error.to_string().contains("refusing to discard"));
    // A pending deletion alone cannot vouch for a missing lexical generation.
    let lease = ingest_lease(&paths);
    let pending = PendingIngest {
        next_doc_id: 57,
        source_paths: vec!["deleted.jsonl".into()],
        vector_delete_paths: vec!["deleted.jsonl".into()],
        session_scopes: vec![],
        vector_publication: true,
        embedding_publication: Some(false),
    };
    pending
        .save_with_lease(&pending_ingest_path(&paths), &lease)
        .unwrap();
    let error = ingest_all(
        &paths,
        &index,
        &ingest_options(false, ModelChoice::default()),
        &lease,
    )
    .unwrap_err();
    assert!(error.to_string().contains("refusing to discard"));
    assert_eq!(
        PendingIngest::load(&pending_ingest_path(&paths)).unwrap(),
        Some(pending)
    );
    assert_eq!(
        fs::read(paths.vectors.join("current.json")).unwrap(),
        pointer
    );
    assert!(VectorIndex::open(&paths.vectors).unwrap().contains(56));
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert!(state.opencode_databases.contains_key("previous.db"));
    assert_eq!(state.next_doc_id, 57);
}

#[test]
fn modern_opencode_database_ingests_once_and_skips_noop_hydration() {
    use tantivy::Directory;

    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let db_path = tmp.path().join("opencode.db");
    let db = rusqlite::Connection::open(&db_path).expect("open OpenCode fixture");
    db.execute_batch(
            "CREATE TABLE session (
                id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT,
                time_created INTEGER, time_updated INTEGER
             );
             CREATE TABLE message (
                id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT
             );
             CREATE TABLE part (
                id TEXT PRIMARY KEY, message_id TEXT, data TEXT
             );
             CREATE TABLE event (id TEXT NOT NULL, aggregate_id TEXT NOT NULL);
             INSERT INTO session VALUES ('ses_db-session', NULL, '/tmp', 1, 2);
             INSERT INTO message VALUES ('db-message', 'ses_db-session', 3, '{\"role\":\"assistant\"}');
             INSERT INTO part VALUES ('db-part', 'db-message', '{\"type\":\"text\",\"text\":\"before\"}');
             INSERT INTO event VALUES ('db-event-1', 'ses_db-session');",
        )
        .expect("write OpenCode fixture");
    drop(db);
    let _env = EnvVarGuard::set_os(&[("OPENCODE_DATA_DIR", Some(tmp.path().as_os_str()))]);
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure paths");
    let index = open_search_index(&paths);
    let legacy_path = tmp.path().join("storage/message/ses_db-session");
    fs::create_dir_all(&legacy_path).expect("create legacy session");
    let mut legacy_record = record(900, "user", "legacy copy");
    legacy_record.source = SourceKind::Opencode;
    legacy_record.session_id = "ses_db-session".to_string();
    legacy_record.source_path = legacy_path.to_string_lossy().to_string();
    let mut seed_writer = index.writer().expect("open seed writer");
    index
        .add_record(&mut seed_writer, &legacy_record)
        .expect("seed legacy record");
    seed_writer.commit().expect("commit legacy record");
    drop(seed_writer);
    let mut vectors = VectorIndex::open_or_create(&paths.vectors, 4, Some("fixture"))
        .expect("create legacy vector");
    vectors
        .add(legacy_record.doc_id, &[1.0, 0.0, 0.0, 0.0])
        .expect("seed legacy vector");
    vectors.save().expect("save legacy vector");
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_opencode = true;

    IngestState {
        next_doc_id: 901,
        ..IngestState::default()
    }
    .save_with_lease(&paths.state.join("ingest.json"), &ingest_lease(&paths))
    .unwrap();
    let first = ingest_all(&paths, &index, &options, &ingest_lease(&paths));
    assert_eq!(first.expect("initial database ingest").records_added, 1);
    let source_path = db_path.to_string_lossy().to_string();
    let records = index
        .records_by_session_id("ses_db-session")
        .expect("database records");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].source_path, source_path);
    assert_eq!(records[0].text, "before");
    assert!(
        !VectorIndex::inventory(&paths.vectors)
            .expect("inspect legacy vector removal")
            .expect("legacy vectors")
            .doc_ids
            .contains(&legacy_record.doc_id)
    );
    let analytics = crate::analytics::AnalyticsStore::open_read_only(analytics_path(&paths.state))
        .expect("open analytics");
    let sessions = analytics
        .query_sessions(
            Some(crate::types::SourceFilter::Opencode),
            None,
            None,
            crate::analytics::ProjectGrouping::Flat,
            None,
        )
        .expect("query analytics");
    assert_eq!(sessions[0].cwd.as_deref(), Some("/tmp"));

    let metadata_before = index
        .index
        .directory()
        .atomic_read(Path::new("meta.json"))
        .unwrap();
    let second = ingest_all(&paths, &index, &options, &ingest_lease(&paths));
    assert_eq!(second.expect("no-op database ingest").records_added, 0);
    assert_eq!(
        metadata_before,
        index
            .index
            .directory()
            .atomic_read(Path::new("meta.json"))
            .unwrap()
    );

    let mut analytics_writer = AnalyticsWriter::open(analytics_path(&paths.state)).unwrap();
    analytics_writer.record(&legacy_record).unwrap();
    analytics_writer.flush().unwrap();
    assert!(
        analytics
            .source_paths(&HashSet::from([legacy_record.source_path.clone()]))
            .unwrap()
            .contains(legacy_path.to_str().unwrap())
    );
    assert!(
        index
            .doc_ids_by_source_path(legacy_path.to_str().unwrap())
            .unwrap()
            .is_empty()
    );
    ingest_all(&paths, &index, &options, &ingest_lease(&paths)).unwrap();
    assert!(
        !analytics
            .source_paths(&HashSet::from([legacy_record.source_path.clone()]))
            .unwrap()
            .contains(legacy_path.to_str().unwrap())
    );
    let cleaned = index
        .index
        .directory()
        .atomic_read(Path::new("meta.json"))
        .unwrap();
    ingest_all(&paths, &index, &options, &ingest_lease(&paths)).unwrap();
    assert_eq!(
        cleaned,
        index
            .index
            .directory()
            .atomic_read(Path::new("meta.json"))
            .unwrap()
    );

    let db = rusqlite::Connection::open(&db_path).expect("reopen OpenCode fixture");
    db.execute(
        "UPDATE part SET data = '{\"type\":\"text\",\"text\":\"without event\"}'",
        [],
    )
    .expect("update part without event");
    drop(db);
    let third = ingest_all(&paths, &index, &options, &ingest_lease(&paths));
    assert_eq!(
        third.expect("unchanged event cursor ingest").records_added,
        0
    );
    assert_eq!(
        index.records_by_session_id("ses_db-session").unwrap()[0].text,
        "before"
    );
    let doc_id = index.records_by_session_id("ses_db-session").unwrap()[0].doc_id;
    let mut vectors = VectorIndex::open_or_create(&paths.vectors, 4, Some("fixture"))
        .expect("create fixture vectors");
    vectors
        .add(doc_id, &[1.0, 0.0, 0.0, 0.0])
        .expect("seed fixture vector");
    vectors.save().expect("save fixture vector");

    let db = rusqlite::Connection::open(&db_path).expect("reopen OpenCode fixture");
    db.execute_batch(
        "UPDATE part SET data = '{\"type\":\"text\",\"text\":\"after event\"}';
             INSERT INTO event VALUES ('db-event-2', 'ses_db-session');",
    )
    .expect("update OpenCode fixture");
    drop(db);
    let fourth = ingest_all(&paths, &index, &options, &ingest_lease(&paths));
    assert_eq!(fourth.expect("event database ingest").records_added, 1);
    let records = index
        .records_by_session_id("ses_db-session")
        .expect("updated records");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].text, "after event");
    assert!(
        VectorIndex::inventory(&paths.vectors)
            .expect("inspect updated vectors")
            .expect("fixture vectors")
            .doc_ids
            .is_empty()
    );

    fs::remove_dir_all(&legacy_path).expect("remove legacy fallback");
    let unrelated_source = tmp.path().join("claude");
    fs::create_dir_all(&unrelated_source).expect("create unrelated source");
    fs::write(
            unrelated_source.join("unrelated.jsonl"),
            r#"{"type":"user","uuid":"unrelated","sessionId":"unrelated-session","timestamp":"2026-08-08T11:00:00Z","message":{"content":"unrelated source"}}
"#,
        )
        .expect("write unrelated source");
    options.claude_sources = vec![unrelated_source];
    PendingIngest {
        next_doc_id: 1,
        source_paths: Vec::new(),
        session_scopes: vec![SessionScope {
            source_path: source_path.clone(),
            session_id: "ses_db-session".to_string(),
        }],
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_ingest_path(&paths), &ingest_lease(&paths))
    .expect("save pending database scope");
    fs::write(&db_path, b"corrupt OpenCode database").expect("corrupt OpenCode database");
    ingest_all(&paths, &index, &options, &ingest_lease(&paths))
        .expect("failed database falls back safely");
    assert_eq!(index.doc_count().expect("remaining document count"), 2);
    assert_eq!(
        index.records_by_session_id("ses_db-session").unwrap()[0].text,
        "after event"
    );
    let state = IngestState::load(&paths.state.join("ingest.json")).expect("load ingest state");
    assert!(
        state.opencode_databases.contains_key(&source_path),
        "failed database state must be preserved"
    );
    let pending = PendingIngest::load(&pending_ingest_path(&paths))
        .expect("load deferred scope")
        .expect("deferred scope marker");
    assert_eq!(pending.source_paths, Vec::<String>::new());
    assert_eq!(pending.session_scopes.len(), 1);

    fs::remove_file(&db_path).expect("remove corrupt database");
    let db = rusqlite::Connection::open(&db_path).expect("recreate OpenCode fixture");
    db.execute_batch(
            "CREATE TABLE session (
                id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT,
                time_created INTEGER, time_updated INTEGER
             );
             CREATE TABLE message (
                id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT
             );
             CREATE TABLE part (
                id TEXT PRIMARY KEY, message_id TEXT, data TEXT
             );
             CREATE TABLE event (id TEXT NOT NULL, aggregate_id TEXT NOT NULL);
             INSERT INTO session VALUES ('ses_db-session', NULL, '/recovered', 2, 3);
             INSERT INTO message VALUES ('recovered-message', 'ses_db-session', 4, '{\"role\":\"assistant\"}');
             INSERT INTO part VALUES ('recovered-part', 'recovered-message', '{\"type\":\"text\",\"text\":\"recovered\"}');
             INSERT INTO session VALUES ('ses_reappeared', NULL, '/reappeared', 4, 5);
             INSERT INTO message VALUES ('reappeared-message', 'ses_reappeared', 6, '{\"role\":\"assistant\"}');
             INSERT INTO part VALUES ('reappeared-part', 'reappeared-message', '{\"type\":\"text\",\"text\":\"reappeared\"}');
             INSERT INTO event VALUES ('reappeared-event', 'ses_reappeared');",
        )
        .expect("write reappeared OpenCode fixture");
    drop(db);
    ingest_all(&paths, &index, &options, &ingest_lease(&paths))
        .expect("reappeared database cold hydration");
    let records = index
        .records_by_session_id("ses_reappeared")
        .expect("reappeared database records");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].text, "reappeared");
    assert_eq!(
        index.records_by_session_id("ses_db-session").unwrap()[0].text,
        "recovered"
    );
    let state = IngestState::load(&paths.state.join("ingest.json")).expect("load ingest state");
    assert!(state.opencode_databases.contains_key(&source_path));
    assert!(
        PendingIngest::load(&pending_ingest_path(&paths))
            .expect("load resolved scope")
            .is_none()
    );

    fs::remove_file(&db_path).expect("remove unavailable database");
    ingest_all(&paths, &index, &options, &ingest_lease(&paths))
        .expect("confirmed-absent database cleanup");
    assert_eq!(index.doc_count().expect("remaining document count"), 1);
    let state = IngestState::load(&paths.state.join("ingest.json")).expect("load ingest state");
    assert!(!state.opencode_databases.contains_key(&source_path));
}

#[test]
fn opencode_live_database_reclaims_archived_session_on_targeted_refresh() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let live = temp.path().join("live");
    let archive = temp.path().join("archive");
    let _env = EnvVarGuard::set_os(&[("OPENCODE_DATA_DIR", Some(live.as_os_str()))]);
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = open_search_index(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_opencode = true;
    options.extra_paths.opencode_paths = vec![archive.to_string_lossy().into_owned()];
    let seed = |root: &Path| {
        fs::create_dir_all(root).unwrap();
        let path = root.join("opencode.db");
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(
                r#"CREATE TABLE session_v2 (id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT,
                time_created INTEGER, time_updated INTEGER);
            CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT,
                seq INTEGER, time_created INTEGER, time_updated INTEGER, data TEXT);
            INSERT INTO session_v2 VALUES ('ses_shared', NULL, '/repo', 10, 100);
            INSERT INTO session_message VALUES ('m', 'ses_shared', 'user', 1, 100, 100,
                '{"text":"shared message"}');"#,
            )
            .unwrap();
        path
    };
    let check_owner = |path: &Path| {
        let records = index.records_by_session_id("ses_shared").unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(Path::new(&records[0].source_path), path);
    };
    let archived = seed(&archive);
    ingest_all(&paths, &index, &options, &lease).unwrap();
    check_owner(&archived);

    // The archive sorts first alphabetically, but the live store has priority.
    let current = seed(&live);
    for hint in [&current, &archived] {
        ingest_dirty(
            &paths,
            &index,
            &options,
            &lease,
            &HashSet::from([hint.clone()]),
        )
        .unwrap();
        check_owner(&current);
    }
    fs::remove_file(&current).unwrap();
    ingest_dirty(&paths, &index, &options, &lease, &HashSet::from([current])).unwrap();
    check_owner(&archived);
}

#[test]
fn opencode_v2_dispatch_hydrates_v2_only_session_and_rescan_is_noop() {
    use tantivy::Directory;

    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let db_path = tmp.path().join("opencode.db");
    let db = rusqlite::Connection::open(&db_path).expect("open OpenCode v2 fixture");
    db.execute_batch(
        "CREATE TABLE session (
            id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT,
            time_created INTEGER, time_updated INTEGER
         );
         CREATE TABLE message (
            id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT
         );
         CREATE TABLE part (
            id TEXT PRIMARY KEY, message_id TEXT, data TEXT
         );
         CREATE TABLE event (id TEXT NOT NULL, aggregate_id TEXT NOT NULL);
         CREATE TABLE session_v2 (
            id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT NOT NULL,
            time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL
         );
         CREATE TABLE session_message (
            id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL,
            seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
            time_updated INTEGER NOT NULL, data TEXT NOT NULL
         );
         CREATE TABLE event_sequence (aggregate_id TEXT PRIMARY KEY, seq INTEGER NOT NULL);
         INSERT INTO session_v2 VALUES ('s_empty', NULL, '/repo/v2', 1, 1);
         INSERT INTO event_sequence VALUES ('s_empty', -1);
         INSERT INTO session_v2 VALUES ('s_v2only', NULL, '/repo/v2', 1, 200);
         INSERT INTO session_message VALUES ('sm_user', 's_v2only', 'user', 1, 100, 100, '{\"text\":\"v2 only queryable\"}');
         INSERT INTO session_message VALUES ('sm_assistant', 's_v2only', 'assistant', 2, 200, 200, '{\"content\":[{\"type\":\"text\",\"text\":\"assistant reply\"},{\"type\":\"tool\",\"name\":\"bash\",\"state\":{\"input\":{\"cmd\":\"ls\"},\"metadata\":{\"output\":\"ok\"}}}]}');",
    )
    .expect("write OpenCode v2 fixture");
    drop(db);
    let _env = EnvVarGuard::set_os(&[("OPENCODE_DATA_DIR", Some(tmp.path().as_os_str()))]);
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure paths");
    let index = open_search_index(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_opencode = true;

    let first = ingest_all(&paths, &index, &options, &ingest_lease(&paths));
    assert_eq!(first.expect("initial v2 ingest").records_added, 3);
    assert!(
        index
            .records_by_session_id("s_empty")
            .expect("empty session records")
            .is_empty()
    );
    let records = index
        .records_by_session_id("s_v2only")
        .expect("v2-only records");
    assert_eq!(records.len(), 3);
    assert!(
        records
            .iter()
            .any(|record| record.text == "v2 only queryable")
    );
    assert!(
        records
            .iter()
            .any(|record| record.text == "assistant reply")
    );
    assert!(
        records
            .iter()
            .any(|record| record.tool_name.as_deref() == Some("bash"))
    );

    let metadata_before = index
        .index
        .directory()
        .atomic_read(Path::new("meta.json"))
        .unwrap();
    let second = ingest_all(&paths, &index, &options, &ingest_lease(&paths));
    assert_eq!(second.expect("no-op v2 rescan").records_added, 0);
    assert_eq!(
        metadata_before,
        index
            .index
            .directory()
            .atomic_read(Path::new("meta.json"))
            .unwrap()
    );

    let db = rusqlite::Connection::open(&db_path).unwrap();
    db.execute_batch(
        "UPDATE event_sequence SET seq = 0 WHERE aggregate_id = 's_empty';
         INSERT INTO session_message VALUES ('sm_first', 's_empty', 'user', 0, 300, 300, '{\"text\":\"first message queryable\"}');",
    )
    .unwrap();
    drop(db);
    let third = ingest_all(&paths, &index, &options, &ingest_lease(&paths));
    assert_eq!(third.expect("first message ingest").records_added, 1);
    let records = index.records_by_session_id("s_empty").unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].text, "first message queryable");
}

#[test]
fn opencode_shared_history_revert_and_session_deletion_remove_indexed_records() {
    let _guard = env_lock();
    for separate_session_table in [true, false] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("opencode.db");
        let db = rusqlite::Connection::open(&db_path).expect("open shared history fixture");
        // Keep stale rows after metadata deletion to exercise inventory ownership,
        // independently of whether this database's connection enables cascades.
        db.execute_batch("PRAGMA foreign_keys = OFF;")
            .expect("retain frozen legacy rows");
        db.execute_batch(include_str!(
            "../../tests/fixtures/opencode/upstream-5a833585.sql"
        ))
        .expect("load pinned upstream schema");
        db.execute_batch(
            "INSERT INTO project (id, worktree, time_created, time_updated, sandboxes)
             VALUES ('project', '/repo/shared', 1, 1, '[]');
             INSERT INTO session
                (id, project_id, slug, directory, title, version, time_created, time_updated)
             VALUES ('ses_shared', 'project', 'ses_shared', '/repo/shared', 'ses_shared', '2', 1, 300);",
        )
        .expect("insert session metadata");
        if separate_session_table {
            db.execute_batch("CREATE TABLE session_v2 AS SELECT * FROM session;")
                .expect("create older metadata layout");
        }
        for (id, seq, text) in [
            ("msg_1", 1, "retained history"),
            ("msg_2", 2, "reverted middle history"),
            ("msg_3", 3, "reverted tail history"),
        ] {
            db.execute(
                "INSERT INTO message VALUES (?1, 'ses_shared', ?2, ?2, ?3)",
                rusqlite::params![id, seq * 100, r#"{"role":"user"}"#],
            )
            .expect("insert frozen legacy message");
            db.execute(
                "INSERT INTO part VALUES (?1, ?1, 'ses_shared', ?2, ?2, ?3)",
                rusqlite::params![
                    id,
                    seq * 100,
                    serde_json::json!({"type": "text", "text": text}).to_string()
                ],
            )
            .expect("insert frozen legacy part");
            db.execute(
                "INSERT INTO session_message VALUES (?1, 'ses_shared', 'user', ?2, ?3, ?3, ?4)",
                rusqlite::params![
                    id,
                    seq,
                    seq * 100,
                    serde_json::json!({"text": text}).to_string()
                ],
            )
            .expect("insert projected message");
            let legacy_session = tmp.path().join("storage/message/ses_shared");
            let legacy_parts = tmp.path().join("storage/part").join(id);
            fs::create_dir_all(&legacy_session).expect("create frozen JSON session");
            fs::create_dir_all(&legacy_parts).expect("create frozen JSON parts");
            fs::write(
                legacy_session.join(format!("{id}.json")),
                serde_json::json!({
                    "id": id,
                    "sessionID": "ses_shared",
                    "role": "user",
                    "time": {"created": seq * 100},
                    "tokens": {"input": 7, "output": 3}
                })
                .to_string(),
            )
            .expect("write frozen JSON message");
            fs::write(
                legacy_parts.join("part.json"),
                serde_json::json!({"type": "text", "text": text}).to_string(),
            )
            .expect("write frozen JSON part");
        }
        let _env = EnvVarGuard::set_os(&[("OPENCODE_DATA_DIR", Some(tmp.path().as_os_str()))]);
        assert_eq!(
            crate::sources::opencode::usage_files(),
            vec![db_path.clone()]
        );
        let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
        paths.ensure_dirs().expect("ensure paths");
        let index = open_search_index(&paths);
        let mut options = ingest_options(false, ModelChoice::gemma());
        options.include_opencode = true;
        ingest_all(&paths, &index, &options, &ingest_lease(&paths)).expect("initial ingest");
        assert_eq!(index.records_by_session_id("ses_shared").unwrap().len(), 3);

        // OpenCode's committed revert removes only the projection tail. The frozen
        // legacy messages remain and must never be used to fill the missing IDs.
        db.execute("DELETE FROM session_message WHERE seq > 1", [])
            .expect("commit projected revert");
        ingest_all(&paths, &index, &options, &ingest_lease(&paths)).expect("ingest revert");
        let records = index.records_by_session_id("ses_shared").unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].text, "retained history");

        let cold_paths = Paths::new(Some(tmp.path().join("cold-memex"))).expect("cold paths");
        cold_paths.ensure_dirs().expect("ensure cold paths");
        let cold_index = open_search_index(&cold_paths);
        ingest_all(
            &cold_paths,
            &cold_index,
            &options,
            &ingest_lease(&cold_paths),
        )
        .expect("cold ingest after revert");
        let records = cold_index.records_by_session_id("ses_shared").unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].text, "retained history");

        let metadata_table = if separate_session_table {
            "session_v2"
        } else {
            "session"
        };
        db.execute(
            &format!("DELETE FROM {metadata_table} WHERE id = 'ses_shared'"),
            [],
        )
        .expect("delete projected session");
        ingest_all(&paths, &index, &options, &ingest_lease(&paths)).expect("ingest deletion");
        assert_eq!(index.doc_count().unwrap(), 0);

        let deleted_paths =
            Paths::new(Some(tmp.path().join("deleted-memex"))).expect("deleted session paths");
        deleted_paths.ensure_dirs().expect("ensure deleted paths");
        let deleted_index = open_search_index(&deleted_paths);
        ingest_all(
            &deleted_paths,
            &deleted_index,
            &options,
            &ingest_lease(&deleted_paths),
        )
        .expect("cold ingest after deletion");
        assert_eq!(deleted_index.doc_count().unwrap(), 0);
        assert_eq!(
            db.query_row("SELECT count(*) FROM message", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            3,
            "legacy rows stayed frozen throughout the regression"
        );
        assert_eq!(
            crate::sources::opencode::usage_files(),
            vec![db_path.clone()]
        );

        // A standalone JSON root is still supported. Removing the authoritative
        // database from discovery makes the same fixture valid legacy input.
        drop(db);
        fs::rename(&db_path, tmp.path().join("archived.sqlite"))
            .expect("remove authoritative database from discovery");
        assert_eq!(crate::sources::opencode::usage_files().len(), 3);
        let legacy_paths = Paths::new(Some(tmp.path().join("legacy-memex"))).expect("legacy paths");
        legacy_paths.ensure_dirs().expect("ensure legacy paths");
        let legacy_index = open_search_index(&legacy_paths);
        ingest_all(
            &legacy_paths,
            &legacy_index,
            &options,
            &ingest_lease(&legacy_paths),
        )
        .expect("ingest standalone JSON root");
        assert_eq!(
            legacy_index
                .records_by_session_id("ses_shared")
                .unwrap()
                .len(),
            3
        );
    }
}

#[test]
fn cursor_session_id_uses_agent_transcripts_session_directory() {
    let path = Path::new(
        "/Users/nico/.cursor/projects/-Users-nico-Code-memex/agent-transcripts/\
             11111111-1111-1111-1111-111111111111/\
             11111111-1111-1111-1111-111111111111.jsonl",
    );

    assert_eq!(
        crate::sources::cursor::session_id_from_path(path),
        "11111111-1111-1111-1111-111111111111"
    );
}

#[test]
fn cursor_session_id_strips_direct_transcript_extension() {
    let path = Path::new(
        "/Users/nico/.cursor/projects/-Users-nico-Code-memex/agent-transcripts/\
             11111111-1111-1111-1111-111111111111.jsonl",
    );

    assert_eq!(
        crate::sources::cursor::session_id_from_path(path),
        "11111111-1111-1111-1111-111111111111"
    );
}

#[test]
fn cursor_session_id_uses_parent_session_for_subagent_transcripts() {
    let path = Path::new(
        "/Users/nico/.cursor/projects/-Users-nico-Code-memex/agent-transcripts/\
             11111111-1111-1111-1111-111111111111/subagents/\
             22222222-2222-2222-2222-222222222222.jsonl",
    );

    assert_eq!(
        crate::sources::cursor::session_id_from_path(path),
        "11111111-1111-1111-1111-111111111111"
    );
}

#[test]
fn cursor_parent_transcripts_start_at_cached_turn_id() {
    let path = Path::new(
        "/Users/nico/.cursor/projects/-Users-nico-Code-memex/agent-transcripts/\
             11111111-1111-1111-1111-111111111111/\
             11111111-1111-1111-1111-111111111111.jsonl",
    );

    assert_eq!(crate::sources::cursor::initial_turn_id(path, 0), 0);
    assert_eq!(crate::sources::cursor::initial_turn_id(path, 42), 42);
}

#[test]
fn cursor_subagent_transcripts_use_reserved_turn_range() {
    let path = Path::new(
        "/Users/nico/.cursor/projects/-Users-nico-Code-memex/agent-transcripts/\
             11111111-1111-1111-1111-111111111111/subagents/\
             22222222-2222-2222-2222-222222222222.jsonl",
    );

    let initial = crate::sources::cursor::initial_turn_id(path, 0);
    assert!(initial >= 1_000_000_000);
    assert_eq!(
        crate::sources::cursor::initial_turn_id(path, initial + 3),
        initial + 3
    );
}

#[test]
fn cursor_record_links_mark_subagent_parent_session() {
    let path = Path::new(
        "/Users/nico/.cursor/projects/-Users-nico-Code-memex/agent-transcripts/\
             11111111-1111-1111-1111-111111111111/subagents/\
             22222222-2222-2222-2222-222222222222.jsonl",
    );

    let links =
        crate::sources::cursor::record_links(path, "11111111-1111-1111-1111-111111111111", 42);

    assert_eq!(
        links.event_id.as_deref(),
        Some("22222222-2222-2222-2222-222222222222:42")
    );
    assert_eq!(
        links.parent_session_id.as_deref(),
        Some("11111111-1111-1111-1111-111111111111")
    );
    assert_eq!(links.thread_source.as_deref(), Some("subagent"));
    assert_eq!(links.conversation_kind.as_deref(), Some("subagent"));
}

#[test]
fn opencode_session_links_preserve_parent_id() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let project = tmp.path().join("project");
    fs::create_dir_all(&project).expect("create opencode project");
    fs::write(
        project.join("ses_child.json"),
        r#"{"id":"ses_child","parentID":"ses_parent","projectID":"global"}"#,
    )
    .expect("write opencode session");

    let links = crate::sources::opencode::session_links_by_id_from_root(tmp.path())
        .remove("ses_child")
        .expect("child links");

    assert_eq!(links.parent_session_id.as_deref(), Some("ses_parent"));
    assert_eq!(links.thread_source.as_deref(), Some("fork"));
    assert_eq!(links.conversation_kind.as_deref(), Some("fork"));
}

#[test]
fn opencode_session_links_by_id_caches_metadata_tree() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let project = tmp.path().join("project");
    fs::create_dir_all(&project).expect("create opencode project");
    fs::write(
        project.join("ses_child.json"),
        r#"{"id":"ses_child","parentID":"ses_parent","projectID":"global"}"#,
    )
    .expect("write child session");
    fs::write(
        project.join("ses_main.json"),
        r#"{"id":"ses_main","projectID":"global"}"#,
    )
    .expect("write main session");

    let links_by_id = crate::sources::opencode::session_links_by_id_from_root(tmp.path());
    let child_links = links_by_id.get("ses_child").expect("child links");
    let main_links = links_by_id.get("ses_main").expect("main links");

    assert_eq!(links_by_id.len(), 2);
    assert_eq!(child_links.parent_session_id.as_deref(), Some("ses_parent"));
    assert_eq!(child_links.thread_source.as_deref(), Some("fork"));
    assert_eq!(child_links.conversation_kind.as_deref(), Some("fork"));
    assert_eq!(main_links.parent_session_id, None);
    assert_eq!(main_links.thread_source, None);
    assert_eq!(main_links.conversation_kind.as_deref(), Some("main"));
}

#[test]
fn codex_session_meta_preserves_fork_and_subagent_links() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let path = tmp
        .path()
        .join("rollout-2026-05-22T13-17-11-019e5155-b507-7d83-8c3d-9ecee5f93f12.jsonl");
    fs::write(
            &path,
            r#"{"timestamp":"2026-05-22T20:17:12.595Z","type":"session_meta","payload":{"id":"019e5155-b507-7d83-8c3d-9ecee5f93f12","forked_from_id":"019e5117-c673-7660-b218-af0489416e0f","cwd":"/tmp/project","source":{"subagent":{"thread_spawn":{"parent_thread_id":"019e5117-c673-7660-b218-af0489416e0f","depth":1}}},"thread_source":"subagent"}}"#
                .to_string()
                + "\n",
        )
        .expect("write codex session");

    let meta = crate::sources::codex::probe(&path).expect("read codex meta");

    assert_eq!(
        meta.session.session_id,
        "019e5155-b507-7d83-8c3d-9ecee5f93f12"
    );
    assert_eq!(meta.project.as_deref(), Some("project"));
    assert_eq!(
        meta.session.parent_session_id.as_deref(),
        Some("019e5117-c673-7660-b218-af0489416e0f")
    );
    assert_eq!(
        meta.session.conversation_kind,
        crate::sources::ConversationKind::Subagent
    );
}

#[test]
fn claude_incremental_results_use_persisted_calls_out_of_order() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let project = tmp.path().join("-Users-nico-Code-memex");
    fs::create_dir_all(&project).expect("project dir");
    let path = project.join("claude-incremental.jsonl");
    let calls = concat!(
        "{\"type\":\"assistant\",\"uuid\":\"assistant-1\",\"sessionId\":\"claude-incremental\",\"timestamp\":\"2026-07-20T10:00:00Z\",\"message\":{\"content\":[",
        "{\"type\":\"tool_use\",\"id\":\"call-a\",\"name\":\"Read\",\"input\":{\"path\":\"a\"}},",
        "{\"type\":\"tool_use\",\"id\":\"call-b\",\"name\":\"Grep\",\"input\":{\"pattern\":\"b\"}}]}}\n"
    );
    let results = concat!(
        "{\"type\":\"user\",\"uuid\":\"result-b\",\"parentUuid\":\"assistant-1\",\"sessionId\":\"claude-incremental\",\"timestamp\":\"2026-07-20T10:00:01Z\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"call-b\",\"content\":\"B\"}]}}\n",
        "{\"type\":\"user\",\"uuid\":\"result-a\",\"parentUuid\":\"result-b\",\"sessionId\":\"claude-incremental\",\"timestamp\":\"2026-07-20T10:00:02Z\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"call-a\",\"content\":\"A\"}]}}\n"
    );
    fs::write(&path, calls).expect("write calls");

    let progress = Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], false));
    let next_doc_id = AtomicU64::new(1);
    let (tx_record, rx_record, tx_update, rx_update) = parser_channels();
    let first = incremental_task(&path, SourceKind::Claude, 0, 0, HashMap::new());
    parse_claude_file(
        &first,
        false,
        &tx_record,
        &tx_update,
        &next_doc_id,
        &progress,
    )
    .expect("parse calls");
    let first_records: Vec<_> = rx_record.try_iter().collect();
    let first_state = rx_update.try_recv().expect("first state").state;
    assert_eq!(first_records.len(), 2);
    assert_eq!(first_state.pending_tool_calls.len(), 2);
    let pending_a = first_state
        .pending_tool_calls
        .get("call-a")
        .expect("pending call a");
    assert_eq!(pending_a.tool_name.as_deref(), Some("Read"));
    assert_eq!(pending_a.tool_use_event_id.as_deref(), Some("call-a"));
    assert_eq!(pending_a.tool_use_doc_id, Some(first_records[0].doc_id));
    assert!(pending_a.argument_sha256.is_some());
    assert!(pending_a.argument_bytes.is_some_and(|bytes| bytes > 0));

    use std::io::Write;
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("open append")
        .write_all(results.as_bytes())
        .expect("append results");
    let second = incremental_task(
        &path,
        SourceKind::Claude,
        first_state.offset,
        first_state.turn_id,
        first_state.pending_tool_calls,
    );
    parse_claude_file(
        &second,
        false,
        &tx_record,
        &tx_update,
        &next_doc_id,
        &progress,
    )
    .expect("parse results");
    let second_records: Vec<_> = rx_record.try_iter().collect();
    let second_state = rx_update.try_recv().expect("second state").state;

    assert_eq!(second_records.len(), 2);
    assert_eq!(second_records[0].tool_name.as_deref(), Some("Grep"));
    assert_eq!(
        second_records[0].links.parent_tool_use_id.as_deref(),
        Some("call-b")
    );
    assert_eq!(second_records[1].tool_name.as_deref(), Some("Read"));
    assert_eq!(
        second_records[1].links.parent_event_id.as_deref(),
        Some("call-a")
    );
    assert!(
        second_records
            .iter()
            .all(|record| record.session_id == "claude-incremental"
                && record.source == SourceKind::Claude
                && record.source_path == path.to_string_lossy())
    );
    assert!(second_state.pending_tool_calls.is_empty());
}

#[test]
fn codex_incremental_result_uses_persisted_call_metadata() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let path = tmp
        .path()
        .join("rollout-2026-07-20T10-00-00-11111111-1111-4111-8111-111111111111.jsonl");
    let call = concat!(
        "{\"timestamp\":\"2026-07-20T10:00:00Z\",\"type\":\"session_meta\",\"payload\":{\"id\":\"11111111-1111-4111-8111-111111111111\",\"cwd\":\"/Users/nico/Code/memex\"}}\n",
        "{\"timestamp\":\"2026-07-20T10:00:01Z\",\"type\":\"response_item\",\"payload\":{\"type\":\"function_call\",\"id\":\"fc-item\",\"call_id\":\"call-1\",\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\":\\\"pwd\\\"}\"}}\n"
    );
    let result = "{\"timestamp\":\"2026-07-20T10:00:02Z\",\"type\":\"response_item\",\"payload\":{\"type\":\"function_call_output\",\"call_id\":\"call-1\",\"output\":\"/Users/nico/Code/memex\"}}\n";
    fs::write(&path, call).expect("write call");

    let progress = Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], false));
    let next_doc_id = AtomicU64::new(10);
    let (tx_record, rx_record, tx_update, rx_update) = parser_channels();
    let first = incremental_task(&path, SourceKind::Codex, 0, 0, HashMap::new());
    parse_codex_session(
        &first,
        false,
        &tx_record,
        &tx_update,
        &next_doc_id,
        &progress,
    )
    .expect("parse call");
    let call_record = rx_record.try_recv().expect("call record");
    let first_state = rx_update.try_recv().expect("first state").state;
    assert_eq!(call_record.tool_name.as_deref(), Some("shell"));
    assert_eq!(
        first_state
            .pending_tool_calls
            .get("call-1")
            .and_then(|call| call.tool_use_doc_id),
        Some(call_record.doc_id)
    );

    use std::io::Write;
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("open append")
        .write_all(result.as_bytes())
        .expect("append result");
    let second = incremental_task(
        &path,
        SourceKind::Codex,
        first_state.offset,
        first_state.turn_id,
        first_state.pending_tool_calls,
    );
    parse_codex_session(
        &second,
        false,
        &tx_record,
        &tx_update,
        &next_doc_id,
        &progress,
    )
    .expect("parse result");
    let result_record = rx_record.try_recv().expect("result record");
    let second_state = rx_update.try_recv().expect("second state").state;

    assert_eq!(result_record.tool_name.as_deref(), Some("shell"));
    assert_eq!(
        result_record.links.parent_tool_use_id.as_deref(),
        Some("call-1")
    );
    assert_eq!(
        result_record.links.parent_event_id.as_deref(),
        Some("call-1")
    );
    assert_eq!(
        result_record.session_id,
        "11111111-1111-4111-8111-111111111111"
    );
    assert_eq!(result_record.project, "memex");
    assert_eq!(result_record.source, SourceKind::Codex);
    assert_eq!(result_record.source_path, path.to_string_lossy());
    assert!(second_state.pending_tool_calls.is_empty());
}

#[test]
fn truncation_and_replacement_clear_stale_pending_calls() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let path = tmp.path().join("session.jsonl");
    fs::write(&path, "original transcript with a pending call\n").expect("write original");
    let metadata = path.metadata().expect("original metadata");
    let (mut original, _) =
        discovery::prepare_file_task(path.clone(), SourceKind::Claude, false, &metadata, None);
    original.pending_tool_calls.insert(
        "stale".to_string(),
        PendingToolCall {
            tool_name: Some("StaleTool".to_string()),
            ..PendingToolCall::default()
        },
    );
    let prior = execution::completed_file_state(
        &original,
        metadata.len(),
        1,
        Some(1),
        original.pending_tool_calls.clone(),
    );

    fs::write(&path, "short\n").expect("truncate");
    let truncated_meta = path.metadata().expect("truncated metadata");
    let (truncated, skip) = discovery::prepare_file_task(
        path.clone(),
        SourceKind::Claude,
        false,
        &truncated_meta,
        Some(&prior),
    );
    assert!(!skip);
    assert!(truncated.delete_first());
    assert_eq!(truncated.offset, 0);
    assert!(truncated.pending_tool_calls.is_empty());

    let replacement = tmp.path().join("replacement.jsonl");
    fs::write(
        &replacement,
        "replacement transcript that is longer than the original\n",
    )
    .expect("write replacement");
    fs::rename(&replacement, &path).expect("replace path");
    let replacement_meta = path.metadata().expect("replacement metadata");
    let (replaced, skip) = discovery::prepare_file_task(
        path,
        SourceKind::Claude,
        false,
        &replacement_meta,
        Some(&prior),
    );
    assert!(!skip);
    assert!(replaced.delete_first());
    assert_eq!(replaced.offset, 0);
    assert!(replaced.pending_tool_calls.is_empty());
}

#[test]
fn device_renumbering_preserves_append_continuity() {
    let previous = FileIdentity {
        source_metadata_sha256: None,
        bob_database: None,
        zcode_database: None,
        kilocode_database: None,
        goose_database: None,
        sqlite_wal: None,
        device: Some(1),
        inode: Some(2),
        prefix_sha256: Some("same".to_string()),
        prefix_bytes: 4,
        modified_ns: Some(3),
        changed_ns: None,
    };
    let current = FileIdentity {
        sqlite_wal: None,
        device: Some(4),
        ..previous.clone()
    };

    assert!(!file_was_replaced(&previous, &current));
}

#[test]
fn device_renumbering_does_not_hide_file_replacement() {
    let previous = FileIdentity {
        source_metadata_sha256: None,
        bob_database: None,
        zcode_database: None,
        kilocode_database: None,
        goose_database: None,
        sqlite_wal: None,
        device: Some(1),
        inode: Some(2),
        prefix_sha256: Some("original".to_string()),
        prefix_bytes: 8,
        modified_ns: Some(3),
        changed_ns: None,
    };
    let different_inode = FileIdentity {
        sqlite_wal: None,
        device: Some(4),
        inode: Some(5),
        ..previous.clone()
    };
    let different_prefix = FileIdentity {
        sqlite_wal: None,
        device: Some(4),
        prefix_sha256: Some("replaced".to_string()),
        ..previous.clone()
    };

    assert!(file_was_replaced(&previous, &different_inode));
    assert!(file_was_replaced(&previous, &different_prefix));
}

#[test]
fn short_file_append_preserves_pending_calls_and_offset() {
    use std::io::Write;

    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("session.jsonl");
    fs::write(&path, "tool call\n").expect("write call");
    let metadata = path.metadata().expect("call metadata");
    let (mut first, _) =
        discovery::prepare_file_task(path.clone(), SourceKind::Claude, false, &metadata, None);
    first.pending_tool_calls.insert(
        "call-1".to_string(),
        PendingToolCall {
            tool_name: Some("Read".to_string()),
            ..PendingToolCall::default()
        },
    );
    let previous = execution::completed_file_state(
        &first,
        metadata.len(),
        1,
        Some(1),
        first.pending_tool_calls.clone(),
    );

    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("open append")
        .write_all(b"tool result\n")
        .expect("append result");
    let appended_metadata = path.metadata().expect("appended metadata");
    let (appended, skip) = discovery::prepare_file_task(
        path,
        SourceKind::Claude,
        false,
        &appended_metadata,
        Some(&previous),
    );

    assert!(!skip);
    assert!(!appended.delete_first());
    assert_eq!(appended.offset, metadata.len());
    assert_eq!(
        appended
            .pending_tool_calls
            .get("call-1")
            .and_then(|call| call.tool_name.as_deref()),
        Some("Read")
    );
}

#[test]
fn jcode_append_forces_whole_file_replacement() {
    use std::io::Write;

    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("session_test.json");
    fs::write(&path, r#"{"id":"s1","messages":[]}"#).expect("write session");
    let metadata = path.metadata().expect("session metadata");
    let (first, _) =
        discovery::prepare_file_task(path.clone(), SourceKind::Jcode, false, &metadata, None);
    let previous = execution::completed_file_state(
        &first,
        metadata.len(),
        1,
        None,
        first.pending_tool_calls.clone(),
    );

    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("open append")
        .write_all(br#", "appended": true}"#)
        .expect("append");
    let appended_metadata = path.metadata().expect("appended metadata");
    let (appended, skip) = discovery::prepare_file_task(
        path,
        SourceKind::Jcode,
        false,
        &appended_metadata,
        Some(&previous),
    );

    assert!(!skip);
    assert!(appended.delete_first());
    assert_eq!(appended.offset, 0);
    assert!(appended.pending_tool_calls.is_empty());
}

#[test]
fn index_parser_version_change_rebuilds_and_clears_pending_state() {
    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("session.jsonl");
    fs::write(&path, "{}\n").expect("transcript");
    let metadata = path.metadata().expect("metadata");
    let identity = file_identity(
        &path,
        &metadata,
        metadata.len().min(FILE_IDENTITY_PREFIX_BYTES as u64) as usize,
    );
    let previous = FileState {
        codex_metadata_offsets: None,
        size: metadata.len(),
        mtime: metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs() as i64)
            .unwrap_or(0),
        offset: metadata.len(),
        turn_id: 1,
        legacy_turn_id: None,
        claude_background: None,
        parser_version: crate::sources::index_state_version(SourceKind::Claude).saturating_sub(1),
        pending_tool_calls: HashMap::from([(
            "stale".to_string(),
            PendingToolCall {
                tool_name: Some("Old".to_string()),
                ..PendingToolCall::default()
            },
        )]),
        identity,
    };
    let (task, skip) =
        discovery::prepare_file_task(path, SourceKind::Claude, false, &metadata, Some(&previous));
    assert!(!skip);
    assert!(task.delete_first());
    assert!(task.parser_version_invalidated());
    assert_eq!(task.offset, 0);
    assert!(task.pending_tool_calls.is_empty());
}

#[test]
fn grown_jcode_file_reparses_atomically_instead_of_resuming() {
    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("session_jcode.json");
    // Fabricate prior state for a smaller file with identical identity
    // so only the jcode whole-object arm (not replacement detection)
    // can explain atomic reparse.
    fs::write(&path, "A".repeat(5100)).expect("transcript");
    let metadata = path.metadata().expect("metadata");
    let identity = file_identity(
        &path,
        &metadata,
        metadata.len().min(FILE_IDENTITY_PREFIX_BYTES as u64) as usize,
    );
    let version = crate::sources::index_state_version(SourceKind::Jcode);
    let mtime = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0);
    let previous = FileState {
        codex_metadata_offsets: None,
        size: metadata.len() - 100,
        mtime,
        offset: metadata.len() - 100,
        turn_id: 3,
        legacy_turn_id: None,
        claude_background: None,
        parser_version: version,
        pending_tool_calls: HashMap::new(),
        identity,
    };
    let (task, skip) =
        discovery::prepare_file_task(path, SourceKind::Jcode, false, &metadata, Some(&previous));
    // Byte offsets cannot resume a single-JSON-object file: the parser
    // re-emits from message zero, so the stale rows must go first.
    assert!(!skip);
    assert!(task.delete_first());
    assert_eq!(task.offset, 0);
    assert_eq!(task.turn_id, 0);
}

#[test]
fn parser_version_migration_rebuilds_vectors_with_the_existing_model() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "bge", 384);
    let transcript = tmp.path().join("session.jsonl");
    fs::write(&transcript, "{}\n").expect("transcript");
    let mut task = incremental_task(&transcript, SourceKind::Claude, 0, 0, HashMap::new());
    task.change = FileChange::ParserChanged;

    let migration = vector_migration(&paths.vectors, &[task], &ModelChoice::gemma());

    assert!(migration.rebuild);
    assert_eq!(migration.model, ModelChoice::bge_small());
}

#[test]
fn ordinary_file_replacement_does_not_rebuild_the_vector_store() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "bge", 384);
    let transcript = tmp.path().join("session.jsonl");
    fs::write(&transcript, "{}\n").expect("transcript");
    let task = incremental_task(&transcript, SourceKind::Claude, 0, 0, HashMap::new());

    let migration = vector_migration(&paths.vectors, &[task], &ModelChoice::gemma());

    assert!(!migration.rebuild);
    assert_eq!(migration.model, ModelChoice::gemma());
}

#[test]
fn parser_rebuild_keeps_published_vectors_until_replacement_is_saved() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "bge", 384);

    let replacement =
        open_vector_index_for_ingest(&paths.vectors, 384, &ModelChoice::bge_small(), true)
            .expect("start replacement");

    assert!(replacement.is_empty());
    assert_eq!(
        crate::vector::VectorIndex::open(&paths.vectors)
            .expect("published vectors")
            .len(),
        1
    );
}

#[test]
fn ingest_claude_records_preserve_sidechain_and_tool_links() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let claude_root = tmp.path().join("claude-projects");
    let project_root = claude_root.join("-Users-nico-Code-memex");
    fs::create_dir_all(&project_root).expect("create claude project");
    let session_file = project_root.join("sess-claude.jsonl");
    fs::write(
            &session_file,
            r#"{"type":"user","uuid":"u1","parentUuid":null,"sessionId":"sess-claude","isSidechain":false,"timestamp":"2026-03-11T01:23:43.844Z","message":{"content":"question"}}
{"type":"assistant","uuid":"a1","parentUuid":"u1","logicalParentUuid":"u0","sessionId":"sess-claude","isSidechain":true,"sourceToolUseID":"source-tool","sourceToolAssistantUUID":"source-assistant","timestamp":"2026-03-11T01:23:44.844Z","message":{"content":[{"type":"text","text":"answer"},{"type":"tool_use","id":"tool-claude","name":"Read","input":{"file_path":"Cargo.toml"}}]}}
{"type":"user","uuid":"r1","parentUuid":"a1","sessionId":"sess-claude","isSidechain":true,"timestamp":"2026-03-11T01:23:45.844Z","message":{"content":[{"type":"tool_result","tool_use_id":"tool-claude","content":"ok"}]}}
"#,
        )
        .expect("write claude fixture");

    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = SearchIndex::open_or_create(&paths.index).expect("index");
    let options = IngestOptions {
        include_kiro: false,
        claude_sources: vec![claude_root],
        exclude_patterns: Vec::new(),
        include_agents: false,
        include_reasoning: false,
        include_codex: false,
        include_opencode: false,
        include_cursor: false,
        include_pi: false,
        include_omp: false,
        include_openclaw: false,
        include_copilot: false,
        include_grok: false,
        include_hermes: false,
        include_jcode: false,
        include_muse: false,
        include_antigravity: false,
        antigravity_paths: None,
        extra_paths: Default::default(),
        include_bob: false,
        include_zcode: false,
        include_kilocode: false,
        include_kimi: false,
        include_goose: false,
        include_chatgpt: false,
        include_claude_ai: false,
        embeddings: false,
        backfill_embeddings: false,
        model: ModelChoice::default(),
        embed_runtime: EmbedRuntimeConfig::default(),
        tool_content_limits: IndexedToolContentLimits::default(),
        embedding_budget: None,
        redaction: std::sync::Arc::new(crate::redact::Redactor::disabled()),
    };

    let lease = ingest_lease(&paths);
    let report = ingest_all(&paths, &index, &options, &lease).expect("ingest");
    assert_eq!(report.records_added, 4);

    let mut records = index
        .records_by_session_id("sess-claude")
        .expect("records by session");
    records.sort_by_key(|record| record.turn_id);

    assert_eq!(records.len(), 4);
    assert_eq!(records[0].role, "user");
    assert_eq!(records[0].links.event_id.as_deref(), Some("u1"));
    assert_eq!(records[0].links.conversation_kind.as_deref(), Some("main"));
    assert_eq!(records[1].role, "tool_use");
    assert_eq!(records[1].links.event_id.as_deref(), Some("tool-claude"));
    assert_eq!(records[1].links.parent_event_id.as_deref(), Some("a1"));
    assert_eq!(
        records[1].links.logical_parent_event_id.as_deref(),
        Some("u0")
    );
    assert_eq!(
        records[1].links.source_tool_use_id.as_deref(),
        Some("source-tool")
    );
    assert_eq!(
        records[1].links.source_tool_assistant_uuid.as_deref(),
        Some("source-assistant")
    );
    assert_eq!(records[1].links.thread_source.as_deref(), Some("sidechain"));
    assert_eq!(
        records[1].links.conversation_kind.as_deref(),
        Some("sidechain")
    );
    assert_eq!(records[2].role, "assistant");
    assert_eq!(records[2].links.event_id.as_deref(), Some("a1"));
    assert_eq!(records[2].links.parent_event_id.as_deref(), Some("u1"));
    assert_eq!(records[2].links.thread_source.as_deref(), Some("sidechain"));
    assert_eq!(
        records[2].links.conversation_kind.as_deref(),
        Some("sidechain")
    );
    assert_eq!(records[3].role, "tool_result");
    assert_eq!(
        records[3].links.event_id.as_deref(),
        Some("r1:tool_result:tool-claude")
    );
    assert_eq!(
        records[3].links.parent_event_id.as_deref(),
        Some("tool-claude")
    );
    assert_eq!(
        records[3].links.parent_tool_use_id.as_deref(),
        Some("tool-claude")
    );
    assert_eq!(records[3].tool_name.as_deref(), Some("Read"));
}

#[test]
fn collect_codex_session_files_includes_archived_sessions() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let sessions_root = tmp.path().join("sessions");
    let archived_root = tmp.path().join("archived_sessions");

    let sessions_day = sessions_root.join("2026/02/11");
    fs::create_dir_all(&sessions_day).expect("create sessions day");
    fs::create_dir_all(archived_root.join("state")).expect("create archived state");

    let live = sessions_day.join("session-live.jsonl");
    let archived = archived_root.join("rollout-archive.jsonl");
    let ignored = archived_root.join("state/ingest.json");

    fs::write(&live, "{}\n").expect("write live");
    fs::write(&archived, "{}\n").expect("write archived");
    fs::write(&ignored, "{}\n").expect("write ignored");

    let files = crate::sources::common::jsonl_files([sessions_root, archived_root]);

    assert_eq!(files, vec![archived, live]);
}

#[cfg(unix)]
#[test]
fn metadata_fast_path_detects_rewrites_with_restored_mtime() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("session.jsonl");
    let mut content = vec![b'a'; 8192];
    fs::write(&path, &content).unwrap();
    let metadata = path.metadata().unwrap();
    let (task, _) =
        discovery::prepare_file_task(path.clone(), SourceKind::Claude, false, &metadata, None);
    let state = execution::completed_file_state(&task, metadata.len(), 1, Some(1), HashMap::new());
    let version = crate::sources::index_state_version_for(SourceKind::Claude, false);
    if changed_ns(&metadata).is_none() {
        assert!(!unchanged_file_metadata(&state, &metadata, version));
        return;
    }
    assert!(unchanged_file_metadata(&state, &metadata, version));
    let mut legacy = state.clone();
    legacy.identity.changed_ns = None;
    assert!(!unchanged_file_metadata(&legacy, &metadata, version));
    let (upgraded, skip) = discovery::prepare_file_task(
        path.clone(),
        SourceKind::Claude,
        false,
        &metadata,
        Some(&legacy),
    );
    assert!(skip);
    assert_eq!(upgraded.identity.changed_ns, state.identity.changed_ns);
    assert!(!unchanged_file_metadata(&state, &metadata, version + 1));

    std::thread::sleep(std::time::Duration::from_millis(2));
    content[6000] = b'b';
    fs::write(&path, content).unwrap();
    File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(metadata.modified().unwrap()))
        .unwrap();
    let changed = path.metadata().unwrap();
    assert_eq!(modified_ns(&changed), state.identity.modified_ns);
    assert!(!unchanged_file_metadata(&state, &changed, version));
    let (replacement, skip) =
        discovery::prepare_file_task(path, SourceKind::Claude, false, &changed, Some(&state));
    assert!(!skip);
    assert!(replacement.delete_first());
    assert_eq!(replacement.offset, 0);
}

#[test]
fn can_skip_noop_index_when_embeddings_are_disabled() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    let index = open_search_index(&paths);
    let options = ingest_options(false, ModelChoice::bge_small());

    assert!(can_skip_noop_index(&paths, &index, &options).unwrap());
}

#[test]
fn can_skip_fresh_scan_when_embeddings_are_disabled() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    let index = save_search_records(&paths, &[record(1, "user", "hello")]);
    let options = ingest_options(false, ModelChoice::bge_small());
    let cache = fresh_scan_cache();
    mark_analytics_complete(&paths);

    cache.save(&paths.state.join("scan_cache.json")).unwrap();
    assert!(can_skip_fresh_scan(&paths, &index, &options, 60).unwrap());
}

#[test]
fn can_skip_fresh_scan_with_compatible_vectors() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "bge", 384);
    let index = save_search_records(&paths, &[record(1, "user", "hello")]);
    let options = ingest_options(true, ModelChoice::bge_small());
    let cache = fresh_scan_cache();
    mark_analytics_complete(&paths);

    cache.save(&paths.state.join("scan_cache.json")).unwrap();
    assert!(can_skip_fresh_scan(&paths, &index, &options, 60).unwrap());
}

#[test]
fn cannot_skip_fresh_scan_when_vectors_are_missing() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    let index = open_search_index(&paths);
    let options = ingest_options(true, ModelChoice::bge_small());
    let cache = fresh_scan_cache();

    cache.save(&paths.state.join("scan_cache.json")).unwrap();
    assert!(!can_skip_fresh_scan(&paths, &index, &options, 60).unwrap());
}

#[test]
fn cannot_skip_fresh_scan_with_pending_ingest() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    let index = save_search_records(&paths, &[record(1, "user", "hello")]);
    let options = ingest_options(false, ModelChoice::bge_small());
    let cache = fresh_scan_cache();
    mark_analytics_complete(&paths);
    PendingIngest {
        next_doc_id: 2,
        source_paths: vec!["source-1.jsonl".to_string()],
        session_scopes: Vec::new(),
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    }
    .save(&pending_ingest_path(&paths))
    .expect("save pending ingest");

    cache.save(&paths.state.join("scan_cache.json")).unwrap();
    assert!(!can_skip_fresh_scan(&paths, &index, &options, 60).unwrap());
}

#[test]
fn freshness_uses_sqlite_pending_and_cache_without_sidecars() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "original");
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let index = open_search_index(&paths);
    let cache_path = paths.state.join("scan_cache.json");
    assert!(!cache_path.exists());
    assert!(can_skip_fresh_scan(&paths, &index, &options, 3600).unwrap());
    let pending_path = pending_ingest_path(&paths);
    PendingIngest {
        next_doc_id: 2,
        source_paths: vec![transcript.to_string_lossy().into_owned()],
        session_scopes: Vec::new(),
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_path, &lease)
    .unwrap();
    assert!(!pending_path.exists());
    assert!(!can_skip_fresh_scan(&paths, &index, &options, 3600).unwrap());
    let header = CheckpointReader::open(&paths.state.join("ingest.json"))
        .unwrap()
        .header()
        .unwrap();
    assert!(header.pending.is_some());
    assert!(header.scan_cache.is_fresh(3600));
    PendingIngest::clear_with_lease(&pending_path, &lease).unwrap();
    assert!(can_skip_fresh_scan(&paths, &index, &options, 3600).unwrap());
    let database = rusqlite::Connection::open(paths.state.join("checkpoints.sqlite")).unwrap();
    database
        .execute("UPDATE metadata SET scancache_json='{}'", [])
        .unwrap();
    assert!(!can_skip_fresh_scan(&paths, &index, &options, 3600).unwrap());
    fresh_scan_cache()
        .save_with_lease(&cache_path, &lease)
        .unwrap();
    database
        .execute("UPDATE metadata SET pending_json='{}'", [])
        .unwrap();
    assert!(can_skip_fresh_scan(&paths, &index, &options, 3600).is_err());
}

#[test]
fn freshness_reads_legacy_and_sql_v1_sidecars_without_upgrade() {
    for sqlite_v1 in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let state_path = paths.state.join("ingest.json");
        let initial = IngestState {
            next_doc_id: 2,
            ..Default::default()
        };
        if sqlite_v1 {
            initial
                .save_with_lease(&state_path, &ingest_lease(&paths))
                .unwrap();
            let database =
                rusqlite::Connection::open(paths.state.join("checkpoints.sqlite")).unwrap();
            database
                .execute_batch(
                    "BEGIN;
                ALTER TABLE metadata DROP COLUMN pending_json;
                ALTER TABLE metadata DROP COLUMN scancache_json;
                UPDATE metadata SET format_version=1;
                COMMIT;",
                )
                .unwrap();
            let marker: String = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
            assert!(marker.starts_with("memex-checkpoints:2:"));
            fs::write(
                &state_path,
                serde_json::to_vec(&marker.replacen(
                    "memex-checkpoints:2:",
                    "memex-checkpoints:1:",
                    1,
                ))
                .unwrap(),
            )
            .unwrap();
        } else {
            initial.save(&state_path).unwrap();
        }
        let marker = fs::read(&state_path).unwrap();
        let index = save_search_records(&paths, &[record(1, "user", "original")]);
        mark_analytics_complete(&paths);
        let options = ingest_options(false, ModelChoice::gemma());
        fresh_scan_cache()
            .save(&paths.state.join("scan_cache.json"))
            .unwrap();
        assert!(can_skip_fresh_scan(&paths, &index, &options, 3600).unwrap());
        let pending_path = pending_ingest_path(&paths);
        PendingIngest {
            next_doc_id: 2,
            source_paths: vec!["source-1.jsonl".to_string()],
            session_scopes: Vec::new(),
            vector_delete_paths: Vec::new(),
            vector_publication: false,
            embedding_publication: Some(false),
        }
        .save(&pending_path)
        .unwrap();
        assert!(!can_skip_fresh_scan(&paths, &index, &options, 3600).unwrap());
        assert_eq!(fs::read(&state_path).unwrap(), marker);
        fs::write(&pending_path, b"{").unwrap();
        assert!(can_skip_fresh_scan(&paths, &index, &options, 3600).is_err());
        assert_eq!(fs::read(&state_path).unwrap(), marker);
    }
}

#[test]
fn database_discovery_error_never_allows_fresh_scan_skip() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let bad_root = tmp.path().join("not-a-directory");
    fs::write(&bad_root, "fixture").expect("write invalid data root");
    let _env = EnvVarGuard::set_os(&[("OPENCODE_DATA_DIR", Some(bad_root.as_os_str()))]);
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    let index = save_search_records(&paths, &[record(1, "user", "hello")]);
    let options = ingest_options(false, ModelChoice::bge_small());
    let mut options = options;
    options.include_opencode = true;
    mark_analytics_complete(&paths);

    fresh_scan_cache()
        .save(&paths.state.join("scan_cache.json"))
        .unwrap();
    assert!(!can_skip_fresh_scan(&paths, &index, &options, 60).unwrap());
    assert!(ingest_all(&paths, &index, &options, &ingest_lease(&paths)).is_err());
    assert_eq!(index.doc_count().expect("preserved documents"), 1);
}

#[test]
fn cannot_skip_fresh_scan_with_incompatible_vectors() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "minilm", 384);
    let index = open_search_index(&paths);
    let options = ingest_options(true, ModelChoice::bge_small());
    let cache = fresh_scan_cache();

    cache.save(&paths.state.join("scan_cache.json")).unwrap();
    assert!(!can_skip_fresh_scan(&paths, &index, &options, 60).unwrap());
}

#[test]
fn cannot_skip_fresh_scan_when_cache_is_stale() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    let index = open_search_index(&paths);
    let options = ingest_options(false, ModelChoice::bge_small());
    let cache = ScanCache {
        last_scan_ts: 0,
        file_count: 0,
        total_bytes: 0,
    };

    cache.save(&paths.state.join("scan_cache.json")).unwrap();
    assert!(!can_skip_fresh_scan(&paths, &index, &options, 60).unwrap());
}

#[test]
fn updating_scan_cache_replaces_malformed_cache() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    paths.ensure_dirs().expect("dirs");
    let cache_path = paths.state.join("scan_cache.json");
    fs::write(&cache_path, "{\"last_scan_ts\":").expect("seed malformed cache");

    let lease = ingest_lease(&paths);
    let mut state =
        CheckpointSession::open(&paths.state.join("ingest.json"), &lease, true, None).unwrap();
    let cache = updated_scan_cache(Some(std::mem::take(&mut state.scan_cache)), 7, 42, true);
    state
        .commit_final(cache, PendingChange::Keep)
        .expect("update scan cache");

    let cache = ScanCache::load(&cache_path).expect("load replaced cache");
    assert_eq!(cache.file_count, 7);
    assert_eq!(cache.total_bytes, 42);
}

#[test]
fn can_skip_noop_index_with_compatible_vectors() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "bge", 384);
    let index = save_search_records(&paths, &[record(1, "user", "hello")]);
    let options = ingest_options(true, ModelChoice::bge_small());

    assert!(can_skip_noop_index(&paths, &index, &options).unwrap());
}

#[test]
fn cannot_skip_noop_index_with_partial_compatible_vectors() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "bge", 384);
    let index = save_search_records(
        &paths,
        &[
            record(1, "user", "embedded"),
            record(2, "assistant", "missing vector"),
        ],
    );
    let options = ingest_options(true, ModelChoice::bge_small());

    assert!(!can_skip_noop_index(&paths, &index, &options).unwrap());
}

#[test]
fn can_skip_noop_index_ignores_records_that_do_not_need_embeddings() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "bge", 384);
    let index = save_search_records(
        &paths,
        &[
            record(1, "user", "embedded"),
            record(2, "tool_result", "not embedded"),
            record(3, "assistant", ""),
        ],
    );
    let options = ingest_options(true, ModelChoice::bge_small());

    assert!(can_skip_noop_index(&paths, &index, &options).unwrap());
}

#[test]
fn cannot_skip_noop_index_when_vectors_are_missing() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    let index = open_search_index(&paths);
    let options = ingest_options(true, ModelChoice::bge_small());

    assert!(!can_skip_noop_index(&paths, &index, &options).unwrap());
}

#[test]
fn cannot_skip_noop_index_with_incompatible_vectors() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "minilm", 384);
    let index = open_search_index(&paths);
    let options = ingest_options(true, ModelChoice::bge_small());

    assert!(!can_skip_noop_index(&paths, &index, &options).unwrap());
}

#[test]
fn cannot_skip_noop_index_with_wrong_vector_dimensions() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "bge", 768);
    let index = open_search_index(&paths);
    let options = ingest_options(true, ModelChoice::bge_small());

    assert!(!can_skip_noop_index(&paths, &index, &options).unwrap());
}

#[test]
fn can_skip_noop_index_when_unknown_dimensions_match_stored_identity() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "potion", 256);
    let index = open_search_index(&paths);

    assert!(
        can_skip_noop_index(&paths, &index, &ingest_options(true, ModelChoice::potion())).unwrap()
    );
    assert!(
        !can_skip_noop_index(&paths, &index, &ingest_options(true, ModelChoice::minilm())).unwrap()
    );
}

fn unroutable_remote_runtime(dimensions: Option<usize>) -> EmbedRuntimeConfig {
    EmbedRuntimeConfig {
        remote: Some(crate::embed::RemoteEmbedConfig {
            endpoint: crate::remote_embed::RemoteEndpoint {
                base_url: "http://127.0.0.1:9/v1".to_string(),
                api_key: None,
                timeout: Duration::from_millis(100),
                max_retries: 0,
            },
            dimensions,
            redaction: Default::default(),
        }),
        ..EmbedRuntimeConfig::default()
    }
}

/// A local embedding server started by [`serve_embeddings`].
struct EmbeddingServer {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handle: std::thread::JoinHandle<usize>,
}

impl EmbeddingServer {
    /// Stops the server and returns how many requests it served.
    fn join(self) -> std::thread::Result<usize> {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        self.handle.join()
    }
}

/// Answers OpenAI-style embedding requests with `width`-length vectors until it is joined,
/// then returns how many requests it served. Loading a remote model sends a probe, so the
/// count also shows whether a refresh loaded one. It stops only when told to, not after a
/// quiet spell, because a slow runner can take longer than any fixed idle limit to index
/// before the first request.
fn serve_embeddings(width: usize) -> (EmbedRuntimeConfig, EmbeddingServer) {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let address = server.server_addr().to_ip().unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped = std::sync::Arc::clone(&stop);
    let handle = std::thread::spawn(move || {
        let mut served = 0;
        loop {
            let mut request = match server.recv_timeout(Duration::from_millis(20)) {
                Ok(Some(request)) => request,
                Ok(None) if !stopped.load(std::sync::atomic::Ordering::SeqCst) => continue,
                Ok(None) | Err(_) => break,
            };
            let mut body = String::new();
            std::io::Read::read_to_string(request.as_reader(), &mut body).unwrap();
            let body: serde_json::Value = serde_json::from_str(&body).unwrap();
            let count = body["input"].as_array().map_or(0, Vec::len);
            let data = (0..count)
                .map(|index| serde_json::json!({"index": index, "embedding": vec![0.5; width]}))
                .collect::<Vec<_>>();
            let response =
                tiny_http::Response::from_string(serde_json::json!({ "data": data }).to_string())
                    .with_header(
                        tiny_http::Header::from_bytes("Content-Type", "application/json").unwrap(),
                    );
            request.respond(response).unwrap();
            served += 1;
        }
        served
    });
    let mut runtime = unroutable_remote_runtime(Some(width));
    runtime.remote.as_mut().unwrap().endpoint.base_url = format!("http://{address}/v1");
    runtime.remote.as_mut().unwrap().endpoint.timeout = Duration::from_secs(5);
    (runtime, EmbeddingServer { stop, handle })
}

/// A refresh whose new records are all tool calls and results has nothing to embed: it loads
/// no model and leaves the published vector generation alone. The next embeddable record
/// loads the model and is embedded.
#[test]
fn embedding_refresh_loads_the_model_only_for_records_it_embeds() {
    use std::io::Write;

    let tmp = tempfile::tempdir().expect("tempdir");
    let claude_root = tmp.path().join("claude-projects");
    let project = claude_root.join("project");
    fs::create_dir_all(&project).expect("create project dir");
    let transcript = project.join("session.jsonl");
    let append = |lines: &str| {
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&transcript)
            .expect("open transcript")
            .write_all(lines.as_bytes())
            .expect("append transcript");
    };
    append(concat!(
        r#"{"type":"user","uuid":"u1","timestamp":"2026-11-01T00:00:00Z","message":{"role":"user","content":"hello"}}"#,
        "\n"
    ));
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::Remote("embed-small".to_string()));
    options.claude_sources = vec![claude_root];
    let ingest = |options: &IngestOptions| {
        ingest_all(&paths, &open_search_index(&paths), options, &lease).expect("ingest")
    };
    assert_eq!(ingest(&options).records_added, 1);
    let mut vectors = VectorIndex::open_or_create(&paths.vectors, 8, Some("remote:embed-small"))
        .expect("open vector store");
    open_search_index(&paths)
        .for_each_record(|record| vectors.add(record.doc_id, &[0.5; 8]))
        .expect("cover every record");
    vectors.save().expect("save vectors");
    drop(vectors);
    let revision = || VectorIndex::snapshot_revision(&paths.vectors).expect("vector revision");
    let published = revision();
    options.embeddings = true;

    append(concat!(
        r#"{"type":"assistant","uuid":"a1","timestamp":"2026-11-01T00:00:01Z","message":{"content":[{"type":"tool_use","id":"call-1","name":"Read","input":{"path":"a"}}]}}"#,
        "\n",
        r#"{"type":"user","uuid":"r1","timestamp":"2026-11-01T00:00:02Z","message":{"content":[{"type":"tool_result","tool_use_id":"call-1","content":"contents"}]}}"#,
        "\n"
    ));
    let (runtime, server) = serve_embeddings(8);
    options.embed_runtime = runtime;
    let report = ingest(&options);
    assert_eq!(report.records_added, 2);
    assert_eq!(report.records_embedded, 0);
    assert_eq!(server.join().unwrap(), 0, "no model loads for tool records");
    assert_eq!(revision(), published);

    append(concat!(
        r#"{"type":"user","uuid":"u2","timestamp":"2026-11-01T00:00:03Z","message":{"role":"user","content":"embed me"}}"#,
        "\n"
    ));
    let (runtime, server) = serve_embeddings(8);
    options.embed_runtime = runtime;
    let report = ingest(&options);
    assert_eq!(report.records_added, 1);
    assert_eq!(report.records_embedded, 1);
    assert!(server.join().unwrap() > 0);
    assert_ne!(revision(), published);
    let vectors = VectorIndex::open(&paths.vectors).expect("open vectors");
    let mut embeddable = 0;
    open_search_index(&paths)
        .for_each_record(|record| {
            if record_needs_embedding(&record) {
                embeddable += 1;
                assert!(vectors.contains(record.doc_id), "{}", record.text);
            }
            Ok(())
        })
        .expect("check coverage");
    assert_eq!(embeddable, 2);
}

#[test]
fn remote_noop_index_trusts_stored_identity_without_contacting_server() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "remote:text-embedding-3-small", 1536);
    let index = save_search_records(&paths, &[record(1, "user", "hello")]);
    let mut options = ingest_options(
        true,
        ModelChoice::Remote("text-embedding-3-small".to_string()),
    );
    options.embed_runtime = unroutable_remote_runtime(None);
    assert!(can_skip_noop_index(&paths, &index, &options).unwrap());

    options.embed_runtime = unroutable_remote_runtime(Some(1536));
    assert!(can_skip_noop_index(&paths, &index, &options).unwrap());

    options.embed_runtime = unroutable_remote_runtime(Some(512));
    assert!(!can_skip_noop_index(&paths, &index, &options).unwrap());

    options.embed_runtime = unroutable_remote_runtime(None);
    options.model = ModelChoice::Remote("text-embedding-3-large".to_string());
    assert!(!can_skip_noop_index(&paths, &index, &options).unwrap());
}

#[test]
fn records_with_a_blank_embedded_prefix_are_not_counted_as_missing_vectors() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().to_path_buf())).expect("paths");
    save_vector_store(&paths, "bge", 384);
    let blank_prefix = format!("{}tail", " ".repeat(EMBED_MAX_CHARS));
    let blank = record(2, "user", &blank_prefix);
    assert!(!record_needs_embedding(&blank));
    let index = save_search_records(&paths, &[record(1, "user", "hello"), blank]);

    let options = ingest_options(true, ModelChoice::bge_small());
    assert!(can_skip_noop_index(&paths, &index, &options).unwrap());
}

#[test]
fn parser_migration_without_remote_endpoint_keeps_remote_vectors() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let claude_root = tmp.path().join("claude-projects");
    let project = claude_root.join("project");
    fs::create_dir_all(&project).expect("create project dir");
    let transcript = project.join("session.jsonl");
    fs::write(
        &transcript,
        br#"{"type":"user","message":{"role":"user","content":[{"type":"text","text":"hello"}]},"uuid":"u1","timestamp":"2024-01-01T00:00:00Z"}
"#,
    )
    .expect("write transcript");
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = open_search_index(&paths);
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![claude_root];
    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .expect("first ingest")
            .records_added,
        1
    );

    let state_path = paths.state.join("ingest.json");
    let mut state = IngestState::load(&state_path).expect("load state");
    state
        .files
        .get_mut(&transcript.to_string_lossy().into_owned())
        .expect("transcript state")
        .parser_version = crate::sources::index_state_version(SourceKind::Claude) - 1;
    state
        .save_with_lease(&state_path, &lease)
        .expect("save state");
    let live_doc_ids = || {
        let mut ids = Vec::new();
        open_search_index(&paths)
            .for_each_record(|record| {
                ids.push(record.doc_id);
                Ok(())
            })
            .expect("collect doc ids");
        ids
    };
    let parsed_ids = live_doc_ids();
    assert_eq!(parsed_ids.len(), 1);
    // Vectors for the transcript's records plus one unrelated record that must survive.
    let unrelated = 1_000_000;
    let mut vectors =
        VectorIndex::open_or_create(&paths.vectors, 8, Some("remote:text-embedding-3-small"))
            .expect("open vector store");
    for &doc_id in parsed_ids.iter().chain([&unrelated]) {
        vectors.add(doc_id, &[0.5; 8]).expect("add vector");
    }
    vectors.save().expect("save vectors");
    drop(vectors);

    let report = ingest_all(&paths, &index, &options, &lease).expect("reparse without endpoint");
    assert_eq!(report.records_added, 1);
    assert_eq!(report.records_embedded, 0);
    let reparsed_ids = live_doc_ids();
    assert_eq!(reparsed_ids.len(), 1);
    assert!(reparsed_ids.iter().all(|id| !parsed_ids.contains(id)));
    let vectors = VectorIndex::open(&paths.vectors).expect("open vectors");
    assert_eq!(vectors.model(), Some("remote:text-embedding-3-small"));
    assert_eq!(vectors.dimensions(), 8);
    // Neither the old nor the new doc IDs of the re-parsed transcript have a vector.
    let hits = vectors.search(&[0.5; 8], 10).expect("search vectors");
    assert_eq!(
        hits.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [unrelated]
    );
    drop(vectors);

    // The parser state is current again, so the next run neither re-parses nor warns.
    let report = ingest_all(&paths, &index, &options, &lease).expect("steady ingest");
    assert_eq!(report.records_added, 0);
    assert_eq!(
        PendingIngest::load(&pending_ingest_path(&paths)).expect("pending marker"),
        None
    );
}
#[test]
fn collect_pi_files_recurses_under_sessions_root() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let sessions_root = tmp.path().join("sessions");
    let project_root = sessions_root.join("--Users-nico-Code-memex--");
    fs::create_dir_all(&project_root).expect("create pi session dir");

    let session = project_root.join("20260703T010203Z_11111111-1111-1111-1111-111111111111.jsonl");
    let ignored = project_root.join("notes.json");
    fs::write(&session, "{}\n").expect("write pi session");
    fs::write(&ignored, "{}\n").expect("write ignored");

    let files = crate::sources::common::jsonl_files([sessions_root]);

    assert_eq!(files, vec![session]);
}

#[test]
fn pi_sessions_root_honors_session_dir_override() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let custom_sessions = tmp.path().join("custom-sessions");
    let _env = EnvVarGuard::set_os(&[
        (
            "PI_CODING_AGENT_SESSION_DIR",
            Some(custom_sessions.as_os_str()),
        ),
        ("PI_CODING_AGENT_DIR", None),
    ]);

    assert_eq!(crate::sources::pi::sessions_root(), custom_sessions);
}

#[test]
fn pi_sessions_root_honors_settings_session_dir() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let pi_root = tmp.path().join("pi-agent");
    fs::create_dir_all(&pi_root).expect("create pi root");
    fs::write(
        pi_root.join("settings.json"),
        r#"{ "sessionDir": ".pi/sessions" }"#,
    )
    .expect("write settings");
    let _env = EnvVarGuard::set_os(&[
        ("PI_CODING_AGENT_SESSION_DIR", None),
        ("PI_CODING_AGENT_DIR", Some(pi_root.as_os_str())),
    ]);

    assert_eq!(
        crate::sources::pi::sessions_root(),
        pi_root.join(".pi/sessions")
    );
}

#[test]
fn pi_session_path_fallback_preserves_project_name() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let home_path = tmp
        .path()
        .join("sessions")
        .join("--home-alice-code-memex--")
        .join("20260703T010203Z_11111111-1111-1111-1111-111111111111.jsonl");
    let users_path = tmp
        .path()
        .join("sessions")
        .join("--Users-nico-Code-memex--")
        .join("20260703T010203Z_11111111-1111-1111-1111-111111111111.jsonl");
    let windows_path = tmp
        .path()
        .join("sessions")
        .join("--C--Users-alice-Code-memex--")
        .join("20260703T010203Z_11111111-1111-1111-1111-111111111111.jsonl");
    let nested_path = tmp
        .path()
        .join("sessions")
        .join("--home-alice-code-acme-memex--")
        .join("20260703T010203Z_11111111-1111-1111-1111-111111111111.jsonl");

    assert_eq!(crate::sources::pi::project_from_path(&home_path), "memex");
    assert_eq!(crate::sources::pi::project_from_path(&users_path), "memex");
    assert_eq!(
        crate::sources::pi::project_from_path(&windows_path),
        "memex"
    );
    assert_eq!(crate::sources::pi::project_from_path(&nested_path), "memex");
}

#[test]
fn ingest_pi_session_records_supported_message_shapes() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let pi_root = tmp.path().join("pi-agent");
    let omp_root = tmp.path().join("omp");
    let sessions_root = pi_root.join("sessions").join("--Users-nico-Code-memex--");
    fs::create_dir_all(&sessions_root).expect("create pi sessions");
    let session_file =
        sessions_root.join("20260703T010203Z_11111111-1111-1111-1111-111111111111.jsonl");
    fs::write(
            &session_file,
            r#"{"type":"session","version":3,"id":"11111111-1111-1111-1111-111111111111","timestamp":"2026-07-03T01:02:03Z","cwd":"/Users/nico/Code/memex"}
{"type":"message","id":"u1","timestamp":"2026-07-03T01:02:04Z","message":{"role":"user","content":[{"type":"text","text":"hello pi"}]}}
{"type":"message","id":"a1","parentId":"u1","timestamp":"2026-07-03T01:02:05Z","message":{"role":"assistant","content":[{"type":"thinking","thinking":"considering options"},{"type":"text","text":"I will run a command"},{"type":"toolCall","id":"tc1","name":"Read","arguments":{"file_path":"README.md"}}]}}
{"type":"message","id":"tr1","parentId":"a1","timestamp":"2026-07-03T01:02:06Z","message":{"role":"toolResult","toolCallId":"tc1","toolName":"Read","content":[{"type":"text","text":"README contents"}],"isError":false}}
{"type":"message","id":"b1","parentId":"tr1","timestamp":"2026-07-03T01:02:07Z","message":{"role":"bashExecution","command":"cargo test","output":"ok","exitCode":0,"cancelled":false,"truncated":false}}
{"type":"message","id":"bh1","parentId":"b1","timestamp":"2026-07-03T01:02:07Z","message":{"role":"bashExecution","command":"echo secret","output":"secret output","exitCode":0,"excludeFromContext":true}}
{"type":"compaction","id":"c1","parentId":"b1","timestamp":"2026-07-03T01:02:08Z","summary":"compacted top-level summary","firstKeptEntryId":"tr1","tokensBefore":50000}
{"type":"branch_summary","id":"br1","parentId":"u1","timestamp":"2026-07-03T01:02:09Z","fromId":"c1","summary":"branch top-level summary"}
{"type":"custom_message","id":"cm1","parentId":"br1","timestamp":"2026-07-03T01:02:10Z","customType":"memex","content":[{"type":"text","text":"extension context"}],"display":true}
{"type":"message","id":"mcs1","parentId":"cm1","timestamp":"2026-07-03T01:02:11Z","message":{"role":"compactionSummary","content":"summary text"}}
{"type":"message","id":"mbs1","parentId":"mcs1","timestamp":"2026-07-03T01:02:12Z","message":{"role":"branchSummary","summary":"message summary text"}}
"#,
        )
        .expect("write pi fixture");
    let _env = EnvVarGuard::set_os(&[
        ("PI_CODING_AGENT_DIR", Some(pi_root.as_os_str())),
        ("PI_CODING_AGENT_SESSION_DIR", None),
        ("PI_CONFIG_DIR", Some(omp_root.as_os_str())),
        ("XDG_DATA_HOME", None),
    ]);

    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = SearchIndex::open_or_create(&paths.index).expect("index");
    let options = IngestOptions {
        include_kiro: false,
        claude_sources: vec![tmp.path().join("missing-claude")],
        exclude_patterns: Vec::new(),
        include_agents: false,
        include_reasoning: false,
        include_codex: false,
        include_opencode: false,
        include_cursor: false,
        include_pi: true,
        include_omp: false,
        include_openclaw: false,
        include_copilot: false,
        include_grok: false,
        include_hermes: false,
        include_jcode: false,
        include_muse: false,
        include_antigravity: false,
        antigravity_paths: None,
        extra_paths: Default::default(),
        include_bob: false,
        include_zcode: false,
        include_kilocode: false,
        include_kimi: false,
        include_goose: false,
        include_chatgpt: false,
        include_claude_ai: false,
        embeddings: false,
        backfill_embeddings: false,
        model: ModelChoice::default(),
        embed_runtime: EmbedRuntimeConfig::default(),
        tool_content_limits: IndexedToolContentLimits::default(),
        embedding_budget: None,
        redaction: std::sync::Arc::new(crate::redact::Redactor::disabled()),
    };

    let lease = ingest_lease(&paths);
    let report = ingest_all(&paths, &index, &options, &lease).expect("ingest");
    assert_eq!(report.records_added, 10);

    let mut records = index
        .records_by_session_id("11111111-1111-1111-1111-111111111111")
        .expect("records by session");
    records.sort_by_key(|record| record.turn_id);

    assert_eq!(records.len(), 10);
    assert!(records.iter().all(|record| record.source == SourceKind::Pi));
    assert!(records.iter().all(|record| record.project == "memex"));
    let source_path = session_file.to_string_lossy().to_string();
    assert!(
        records
            .iter()
            .all(|record| record.source_path == source_path)
    );
    assert_eq!(records[0].role, "user");
    assert_eq!(records[0].text, "hello pi");
    assert_eq!(records[0].links.event_id.as_deref(), Some("u1"));
    assert_eq!(records[0].links.conversation_kind.as_deref(), Some("main"));
    assert_eq!(records[1].role, "tool_use");
    assert_eq!(records[1].tool_name.as_deref(), Some("Read"));
    assert!(records[1].text.contains("README.md"));
    assert_eq!(records[1].links.event_id.as_deref(), Some("tc1"));
    assert_eq!(records[1].links.parent_event_id.as_deref(), Some("a1"));
    assert_eq!(records[2].role, "assistant");
    assert!(records[2].text.contains("I will run a command"));
    assert!(!records[2].text.contains("considering options"));
    assert_eq!(records[2].links.event_id.as_deref(), Some("a1"));
    assert_eq!(records[2].links.parent_event_id.as_deref(), Some("u1"));
    assert_eq!(records[3].role, "tool_result");
    assert_eq!(records[3].tool_name.as_deref(), Some("Read"));
    assert_eq!(records[3].text, "README contents");
    assert_eq!(records[3].links.event_id.as_deref(), Some("tr1"));
    assert_eq!(records[3].links.parent_event_id.as_deref(), Some("a1"));
    assert_eq!(records[3].links.parent_tool_use_id.as_deref(), Some("tc1"));
    assert_eq!(records[4].role, "tool_result");
    assert_eq!(records[4].tool_name.as_deref(), Some("Bash"));
    assert!(records[4].text.contains("$ cargo test"));
    assert!(records[4].text.contains("exit code: 0"));
    assert_eq!(records[5].role, "assistant");
    assert_eq!(records[5].links.event_id.as_deref(), Some("c1"));
    assert_eq!(
        records[5].links.thread_source.as_deref(),
        Some("compaction")
    );
    assert_eq!(
        records[5].links.conversation_kind.as_deref(),
        Some("compaction")
    );
    assert_eq!(records[5].text, "compaction: compacted top-level summary");
    assert_eq!(records[6].role, "assistant");
    assert_eq!(records[6].text, "branch_summary: branch top-level summary");
    assert_eq!(records[6].links.event_id.as_deref(), Some("br1"));
    assert_eq!(records[6].links.parent_event_id.as_deref(), Some("u1"));
    assert_eq!(
        records[6].links.logical_parent_event_id.as_deref(),
        Some("c1")
    );
    assert_eq!(records[6].links.thread_source.as_deref(), Some("branch"));
    assert_eq!(
        records[6].links.conversation_kind.as_deref(),
        Some("branch")
    );
    assert_eq!(records[7].role, "assistant");
    assert_eq!(records[7].text, "custom_message(memex): extension context");
    assert_eq!(records[8].role, "assistant");
    assert_eq!(records[8].text, "compactionSummary: summary text");
    assert_eq!(
        records[8].links.conversation_kind.as_deref(),
        Some("compaction")
    );
    assert_eq!(records[9].role, "assistant");
    assert_eq!(records[9].text, "branchSummary: message summary text");
    assert_eq!(
        records[9].links.conversation_kind.as_deref(),
        Some("branch")
    );
    assert!(!records.iter().any(|record| record.text.contains("secret")));
}

#[test]
fn ingest_omp_session_from_agent_root_override() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let omp_agent_root = tmp.path().join("omp-agent");
    let pi_sessions = tmp.path().join("pi-sessions");
    let session_dir = omp_agent_root
        .join("sessions")
        .join("--Users-nico-Code-omp--");
    fs::create_dir_all(&session_dir).expect("create omp session dir");
    let session_file = session_dir.join("omp-session.jsonl");
    fs::write(
        &session_file,
        include_str!("../../fixtures/trajectory_parity/omp.jsonl"),
    )
    .expect("write omp fixture");
    let _env = EnvVarGuard::set_os(&[
        ("PI_CONFIG_DIR", None),
        ("PI_CODING_AGENT_SESSION_DIR", Some(pi_sessions.as_os_str())),
        ("PI_CODING_AGENT_DIR", Some(omp_agent_root.as_os_str())),
        ("XDG_DATA_HOME", None),
    ]);

    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = SearchIndex::open_or_create(&paths.index).expect("index");
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_omp = true;
    let lease = ingest_lease(&paths);
    let report = ingest_all(&paths, &index, &options, &lease).expect("ingest");
    assert_eq!(report.files_scanned, 1);
    assert_eq!(report.records_added, 4);

    let records = index
        .records_by_session_id("omp-session")
        .expect("records by session");
    assert_eq!(records.len(), 4);
    assert!(
        records
            .iter()
            .all(|record| record.source == SourceKind::Omp)
    );
    assert!(records.iter().all(|record| record.project == "omp-project"));
    assert!(
        records
            .iter()
            .any(|record| record.text == "Inspect the project")
    );
    assert!(
        records
            .iter()
            .any(|record| record.text == "project contents")
    );
    assert!(
        records
            .iter()
            .all(|record| record.source_path == session_file.to_string_lossy())
    );
}

#[test]
fn ingest_grok_session_from_grok_home_override() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let grok_home = tmp.path().join("grok-home");
    let session_dir = grok_home
        .join("sessions")
        .join("%2Fworkspace%2Fgrok-project")
        .join("grok-session");
    fs::create_dir_all(&session_dir).expect("create grok session dir");
    fs::write(
            session_dir.join("summary.json"),
            r#"{"info":{"id":"grok-session","cwd":"/workspace/grok-project"},"git_root_dir":"/workspace/grok-project/"}"#,
        )
        .expect("write grok summary");
    let session_file = session_dir.join("updates.jsonl");
    fs::write(
        &session_file,
        include_str!("../../fixtures/trajectory_parity/grok.jsonl"),
    )
    .expect("write grok fixture");
    let _env = EnvVarGuard::set_os(&[("GROK_HOME", Some(grok_home.as_os_str()))]);

    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = SearchIndex::open_or_create(&paths.index).expect("index");
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_grok = true;
    let lease = ingest_lease(&paths);
    let report = ingest_all(&paths, &index, &options, &lease).expect("ingest");
    assert_eq!(report.files_scanned, 1);
    // Reasoning is off, the pending tool update and the unknown event are skipped.
    assert_eq!(report.records_added, 5);

    let records = index
        .records_by_session_id("grok-session")
        .expect("records by session");
    assert_eq!(records.len(), 5);
    assert!(
        records
            .iter()
            .all(|record| record.source == SourceKind::Grok)
    );
    assert!(
        records
            .iter()
            .all(|record| record.project == "grok-project")
    );
    assert!(!records.iter().any(|record| record.role == "reasoning"));
    assert!(
        records
            .iter()
            .any(|record| record.text == "Inspect the project")
    );
    assert!(
        records
            .iter()
            .any(|record| record.text == "project contents")
    );
    assert!(records.iter().any(
        |record| record.tool_name.as_deref() == Some("read_file") && record.role == "tool_use"
    ));
    assert!(records.iter().any(|record| {
        record.links.conversation_kind.as_deref() == Some("compaction")
            && record.text.starts_with("session_recap: Read the README")
    }));
    assert!(
        records
            .iter()
            .all(|record| record.source_path == session_file.to_string_lossy())
    );
}

#[test]
fn ingest_hermes_in_place_edits_replace_text_and_session_metadata() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("hermes");
    fs::create_dir_all(&root).unwrap();
    let database = root.join("state.db");
    let connection = rusqlite::Connection::open(&database).unwrap();
    connection
        .execute_batch(include_str!("../../fixtures/trajectory_parity/hermes.sql"))
        .unwrap();
    let _env = EnvVarGuard::set_os(&[("HERMES_PROFILE_ROOTS", Some(root.as_os_str()))]);
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let index = open_search_index(&paths);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_hermes = true;
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &index, &options, &lease).unwrap();

    connection
        .execute(
            "update messages set content = 'expanded user prompt' where id = 101",
            [],
        )
        .unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let records = index.records_by_session_id("hermes-session").unwrap();
    assert!(
        records
            .iter()
            .any(|record| record.text == "expanded user prompt")
    );
    assert!(
        !records
            .iter()
            .any(|record| record.text == "Check the current directory.")
    );

    connection
        .execute_batch(
            "update messages set content = 'revised user prompt' where id = 101;
         insert into messages(session_id, role, content, timestamp)
         values ('hermes-session', 'user', 'new tail message', 12);",
        )
        .unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert!(
        report.records_added > 1,
        "an edited prefix must be replaced, not appended"
    );
    let records = index.records_by_session_id("hermes-session").unwrap();
    assert!(
        records
            .iter()
            .any(|record| record.text == "revised user prompt")
    );
    assert!(
        !records
            .iter()
            .any(|record| record.text == "expanded user prompt")
    );
    assert_eq!(
        records
            .iter()
            .filter(|record| record.text == "new tail message")
            .count(),
        1
    );

    connection
        .execute(
            "update sessions set cwd = '/workspace/renamed-project', parent_session_id = 'parent'",
            [],
        )
        .unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let records = index.records_by_session_id("hermes-session").unwrap();
    assert!(
        records
            .iter()
            .all(|record| record.project == "renamed-project")
    );
    assert!(
        records
            .iter()
            .all(|record| record.links.parent_session_id.as_deref() == Some("parent"))
    );
}

#[test]
fn ingest_hermes_sidecar_edits_replace_existing_reply_text() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("hermes");
    fs::create_dir_all(&root).unwrap();
    let database = root.join("state.db");
    let connection = rusqlite::Connection::open(&database).unwrap();
    connection
        .execute_batch(include_str!("../../fixtures/trajectory_parity/hermes.sql"))
        .unwrap();
    connection
        .execute_batch(
            "alter table messages add column codex_message_items text;
         update messages set content = '' where id = 104;",
        )
        .unwrap();
    let reply = |text: &str| {
        serde_json::json!([
            {"type": "message", "role": "assistant", "phase": "final_answer",
             "content": [{"type": "output_text", "text": text}]}
        ])
        .to_string()
    };
    connection
        .execute(
            "update messages set codex_message_items = ?1 where id = 104",
            [reply("original sidecar reply")],
        )
        .unwrap();
    let _env = EnvVarGuard::set_os(&[("HERMES_PROFILE_ROOTS", Some(root.as_os_str()))]);
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let index = open_search_index(&paths);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_hermes = true;
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &index, &options, &lease).unwrap();
    assert!(
        index
            .records_by_session_id("hermes-session")
            .unwrap()
            .iter()
            .any(|record| record.text == "original sidecar reply")
    );

    connection
        .execute(
            "update messages set codex_message_items = ?1 where id = 104",
            [reply("revised sidecar reply")],
        )
        .unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let records = index.records_by_session_id("hermes-session").unwrap();
    assert!(
        records
            .iter()
            .any(|record| record.text == "revised sidecar reply")
    );
    assert!(
        !records
            .iter()
            .any(|record| record.text == "original sidecar reply")
    );
}

#[test]
fn ingest_hermes_deactivation_replaces_previously_indexed_records() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let hermes_root = tmp.path().join("hermes");
    fs::create_dir_all(&hermes_root).expect("create Hermes root");
    let database = hermes_root.join("state.db");
    let connection = rusqlite::Connection::open(&database).expect("open Hermes fixture");
    connection
        .execute_batch(
            "CREATE TABLE schema_version (version INTEGER NOT NULL);
             INSERT INTO schema_version VALUES (1);
             CREATE TABLE sessions (
                 id TEXT PRIMARY KEY, cwd TEXT, parent_session_id TEXT,
                 rewind_count INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE messages (
                 id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL,
                 role TEXT NOT NULL, content TEXT, tool_call_id TEXT,
                 tool_calls TEXT, tool_name TEXT, timestamp REAL NOT NULL,
                 reasoning TEXT, reasoning_content TEXT,
                 active INTEGER NOT NULL DEFAULT 1
             );
             INSERT INTO sessions(id, cwd) VALUES ('session', '/workspace/hermes');
             INSERT INTO messages(session_id, role, content, timestamp)
             VALUES ('session', 'user', 'obsolete hermes text', 1);",
        )
        .expect("seed Hermes fixture");

    let _env = EnvVarGuard::set_os(&[("HERMES_PROFILE_ROOTS", Some(hermes_root.as_os_str()))]);
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure paths");
    let index = open_search_index(&paths);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_hermes = true;
    let lease = ingest_lease(&paths);

    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .expect("initial ingest")
            .records_added,
        1
    );
    connection
        .execute_batch(
            "UPDATE messages SET active = 0 WHERE id = 1;
             INSERT INTO messages(session_id, role, content, timestamp)
             VALUES ('session', 'user', 'replacement hermes text', 2);",
        )
        .expect("deactivate and replace message");
    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .expect("replacement ingest")
            .records_added,
        1
    );

    let records = index
        .records_by_session_id("session")
        .expect("Hermes records");
    assert_eq!(
        records.len(),
        1,
        "inactive record must be removed: {records:?}"
    );
    assert_eq!(records[0].text, "replacement hermes text");
}

fn assert_hermes_reasoning_switch(initial: bool, desired: bool) {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("hermes");
    fs::create_dir_all(&root).unwrap();
    let database = root.join("state.db");
    let connection = rusqlite::Connection::open(&database).unwrap();
    connection
        .execute_batch(include_str!("../../fixtures/trajectory_parity/hermes.sql"))
        .unwrap();
    drop(connection);
    let _env = EnvVarGuard::set_os(&[("HERMES_PROFILE_ROOTS", Some(root.as_os_str()))]);
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let index = open_search_index(&paths);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_hermes = true;
    options.include_reasoning = initial;
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &index, &options, &lease).unwrap();
    options.include_reasoning = desired;
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let records = index.records_by_session_id("hermes-session").unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|record| record.role == "reasoning")
            .count(),
        usize::from(desired),
        "the existing session must reflect the current reasoning option"
    );
}

#[test]
fn ingest_hermes_enabling_reasoning_reindexes_existing_messages() {
    assert_hermes_reasoning_switch(false, true);
}

#[test]
fn ingest_hermes_disabling_reasoning_removes_existing_reasoning() {
    assert_hermes_reasoning_switch(true, false);
}

#[test]
fn ingest_hermes_replaced_database_reindexes_same_message_ids() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("hermes");
    fs::create_dir_all(&root).unwrap();
    let database = root.join("state.db");
    let connection = rusqlite::Connection::open(&database).unwrap();
    connection
        .execute_batch(include_str!("../../fixtures/trajectory_parity/hermes.sql"))
        .unwrap();
    drop(connection);
    let _env = EnvVarGuard::set_os(&[("HERMES_PROFILE_ROOTS", Some(root.as_os_str()))]);
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let index = open_search_index(&paths);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_hermes = true;
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &index, &options, &lease).unwrap();

    let replacement = root.join("restored.db");
    let connection = rusqlite::Connection::open(&replacement).unwrap();
    connection
        .execute_batch(include_str!("../../fixtures/trajectory_parity/hermes.sql"))
        .unwrap();
    connection
        .execute(
            "update messages set content = 'restored transcript' where id = 101",
            [],
        )
        .unwrap();
    drop(connection);
    fs::rename(&replacement, &database).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let records = index.records_by_session_id("hermes-session").unwrap();
    assert!(
        records
            .iter()
            .any(|record| record.text == "restored transcript")
    );
    assert!(
        !records
            .iter()
            .any(|record| record.text == "Check the current directory.")
    );
}

#[cfg(unix)]
#[test]
fn ingest_hermes_wal_appends_remain_incremental_after_checkpoint() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("hermes");
    fs::create_dir_all(&root).unwrap();
    let database = root.join("state.db");
    let connection = rusqlite::Connection::open(&database).unwrap();
    connection
        .execute_batch(include_str!("../../fixtures/trajectory_parity/hermes.sql"))
        .unwrap();
    connection
        .execute_batch("pragma wal_autocheckpoint = 0")
        .unwrap();
    let _env = EnvVarGuard::set_os(&[("HERMES_PROFILE_ROOTS", Some(root.as_os_str()))]);
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let index = open_search_index(&paths);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_hermes = true;
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &index, &options, &lease).unwrap();

    for timestamp in [11, 12] {
        connection
            .execute(
                "insert into messages(session_id, role, content, timestamp)
                 values ('hermes-session', 'user', 'new message', ?1)",
                rusqlite::params![timestamp],
            )
            .unwrap();
        assert_eq!(
            ingest_all(&paths, &index, &options, &lease)
                .unwrap()
                .records_added,
            1
        );
        connection
            .execute_batch("pragma wal_checkpoint(truncate)")
            .unwrap();
        assert_eq!(
            ingest_all(&paths, &index, &options, &lease)
                .unwrap()
                .records_added,
            0
        );
    }
}

#[test]
fn ingest_pi_incremental_records_keep_header_project() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let sessions_root = tmp
        .path()
        .join("sessions")
        .join("--home-alice-code-my-project--");
    fs::create_dir_all(&sessions_root).expect("create pi sessions");
    let session_file =
        sessions_root.join("20260703T010203Z_11111111-1111-1111-1111-111111111111.jsonl");
    let existing = r#"{"type":"session","version":3,"id":"22222222-2222-2222-2222-222222222222","timestamp":"2026-07-03T01:02:03Z","cwd":"/home/alice/code/my-project"}
{"type":"message","id":"u1","timestamp":"2026-07-03T01:02:04Z","message":{"role":"user","content":"first"}}
"#;
    let appended = r#"{"type":"message","id":"a1","timestamp":"2026-07-03T01:02:05Z","message":{"role":"assistant","content":"second"}}
"#;
    fs::write(&session_file, format!("{existing}{appended}")).expect("write pi fixture");

    let (raw_tx_record, rx_record) = unbounded();
    let tx_record = RecordSender::new(raw_tx_record, IndexedToolContentLimits::default());
    let (tx_update, _rx_update) = unbounded();
    let task = FileTask {
        codex_metadata_offsets: None,
        path: session_file,
        source: SourceKind::Pi,
        offset: existing.len() as u64,
        turn_id: 1,
        legacy_turn_id: None,
        claude_background: None,
        claude_agent_copies: Vec::new(),
        size: (existing.len() + appended.len()) as u64,
        mtime: 0,
        change: FileChange::Append,
        pending_tool_calls: HashMap::new(),
        identity: FileIdentity::default(),
        parser_version: crate::sources::index_state_version(SourceKind::Pi),
    };
    let progress = Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], false));
    let next_doc_id = AtomicU64::new(1);

    parse_pi_file(
        &task,
        false,
        &tx_record,
        &tx_update,
        &next_doc_id,
        &progress,
    )
    .expect("parse pi");
    drop(tx_record);
    let records: Vec<_> = rx_record.try_iter().collect();

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].project, "my-project");
    assert_eq!(records[0].text, "second");
}
#[test]
fn collect_copilot_files_finds_session_events() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let session_dir = tmp
        .path()
        .join("session-state")
        .join("11111111-1111-4111-8111-111111111111");
    fs::create_dir_all(&session_dir).expect("create session dir");

    let events = session_dir.join("events.jsonl");
    let ignored = session_dir.join("workspace.yaml");
    fs::write(&events, "{}\n").expect("write events");
    fs::write(&ignored, "cwd: /tmp/project\n").expect("write workspace");

    let files =
        crate::sources::copilot::discover_sessions_from_root(&tmp.path().join("session-state"))
            .into_iter()
            .map(|file| file.path)
            .collect::<Vec<_>>();

    assert_eq!(files, vec![events]);
}

#[test]
fn parse_copilot_session_extracts_messages_tools_and_workspace() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let session_id = "11111111-1111-4111-8111-111111111111";
    let session_dir = tmp.path().join("session-state").join(session_id);
    fs::create_dir_all(&session_dir).expect("create session dir");
    fs::write(
            session_dir.join("workspace.yaml"),
            "cwd: /Users/nico/Code/memex\ngitRoot: /Users/nico/Code/memex\nrepository: nicosuave/memex\nbranch: main\n",
        )
        .expect("write workspace");
    let events = session_dir.join("events.jsonl");
    fs::write(
            &events,
            concat!(
                "{\"type\":\"session.start\",\"timestamp\":\"2026-06-01T12:00:00Z\",\"data\":{\"sessionId\":\"11111111-1111-4111-8111-111111111111\",\"context\":{\"cwd\":\"/Users/nico/Code/memex\",\"repository\":\"nicosuave/memex\"}}}\n",
                "{\"type\":\"user.message\",\"timestamp\":\"2026-06-01T12:00:01Z\",\"data\":{\"content\":\"Find the parser\"}}\n",
                "{\"type\":\"assistant.message\",\"timestamp\":\"2026-06-01T12:00:02Z\",\"data\":{\"content\":\"I will inspect ingestion.\"}}\n",
                "{\"type\":\"tool.execution_start\",\"timestamp\":\"2026-06-01T12:00:03Z\",\"data\":{\"toolCallId\":\"call-1\",\"toolName\":\"grep\",\"arguments\":{\"pattern\":\"parse_copilot\"}}}\n",
                "{\"type\":\"tool.execution_complete\",\"timestamp\":\"2026-06-01T12:00:04Z\",\"data\":{\"toolCallId\":\"call-1\",\"success\":true,\"result\":{\"content\":\"src/ingest.rs\"}}}\n"
            ),
        )
        .expect("write events");
    let meta = events.metadata().expect("metadata");
    let task = FileTask {
        codex_metadata_offsets: None,
        path: events.clone(),
        source: SourceKind::Copilot,
        offset: 0,
        turn_id: 0,
        legacy_turn_id: None,
        claude_background: None,
        claude_agent_copies: Vec::new(),
        size: meta.len(),
        mtime: 0,
        change: FileChange::Append,
        pending_tool_calls: HashMap::new(),
        identity: FileIdentity::default(),
        parser_version: crate::sources::index_state_version(SourceKind::Copilot),
    };
    let (raw_tx_record, rx_record) = unbounded();
    let tx_record = RecordSender::new(raw_tx_record, IndexedToolContentLimits::default());
    let (tx_update, rx_update) = unbounded();
    let next_doc_id = AtomicU64::new(1);
    let mut total_bytes = [0; SOURCE_COUNT];
    total_bytes[SourceKind::Copilot.idx()] = meta.len();
    let mut files_total = [0; SOURCE_COUNT];
    files_total[SourceKind::Copilot.idx()] = 1;
    let progress = Arc::new(Progress::new(total_bytes, files_total, false));

    parse_copilot_session(&task, &tx_record, &tx_update, &next_doc_id, &progress)
        .expect("parse copilot session");
    drop(tx_record);
    drop(tx_update);

    let records: Vec<Record> = rx_record.try_iter().collect();
    assert_eq!(records.len(), 4);
    assert!(records.iter().all(|r| r.source == SourceKind::Copilot));
    assert!(records.iter().all(|r| r.project == "memex"));
    assert!(records.iter().all(|r| r.session_id == session_id));
    assert_eq!(records[0].role, "user");
    assert_eq!(
        records[0].links.event_id.as_deref(),
        Some("11111111-1111-4111-8111-111111111111:0")
    );
    assert_eq!(records[0].links.conversation_kind.as_deref(), Some("main"));
    assert_eq!(records[1].role, "assistant");
    assert_eq!(
        records[1].links.event_id.as_deref(),
        Some("11111111-1111-4111-8111-111111111111:1")
    );
    assert_eq!(records[2].role, "tool_use");
    assert_eq!(records[2].tool_name.as_deref(), Some("grep"));
    assert!(records[2].text.contains("parse_copilot"));
    assert_eq!(records[2].links.event_id.as_deref(), Some("call-1"));
    assert_eq!(records[3].role, "tool_result");
    assert_eq!(records[3].tool_name.as_deref(), Some("grep"));
    assert_eq!(records[3].tool_output.as_deref(), Some("src/ingest.rs"));
    assert_eq!(records[3].links.parent_event_id.as_deref(), Some("call-1"));
    assert_eq!(
        records[3].links.parent_tool_use_id.as_deref(),
        Some("call-1")
    );

    let update = rx_update.try_recv().expect("file update");
    assert_eq!(update.state.offset, meta.len());
    assert_eq!(update.state.turn_id, 4);
}

#[test]
fn writer_loop_accepts_copilot_source_progress() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let index_dir = tmp.path().join("index");
    let vector_dir = tmp.path().join("vectors");
    fs::create_dir_all(&index_dir).expect("create index dir");
    fs::create_dir_all(&vector_dir).expect("create vector dir");
    let index = SearchIndex::open_or_create(&index_dir).expect("open index");
    let (tx_record, rx_record) = unbounded();
    tx_record
        .send(Record {
            source: SourceKind::Copilot,
            doc_id: 1,
            ts: 1_780_291_200_000,
            project: "memex".to_string(),
            session_id: "11111111-1111-4111-8111-111111111111".to_string(),
            turn_id: 0,
            role: "user".to_string(),
            text: "Find the parser".to_string(),
            tool_name: None,
            tool_input: None,
            tool_output: None,
            links: RecordLinks::default(),
            source_path: tmp
                .path()
                .join(".copilot/session-state/11111111-1111-4111-8111-111111111111/events.jsonl")
                .to_string_lossy()
                .to_string(),
        })
        .expect("send record");
    drop(tx_record);

    let progress = Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], false));
    let ctx = WriterContext {
        paths: Paths::new(Some(tmp.path().to_path_buf())).unwrap(),
        input_bytes: None,
        embedding_budget: None,
        embeddings: false,
        do_backfill_embeddings: false,
        reset_vector_store: false,
        progress,
        model: ModelChoice::default(),
        embed_runtime: EmbedRuntimeConfig::default(),
        tool_content_limits: IndexedToolContentLimits::default(),
        reconcile_vector_ids: false,
        scope_targets: Vec::new(),
        opencode_session_cwds: HashMap::new(),
        repositories: Arc::new(crate::repository::RepositoryResolver::default()),
        codex_metadata_checkpoints: HashMap::new(),
        vector_delete_paths: HashSet::new(),
    };

    let writer = index.writer().expect("open writer");
    let (decision_tx, decision_rx) = bounded(1);
    decision_tx
        .send(WriterDecision::Commit {
            session_cwds: Vec::new(),
        })
        .expect("commit");
    let outcome = run_writer_fixture(index, writer, rx_record, decision_rx, Vec::new(), ctx)
        .expect("write copilot record");
    let WriterOutcome::Published {
        records_added,
        records_embedded,
    } = outcome
    else {
        panic!("writer cancelled")
    };

    assert_eq!(records_added, 1);
    assert_eq!(records_embedded, 0);
}

fn append_claude_message(path: &Path, text: &str) {
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(
        file,
        "{}",
        serde_json::json!({
            "type": "user", "uuid": text,
            "message": {"role": "user", "content": text},
        })
    )
    .unwrap();
}

#[test]
fn eligible_generation_records_compaction_before_the_scheduler_runs() {
    let tmp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir(&source).unwrap();
    let file = source.join("session.jsonl");
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    for n in 0..128 {
        append_claude_message(&file, &format!("seed-{n}"));
    }
    let lease = ingest_lease(&paths);
    let threshold = crate::index::COMPACTION_RETAINED_SEGMENTS
        + crate::index::SEARCH_REFRESH_COMPACTION_SMALL_SEGMENTS;
    for n in 0..=threshold {
        if n > 0 {
            append_claude_message(&file, &format!("append-{n}"));
        }
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap();
        assert_eq!(crate::machine::compaction_pending(&paths), n == threshold);
    }
    assert!(
        SearchIndex::open_existing(&paths.index)
            .unwrap()
            .needs_compaction(&crate::machine::reclaim_rule(&paths))
            .unwrap()
    );
}

fn append_claude_progress(path: &Path) {
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(file, "{}", serde_json::json!({"type": "progress"})).unwrap();
}

fn indexed_texts(paths: &Paths) -> Vec<String> {
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut texts = Vec::new();
    index
        .for_each_record(|record| {
            texts.push(record.text);
            Ok(())
        })
        .unwrap();
    texts.sort();
    texts
}

#[test]
fn targeted_ingest_only_updates_selected_files_until_reconciliation() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let first = source.join("first.jsonl");
    let second = source.join("second.jsonl");
    append_claude_message(&first, "first original");
    append_claude_message(&second, "second original");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .unwrap()
            .files_scanned,
        2
    );
    let cache_path = paths.state.join("scan_cache.json");
    let original_cache = serde_json::to_value(ScanCache::load(&cache_path).unwrap()).unwrap();
    let state_before = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    append_claude_message(&first, "first appended");
    append_claude_message(&second, "second missed event");
    // The watcher emits canonical paths; ingestion must retain lexical
    // discovery keys rather than create duplicate state/index entries.
    let dirty = HashSet::from([fs::canonicalize(&first).unwrap()]);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let result = ingest_dirty(&paths, &index, &options, &lease, &dirty).unwrap();
    assert!(!result.full_scan);
    assert_eq!(result.report.files_scanned, 1);
    assert_eq!(result.report.records_added, 1);
    assert_eq!(
        indexed_texts(&paths),
        ["first appended", "first original", "second original"]
    );
    let state_after = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    let key = second.to_string_lossy();
    assert_eq!(
        state_after.files[key.as_ref()].offset,
        state_before.files[key.as_ref()].offset
    );
    assert_eq!(state_after.files.len(), 2);
    assert_eq!(
        serde_json::to_value(ScanCache::load(&cache_path).unwrap()).unwrap(),
        original_cache
    );

    // A no-op batch must not mark a complete scan fresh either.
    let database = rusqlite::Connection::open(paths.state.join("checkpoints.sqlite")).unwrap();
    let version: i64 = database
        .pragma_query_value(None, "data_version", |row| row.get(0))
        .unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let result = ingest_dirty(&paths, &index, &options, &lease, &dirty).unwrap();
    assert_eq!(
        database
            .pragma_query_value(None, "data_version", |row| row.get::<_, i64>(0))
            .unwrap(),
        version
    );
    assert!(!result.full_scan);
    assert_eq!(result.report.records_added, 0);
    assert_eq!(
        serde_json::to_value(ScanCache::load(&cache_path).unwrap()).unwrap(),
        original_cache
    );

    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(report.files_scanned, 2);
    assert_eq!(report.records_added, 1);
    assert_eq!(
        indexed_texts(&paths),
        [
            "first appended",
            "first original",
            "second missed event",
            "second original"
        ]
    );
}

#[test]
fn targeted_ingest_creates_and_replaces_files_without_unrelated_discovery() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let first = source.join("first.jsonl");
    append_claude_message(&first, "existing");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source.clone()];
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    // A full discovery would fail on this unrelated configured source.
    let bad_root = tmp.path().join("not-a-directory");
    fs::write(&bad_root, "not a directory").unwrap();
    let _env = EnvVarGuard::set_os(&[("OPENCODE_DATA_DIR", Some(bad_root.as_os_str()))]);
    options.include_opencode = true;
    let new_file = source.join("new.jsonl");
    append_claude_message(&new_file, "created");
    for expected in ["created", "rewritten"] {
        if expected == "rewritten" {
            fs::write(&new_file, []).unwrap();
            append_claude_message(&new_file, expected);
        }
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        let result = ingest_dirty(
            &paths,
            &index,
            &options,
            &lease,
            &HashSet::from([new_file.clone()]),
        )
        .unwrap();
        assert!(!result.full_scan);
        assert_eq!(result.report.files_scanned, 1);
        assert_eq!(result.report.records_added, 1);
        let mut expected_texts = vec!["existing".to_string(), expected.to_string()];
        expected_texts.sort();
        assert_eq!(indexed_texts(&paths), expected_texts);
    }
}

#[test]
fn targeted_ingest_escalates_pending_publication_to_full_recovery() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let first = source.join("first.jsonl");
    let second = source.join("second.jsonl");
    append_claude_message(&first, "first original");
    append_claude_message(&second, "second original");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let db = analytics_path(&paths.state);
    let mut analytics = AnalyticsWriter::open(&db).unwrap();
    analytics
        .record(&record(999, "user", "unpublished orphan"))
        .unwrap();
    analytics.flush().unwrap();
    AnalyticsStore::open(&db).unwrap().mark_complete().unwrap();
    append_claude_message(&first, "first appended");
    append_claude_message(&second, "second missed event");
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    PendingIngest {
        next_doc_id: state.next_doc_id,
        source_paths: vec![second.to_string_lossy().into_owned()],
        session_scopes: Vec::new(),
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_ingest_path(&paths), &lease)
    .unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let result = ingest_dirty(&paths, &index, &options, &lease, &HashSet::from([first])).unwrap();
    assert!(result.full_scan);
    assert_eq!(result.report.files_scanned, 2);
    assert_eq!(
        indexed_texts(&paths),
        [
            "first appended",
            "first original",
            "second missed event",
            "second original"
        ]
    );
    assert!(
        PendingIngest::load(&pending_ingest_path(&paths))
            .unwrap()
            .is_none()
    );
    let rows = AnalyticsStore::open_read_only(&db)
        .unwrap()
        .query_sessions_detailed(None, None, None, None, None)
        .unwrap();
    assert!(rows.iter().all(|row| row.source_path != "source-999.jsonl"));
}

#[test]
fn targeted_ingest_preserves_unselected_database_ownership_and_wal_updates() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("opencode");
    fs::create_dir_all(&source).unwrap();
    let first = source.join("opencode.db");
    let second = source.join("opencode-work.db");
    let create = |path: &Path, id: &str| {
        let writer = rusqlite::Connection::open(path).unwrap();
        writer.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
            CREATE TABLE session (id TEXT PRIMARY KEY, parent_id TEXT, directory TEXT, time_created INTEGER, time_updated INTEGER);
            CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT);
            CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT, data TEXT);
            CREATE TABLE event (id TEXT NOT NULL, aggregate_id TEXT NOT NULL);").unwrap();
        writer
            .execute("INSERT INTO session VALUES (?1, NULL, '/tmp', 1, 2)", [id])
            .unwrap();
        writer
            .execute(
                "INSERT INTO message VALUES ('message', ?1, 3, '{\"role\":\"assistant\"}')",
                [id],
            )
            .unwrap();
        writer
            .execute(
                "INSERT INTO part VALUES ('part', 'message', ?1)",
                [
                    serde_json::json!({"type": "text", "text": format!("{id} original")})
                        .to_string(),
                ],
            )
            .unwrap();
        writer
            .execute("INSERT INTO event VALUES ('event-1', ?1)", [id])
            .unwrap();
        writer
    };
    let first_writer = create(&first, "first");
    let second_writer = create(&second, "second");
    let _env = EnvVarGuard::set_os(&[("OPENCODE_DATA_DIR", Some(source.as_os_str()))]);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_opencode = true;
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .unwrap()
            .records_added,
        2
    );
    let second_key = second.to_string_lossy().into_owned();
    let prior = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    for (writer, id) in [(&first_writer, "first"), (&second_writer, "second")] {
        writer
            .execute(
                "UPDATE part SET data = ?1",
                [
                    serde_json::json!({"type": "text", "text": format!("{id} updated")})
                        .to_string(),
                ],
            )
            .unwrap();
        writer
            .execute("INSERT INTO event VALUES ('event-2', ?1)", [id])
            .unwrap();
    }
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let dirty = HashSet::from([source.join("opencode.db-wal")]);
    let result = ingest_dirty(&paths, &index, &options, &lease, &dirty).unwrap();
    assert!(!result.full_scan);
    assert_eq!(result.report.files_scanned, 1);
    assert_eq!(indexed_texts(&paths), ["first updated", "second original"]);
    let updated = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(
        updated.opencode_databases[&second_key],
        prior.opencode_databases[&second_key]
    );
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(indexed_texts(&paths), ["first updated", "second updated"]);

    // Ownership changes require a complete inventory, including the
    // unaffected database and any compatible legacy session store.
    first_writer
        .execute("DELETE FROM session WHERE id = 'first'", [])
        .unwrap();
    first_writer
        .execute("INSERT INTO event VALUES ('event-3', 'first')", [])
        .unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let result = ingest_dirty(&paths, &index, &options, &lease, &dirty).unwrap();
    assert!(result.full_scan);
    assert_eq!(indexed_texts(&paths), ["second updated"]);
}

#[test]
fn targeted_ingest_codex_history_uses_known_rollouts_without_discovery() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().join("custom-codex");
    let sessions = home.join("sessions");
    fs::create_dir_all(&sessions).unwrap();
    let id = "11111111-1111-1111-1111-111111111111";
    let rollout = sessions.join(format!("rollout-{id}.jsonl"));
    fs::write(&rollout, format!("{}\n{}\n",
        serde_json::json!({"type": "session_meta", "payload": {"id": id, "cwd": "/tmp"}}),
        serde_json::json!({"type": "response_item", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "rollout original"}]}}),
    )).unwrap();
    let history = home.join("history.jsonl");
    fs::write(
        &history,
        format!(
            "{}\n",
            serde_json::json!({"session_id": id, "text": "duplicate history", "ts": 1})
        ),
    )
    .unwrap();
    let _env = EnvVarGuard::set_os(&[("CODEX_HOME", Some(home.as_os_str()))]);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_codex = true;
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(indexed_texts(&paths), ["rollout original"]);
    let mut file = fs::OpenOptions::new().append(true).open(&history).unwrap();
    for (session_id, text) in [(id, "duplicate append"), ("history-only", "history only")] {
        writeln!(
            file,
            "{}",
            serde_json::json!({"session_id": session_id, "text": text, "ts": 2})
        )
        .unwrap();
    }
    drop(file);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let result = ingest_dirty(&paths, &index, &options, &lease, &HashSet::from([history])).unwrap();
    assert!(!result.full_scan);
    assert_eq!(result.report.files_scanned, 1);
    assert_eq!(indexed_texts(&paths), ["history only", "rollout original"]);
}

fn codex_rollout(id: &str, text: &str) -> String {
    format!(
        "{}\n{}\n",
        serde_json::json!({"type": "session_meta", "payload": {"id": id, "cwd": "/tmp"}}),
        serde_json::json!({"type": "response_item", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": text}]}}),
    )
}

fn compress_rollout(path: &Path, contents: &str) -> PathBuf {
    let compressed = PathBuf::from(format!("{}.zst", path.display()));
    fs::write(
        &compressed,
        zstd::encode_all(contents.as_bytes(), 3).expect("compress rollout"),
    )
    .unwrap();
    compressed
}

fn session_source_paths(paths: &Paths, session_id: &str) -> Vec<String> {
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut source_paths = index
        .records_by_session_id(session_id)
        .unwrap()
        .into_iter()
        .map(|record| record.source_path)
        .collect::<Vec<_>>();
    source_paths.sort();
    source_paths
}

#[test]
fn codex_compressed_rollouts_are_indexed_under_their_real_path() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().join("codex");
    let sessions = home.join("sessions/2026/09/30");
    let archived = home.join("archived_sessions");
    fs::create_dir_all(&sessions).unwrap();
    fs::create_dir_all(&archived).unwrap();
    let active_id = "019a0000-0000-7000-8000-000000000001";
    let archived_id = "019a0000-0000-7000-8000-000000000002";
    let active = compress_rollout(
        &sessions.join(format!("rollout-2026-09-30T10-00-00-{active_id}.jsonl")),
        &codex_rollout(active_id, "compressed active"),
    );
    let archived = compress_rollout(
        &archived.join(format!("rollout-2026-09-01T10-00-00-{archived_id}.jsonl")),
        &codex_rollout(archived_id, "compressed archived"),
    );
    let _env = EnvVarGuard::set_os(&[("CODEX_HOME", Some(home.as_os_str()))]);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_codex = true;
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);

    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(report.files_skipped, 0);
    assert_eq!(
        indexed_texts(&paths),
        ["compressed active", "compressed archived"]
    );
    for (id, path) in [(active_id, &active), (archived_id, &archived)] {
        let path = path.to_string_lossy().into_owned();
        assert_eq!(session_source_paths(&paths, id), [path]);
    }
    let reader = SearchIndex::open_or_create(&paths.index).unwrap();
    let source_path = active.to_string_lossy().into_owned();
    let (page, _) = reader
        .records_by_session_path_page(active_id, Some(&source_path), 0, 10)
        .unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].text, "compressed active");
    assert_eq!(
        crate::sources::codex::probe(&active)
            .unwrap()
            .session
            .session_id,
        active_id
    );
    drop(reader);

    // The checkpoint keeps the compressed size, so an unchanged archive is not reparsed.
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(report.records_added, 0);
    assert_eq!(report.files_skipped, report.files_scanned);
}

#[test]
fn codex_rollout_compressed_in_place_keeps_one_session() {
    let _guard = env_lock();
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().join("codex");
    let sessions = home.join("sessions/2026/09/30");
    fs::create_dir_all(&sessions).unwrap();
    let id = "019a0000-0000-7000-8000-000000000003";
    let plain = sessions.join(format!("rollout-2026-09-30T10-00-00-{id}.jsonl"));
    let contents = codex_rollout(id, "rollout before compression");
    fs::write(&plain, &contents).unwrap();
    let _env = EnvVarGuard::set_os(&[("CODEX_HOME", Some(home.as_os_str()))]);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_codex = true;
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let plain_path = plain.to_string_lossy().into_owned();
    assert_eq!(session_source_paths(&paths, id), [plain_path.clone()]);

    // Codex writes the archive beside the original before removing it. Neither a watcher
    // hint for the archive nor a full scan may index the session a second time.
    let compressed = compress_rollout(&plain, &contents);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_dirty(
        &paths,
        &index,
        &options,
        &lease,
        &HashSet::from([compressed.clone()]),
    )
    .unwrap();
    assert_eq!(session_source_paths(&paths, id), [plain_path.clone()]);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(session_source_paths(&paths, id), [plain_path.clone()]);

    // Once the original is gone, the archive takes over without losing the session.
    fs::remove_file(&plain).unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let result = ingest_dirty(&paths, &index, &options, &lease, &HashSet::from([plain])).unwrap();
    assert!(result.full_scan);
    let compressed_path = compressed.to_string_lossy().into_owned();
    assert_eq!(session_source_paths(&paths, id), [compressed_path.clone()]);
    assert_eq!(indexed_texts(&paths), ["rollout before compression"]);
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert!(!state.files.contains_key(&plain_path));
    assert!(state.files.contains_key(&compressed_path));

    // A plain copy that reappears beside the indexed archive takes the session back.
    let restored = PathBuf::from(&plain_path);
    fs::write(&restored, &contents).unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_dirty(&paths, &index, &options, &lease, &HashSet::from([restored])).unwrap();
    assert_eq!(session_source_paths(&paths, id), [plain_path.clone()]);
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert!(state.files.contains_key(&plain_path));
    assert!(!state.files.contains_key(&compressed_path));
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(session_source_paths(&paths, id), [plain_path]);
}

#[test]
fn growth_of_a_compressed_codex_rollout_reparses_it_whole() {
    use std::io::Write;
    let tmp = tempfile::tempdir().unwrap();
    let id = "019a0000-0000-7000-8000-000000000004";
    let path = compress_rollout(
        &tmp.path().join(format!("rollout-{id}.jsonl")),
        &codex_rollout(id, "first"),
    );
    let metadata = path.metadata().unwrap();
    let (task, _) =
        discovery::prepare_file_task(path.clone(), SourceKind::Codex, false, &metadata, None);
    let state = execution::completed_file_state(&task, metadata.len(), 2, Some(2), HashMap::new());

    // A second zstd frame grows the file in place without touching its prefix, which is
    // what a plain transcript's append looks like to change detection.
    let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&zstd::encode_all(codex_rollout(id, "second").as_bytes(), 3).unwrap())
        .unwrap();
    drop(file);
    let grown = path.metadata().unwrap();
    assert!(grown.len() > metadata.len());
    let (task, skip) =
        discovery::prepare_file_task(path, SourceKind::Codex, false, &grown, Some(&state));
    assert!(!skip);
    assert!(task.change.replaces_records(), "{:?}", task.change);
    assert_eq!(task.offset, 0);
    assert_eq!(task.legacy_turn_id, Some(0));
}

#[test]
fn full_reconciliation_removes_confirmed_missing_transcript_everywhere() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let removed = source.join("removed.jsonl");
    let surviving = source.join("surviving.jsonl");
    append_claude_message(&removed, "remove this transcript");
    append_claude_message(&surviving, "keep this transcript");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    drop(index);

    let removed_path = removed.to_string_lossy().into_owned();
    let surviving_path = surviving.to_string_lossy().into_owned();
    let mut removed_doc_ids = HashSet::new();
    let mut surviving_doc_ids = HashSet::new();
    SearchIndex::open_or_create(&paths.index)
        .unwrap()
        .for_each_record(|record| {
            if record.source_path == removed_path {
                removed_doc_ids.insert(record.doc_id);
            } else if record.source_path == surviving_path {
                surviving_doc_ids.insert(record.doc_id);
            }
            Ok(())
        })
        .unwrap();
    let mut vectors = VectorIndex::open_or_create(&paths.vectors, 4, Some("test-model")).unwrap();
    for doc_id in removed_doc_ids.iter().chain(surviving_doc_ids.iter()) {
        vectors.add(*doc_id, &[0.0; 4]).unwrap();
    }
    vectors.save().unwrap();

    fs::remove_file(&removed).unwrap();
    // A targeted event for the surviving file must not infer global
    // absence from its partial inventory.
    let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    let dirty = ingest_dirty(
        &paths,
        &index,
        &options,
        &lease,
        &HashSet::from([surviving.clone()]),
    )
    .unwrap();
    assert!(!dirty.full_scan);
    assert!(
        IngestState::load(&paths.state.join("ingest.json"))
            .unwrap()
            .files
            .contains_key(&removed_path)
    );

    let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(report.records_added, 0);
    assert_eq!(indexed_texts(&paths), ["keep this transcript"]);

    let analytics = AnalyticsStore::open(analytics_path(&paths.state)).unwrap();
    let sessions = analytics
        .query_sessions_detailed(None, None, None, None, None)
        .unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].source_path, surviving_path);
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert!(!state.files.contains_key(&removed_path));
    assert!(state.files.contains_key(&surviving_path));
    let vector_inventory = VectorIndex::inventory(&paths.vectors).unwrap().unwrap();
    assert_eq!(vector_inventory.doc_ids, surviving_doc_ids);

    let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .unwrap()
            .records_added,
        0,
        "a repeated full reconciliation is idempotent"
    );

    append_claude_message(&removed, "recreated transcript");
    let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .unwrap()
            .records_added,
        1
    );
    assert_eq!(
        indexed_texts(&paths),
        ["keep this transcript", "recreated transcript"]
    );
    assert!(
        IngestState::load(&paths.state.join("ingest.json"))
            .unwrap()
            .files
            .contains_key(&removed_path)
    );
}

#[test]
fn full_reconciliation_keeps_history_when_a_transcript_parent_is_unavailable() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("claude");
    let project = root.join("project");
    let transcript = project.join("session.jsonl");
    fs::create_dir_all(&project).unwrap();
    append_claude_message(&transcript, "must survive unavailable parent");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![root];
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();

    let source_path = transcript.to_string_lossy().into_owned();
    fs::remove_dir_all(&project).unwrap();
    let report = ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();

    assert_eq!(report.records_added, 0);
    assert_eq!(indexed_texts(&paths), ["must survive unavailable parent"]);
    assert!(
        IngestState::load(&paths.state.join("ingest.json"))
            .unwrap()
            .files
            .contains_key(&source_path)
    );
}

#[test]
fn background_marker_completed_after_partial_ingest_reclassifies_session() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    // Keep appends beyond the identity prefix so only incremental parsing
    // can discover the marker, rather than a replacement-triggered parse.
    append_claude_message(&transcript, &"initial text ".repeat(500));
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    let marker = r#"{"type":"assistant","sessionKind":"bg","message":{"content":"background"}}"#;
    let split = marker.len() / 2;
    let marker_offset = transcript.metadata().unwrap().len();
    {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        file.write_all(&marker.as_bytes()[..split]).unwrap();
    }
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(
        state.files[transcript.to_str().unwrap()].offset,
        marker_offset
    );
    {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap();
        file.write_all(&marker.as_bytes()[split..]).unwrap();
        file.write_all(b"\n").unwrap();
    }
    append_claude_message(&transcript, "after background marker");
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(
        state.files[transcript.to_str().unwrap()].claude_background,
        Some(true)
    );
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut count = 0;
    index
        .for_each_record(|record| {
            count += 1;
            assert_eq!(record.links.conversation_kind.as_deref(), Some("subagent"));
            Ok(())
        })
        .unwrap();
    assert_eq!(count, 3);
}

#[test]
fn incremental_claude_background_marker_reclassifies_prior_records() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "before background marker");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();

    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&transcript)
        .unwrap();
    writeln!(
        file,
        "{}",
        serde_json::json!({
            "type": "assistant", "sessionKind": "bg", "uuid": "background-marker",
            "message": {"role": "assistant", "content": "background marker"},
        })
    )
    .unwrap();
    ingest_dirty(
        &paths,
        &open_search_index(&paths),
        &options,
        &lease,
        &HashSet::from([transcript.clone()]),
    )
    .unwrap();

    let source_path = transcript.to_string_lossy().into_owned();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut records = Vec::new();
    index
        .for_each_record(|record| {
            if record.source_path == source_path {
                records.push(record);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(records.len(), 2);
    assert!(
        records
            .iter()
            .all(|record| { record.links.conversation_kind.as_deref() == Some("subagent") })
    );
    let sessions = AnalyticsStore::open(analytics_path(&paths.state))
        .unwrap()
        .query_sessions_detailed(None, None, None, None, None)
        .unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].conversation_kind.as_deref(), Some("subagent"));
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(state.files[&source_path].claude_background, Some(true));
}

#[test]
fn claude_parser_defers_background_marker_appended_after_task_boundary() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "initial record");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();

    let source_path = transcript.to_string_lossy().into_owned();
    let mut state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    append_claude_message(&transcript, "within task boundary");
    let background_marker = serde_json::to_string(&serde_json::json!({
        "type": "assistant", "sessionKind": "bg", "uuid": "late-background-marker",
        "message": {"role": "assistant", "content": "late background marker"},
    }))
    .unwrap();
    let split_at = background_marker.len() / 2;
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&transcript)
        .unwrap();
    file.write_all(&background_marker.as_bytes()[..split_at])
        .unwrap();
    drop(file);
    let metadata = transcript.metadata().unwrap();
    let (task, skip) = discovery::prepare_file_task(
        transcript.clone(),
        SourceKind::Claude,
        false,
        &metadata,
        state.files.get(&source_path),
    );
    assert!(!skip);
    assert_eq!(task.claude_background, Some(false));

    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&transcript)
        .unwrap();
    file.write_all(&background_marker.as_bytes()[split_at..])
        .unwrap();
    file.write_all(b"\n").unwrap();
    drop(file);

    let mut parsed_records = Vec::new();
    let (parsed, background_session) = crate::sources::claude::parse_index_records_with_background(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        false,
        task.claude_background,
        task.size,
        &AtomicU64::new(state.next_doc_id),
        |record| {
            parsed_records.push(record);
            Ok(())
        },
    )
    .unwrap();
    assert!(parsed.offset < task.size);
    assert!(!background_session);
    assert_eq!(parsed_records.len(), 1);

    let mut bounded_state = execution::completed_file_state(
        &task,
        parsed.offset,
        parsed.turn_id,
        parsed.legacy_turn_id,
        parsed.pending_tool_calls,
    );
    bounded_state.claude_background = Some(background_session);
    state.files.insert(source_path.clone(), bounded_state);
    state
        .save_with_lease(&paths.state.join("ingest.json"), &lease)
        .unwrap();

    ingest_dirty(
        &paths,
        &open_search_index(&paths),
        &options,
        &lease,
        &HashSet::from([transcript]),
    )
    .unwrap();

    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut records = Vec::new();
    index
        .for_each_record(|record| {
            if record.source_path == source_path {
                records.push(record);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(records.len(), 3);
    assert!(
        records
            .iter()
            .all(|record| { record.links.conversation_kind.as_deref() == Some("subagent") })
    );
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(state.files[&source_path].claude_background, Some(true));
}

#[test]
fn antigravity_ingest_tracks_wal_updates_and_checkpoint_without_duplicates() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("gemini");
    let database = source.join("antigravity-ide/conversations/session.db");
    fs::create_dir_all(database.parent().unwrap()).unwrap();
    let _env = EnvVarGuard::set_os(&[("ANTIGRAVITY_HOME", Some(source.as_os_str()))]);
    let writer = rusqlite::Connection::open(&database).unwrap();
    writer.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
        CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, step_payload BLOB);").unwrap();
    // Protobuf user step: field 19 { field 2: text }.
    let put = |text: &str| {
        let mut payload = vec![0x9a, 0x01, (text.len() + 2) as u8, 0x12, text.len() as u8];
        payload.extend_from_slice(text.as_bytes());
        writer
            .execute(
                "INSERT OR REPLACE INTO steps VALUES (0, 14, 3, ?1)",
                [payload],
            )
            .unwrap();
    };
    put("original");
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_antigravity = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let full = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };
    assert_eq!(full().records_added, 1);
    assert_eq!(indexed_texts(&paths), ["original"]);
    assert_eq!(full().records_added, 0);
    let before = database.metadata().unwrap();
    put("updated");
    assert_eq!(
        database.metadata().unwrap().modified().unwrap(),
        before.modified().unwrap()
    );
    assert_eq!(database.metadata().unwrap().len(), before.len());
    assert!(crate::watch::dirty_needs_ingest(&paths, &HashSet::from([database.clone()])).unwrap());
    let wal = database.with_file_name("session.db-wal");
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let result = ingest_dirty(&paths, &index, &options, &lease, &HashSet::from([wal])).unwrap();
    assert!(!result.full_scan);
    assert_eq!(result.report.records_added, 1);
    assert_eq!(indexed_texts(&paths), ["updated"]);
    assert!(!crate::watch::dirty_needs_ingest(&paths, &HashSet::from([database.clone()])).unwrap());
    put("full scan update");
    assert_eq!(full().records_added, 1);
    assert_eq!(indexed_texts(&paths), ["full scan update"]);
    writer
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    full();
    assert_eq!(indexed_texts(&paths), ["full scan update"]);
    drop(writer);
    full();
    assert_eq!(indexed_texts(&paths), ["full scan update"]);
    assert_eq!(full().records_added, 0);
}

#[test]
fn antigravity_cli_transcript_ingests_through_full_scan_and_dirty_selection() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("gemini");
    let logs = source.join("antigravity-cli/brain/sess-uuid-789/.system_generated/logs");
    fs::create_dir_all(&logs).unwrap();
    let transcript = logs.join("transcript.jsonl");
    let _env = EnvVarGuard::set_os(&[("ANTIGRAVITY_HOME", Some(source.as_os_str()))]);
    let write_transcript = |lines: &[&str]| fs::write(&transcript, lines.join("\n")).unwrap();
    write_transcript(&[
        r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-09-15T23:44:54Z","content":"<USER_REQUEST>\nfind the leak\n</USER_REQUEST>"}"#,
        r#"{"step_index":1,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"2026-09-15T23:44:56Z","content":"patched it"}"#,
    ]);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_antigravity = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let full = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };
    assert_eq!(full().records_added, 2);
    assert_eq!(indexed_texts(&paths), ["find the leak", "patched it"]);
    assert_eq!(full().records_added, 0);

    // The dirty path routes transcript.jsonl through selection (not just .db).
    write_transcript(&[
        r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-09-15T23:44:54Z","content":"<USER_REQUEST>\nfind the leak\n</USER_REQUEST>"}"#,
        r#"{"step_index":1,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"2026-09-15T23:44:56Z","content":"patched it"}"#,
        r#"{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"2026-09-15T23:44:58Z","content":"shipped"}"#,
    ]);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let result = ingest_dirty(
        &paths,
        &index,
        &options,
        &lease,
        &HashSet::from([transcript.clone()]),
    )
    .unwrap();
    assert!(!result.full_scan);
    assert_eq!(
        indexed_texts(&paths),
        ["find the leak", "patched it", "shipped"]
    );
}

#[test]
fn antigravity_glob_promotes_new_profiles_and_falls_back_after_moves_and_exclusions() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_antigravity = true;
    options.antigravity_paths = Some(
        ["native", "accounts/*/store"]
            .map(|pattern| crate::config::AntigravityPath {
                path: temp.path().join(pattern).to_string_lossy().into_owned(),
                resume: true,
            })
            .to_vec(),
    );
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let write = |path: &Path, content: &str| {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            path,
            serde_json::json!({"type": "USER_INPUT", "status": "DONE", "content": content})
                .to_string(),
        )
        .unwrap();
    };
    let logs = Path::new("brain/session/.system_generated/logs");
    let native = temp
        .path()
        .join("native/antigravity-acp")
        .join(logs)
        .join("transcript.jsonl");
    write(&native, "native");
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    assert_eq!(indexed_texts(&paths), ["native"]);

    let account = temp.path().join("accounts/one");
    let full = account
        .join("store")
        .join(logs)
        .join("transcript_full.jsonl");
    write(&full, "complete");
    let refresh = |hint: PathBuf| {
        ingest_dirty(
            &paths,
            &open_search_index(&paths),
            &options,
            &lease,
            &HashSet::from([hint]),
        )
        .unwrap()
    };
    assert!(!refresh(full.clone()).full_scan);
    assert_eq!(indexed_texts(&paths), ["complete"]);

    // A disappeared wildcard directory no longer participates in projection_paths.
    let moved = temp.path().join("away");
    fs::rename(&account, &moved).unwrap();
    assert!(refresh(account.clone()).full_scan);
    assert_eq!(indexed_texts(&paths), ["native"]);
    fs::rename(&moved, &account).unwrap();
    assert!(refresh(account.clone()).full_scan);
    assert_eq!(indexed_texts(&paths), ["complete"]);

    options.exclude_patterns = vec!["**/accounts/**".into()];
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    assert_eq!(indexed_texts(&paths), ["native"]);

    // The store's internal trajectory ID need not match the filename.
    options.exclude_patterns.clear();
    fs::remove_file(&native).unwrap();
    let database = account.join("store/conversations/session.db");
    fs::create_dir_all(database.parent().unwrap()).unwrap();
    fs::remove_file(full).unwrap();
    let db = rusqlite::Connection::open(&database).unwrap();
    db.execute_batch("create table trajectory_meta (trajectory_id text);
        insert into trajectory_meta values ('internal-id');
        create table steps (idx integer primary key, step_type integer, status integer, step_payload blob);").unwrap();
    db.execute(
        "insert into steps values (0,14,3,?1)",
        [b"\x9a\x01\x0a\x12\x08database".as_slice()],
    )
    .unwrap();
    drop(db);
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    assert_eq!(indexed_texts(&paths), ["database"]);
    fs::rename(&account, &moved).unwrap();
    write(&native, "restored");
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    assert_eq!(indexed_texts(&paths), ["restored"]);
}

#[test]
fn antigravity_projection_changes_retire_all_published_state() {
    let _guard = env_lock();
    for dirty in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("gemini");
        let logs = source.join("antigravity-cli/brain/session/.system_generated/logs");
        fs::create_dir_all(&logs).unwrap();
        let _env = EnvVarGuard::set_os(&[("ANTIGRAVITY_HOME", Some(source.as_os_str()))]);
        let overview = logs.join("overview.txt");
        let database = source.join("antigravity-ide/conversations/session.db");
        let transcript = logs.join("transcript.jsonl");
        let full_transcript = logs.join("transcript_full.jsonl");
        let candidates = [&overview, &database, &transcript, &full_transcript]
            .map(|path| path.to_string_lossy().into_owned())
            .into_iter()
            .collect::<HashSet<_>>();
        fs::write(
            &overview,
            r#"{"type":"USER_INPUT","status":"DONE","content":"overview"}"#,
        )
        .unwrap();
        let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let lease = ingest_lease(&paths);
        let mut options = ingest_options(false, ModelChoice::gemma());
        options.include_antigravity = true;
        let refresh = |hint: &Path| {
            let index = open_search_index(&paths);
            if dirty {
                ingest_dirty(
                    &paths,
                    &index,
                    &options,
                    &lease,
                    &HashSet::from([hint.to_path_buf()]),
                )
                .unwrap();
            } else {
                ingest_all(&paths, &index, &options, &lease).unwrap();
            }
        };
        let assert_owner = |owner: &Path, expected: &str| {
            assert_eq!(indexed_texts(&paths), [expected]);
            let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
            assert_eq!(
                state.files.keys().cloned().collect::<HashSet<_>>(),
                HashSet::from([owner.to_string_lossy().into_owned()])
            );
            let analytics = AnalyticsStore::open_read_only(analytics_path(&paths.state)).unwrap();
            assert_eq!(
                analytics.source_paths(&candidates).unwrap(),
                HashSet::from([owner.to_string_lossy().into_owned()])
            );
        };
        refresh(&overview);
        assert_owner(&overview, "overview");
        let old_record = open_search_index(&paths)
            .records_by_session_id("session")
            .unwrap()
            .remove(0);
        let mut vectors = VectorIndex::open_or_create(&paths.vectors, 4, Some("fixture")).unwrap();
        vectors
            .add(old_record.doc_id, &[1.0, 0.0, 0.0, 0.0])
            .unwrap();
        vectors.save().unwrap();
        drop(vectors);

        fs::create_dir_all(database.parent().unwrap()).unwrap();
        let db = rusqlite::Connection::open(&database).unwrap();
        db.execute_batch("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, step_payload BLOB);").unwrap();
        db.execute(
            "INSERT INTO steps VALUES (0,14,3,?1)",
            [b"\x9a\x01\x0a\x12\x08database".as_slice()],
        )
        .unwrap();
        drop(db);
        refresh(&database);
        assert_owner(&database, "database");
        assert!(
            !VectorIndex::inventory(&paths.vectors)
                .unwrap()
                .unwrap()
                .doc_ids
                .contains(&old_record.doc_id)
        );

        fs::write(
            &transcript,
            r#"{"type":"USER_INPUT","status":"DONE","content":"transcript"}"#,
        )
        .unwrap();
        refresh(&transcript);
        assert_owner(&transcript, "transcript");
        for sibling in [&overview, &database] {
            refresh(sibling);
            assert_owner(&transcript, "transcript");
        }

        // Simulate pre-upgrade duplicates with no checkpoint for the stale path.
        let index = open_search_index(&paths);
        let mut writer = index.writer().unwrap();
        index.add_record(&mut writer, &old_record).unwrap();
        writer.commit().unwrap();
        drop(writer);
        let mut analytics = AnalyticsWriter::open(analytics_path(&paths.state)).unwrap();
        analytics.record(&old_record).unwrap();
        analytics.flush().unwrap();
        drop(analytics);
        refresh(&overview);
        assert_owner(&transcript, "transcript");

        fs::write(
            &full_transcript,
            r#"{"type":"VIEW_FILE","content":"fullonlysentinel"}"#,
        )
        .unwrap();
        refresh(&full_transcript);
        assert_owner(&full_transcript, "fullonlysentinel");
        for sibling in [&overview, &database, &transcript] {
            refresh(sibling);
            assert_owner(&full_transcript, "fullonlysentinel");
        }
        fs::remove_file(&full_transcript).unwrap();
        refresh(&full_transcript);
        assert_owner(&transcript, "transcript");
    }
}

#[test]
fn bob_ingest_replays_changed_tasks_and_reconciles_deleted_ones() {
    use crate::sources::bob::{fixtures, virtual_path};

    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("bob").join("db").join("bob.db");
    let _env = EnvVarGuard::set_os(&[("MEMEX_BOB_DB", Some(database.as_os_str()))]);
    let writer = fixtures::create(&database);
    let user = |text: &str, ts: i64| {
        format!(r#"{{"role":"user","content":"{text}","_meta":{{"timestamp":{ts}}}}}"#)
    };
    fixtures::insert_task(
        &writer,
        "task-a",
        None,
        "normal",
        "file:/work/a",
        "A",
        1_000,
    );
    fixtures::insert_task(
        &writer,
        "task-b",
        None,
        "normal",
        "file:/work/b",
        "B",
        1_000,
    );
    fixtures::insert_message(&writer, "a1", "task-a", "user", &user("alpha", 1), 1);
    fixtures::insert_message(&writer, "b1", "task-b", "user", &user("bravo", 2), 2);

    let mut options = ingest_options(false, ModelChoice::default());
    options.include_bob = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let full = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };

    let report = full();
    assert_eq!(report.files_scanned, 2);
    assert_eq!(report.records_added, 2);
    assert_eq!(indexed_texts(&paths), ["alpha", "bravo"]);
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let records = index.records_by_session_id("task-a").unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].source, SourceKind::Bob);
    assert_eq!(records[0].project, "a");
    assert_eq!(
        records[0].source_path,
        virtual_path(&database, "task-a").to_string_lossy()
    );
    drop(index);

    // Nothing changed: every task is skipped.
    let report = full();
    assert_eq!(report.records_added, 0);
    assert_eq!(report.files_skipped, 2);

    // A new message only replays its own task, even though the main database file
    // is untouched (the commit lives in the WAL).
    let before = database.metadata().unwrap();
    fixtures::insert_message(&writer, "a2", "task-a", "user", &user("alpha two", 3), 3);
    writer
        .execute("UPDATE tasks SET updated_at = 2000 WHERE id = 'task-a'", [])
        .unwrap();
    assert_eq!(database.metadata().unwrap().len(), before.len());
    let report = full();
    assert_eq!(report.files_scanned, 2);
    assert_eq!(report.files_skipped, 1);
    assert_eq!(report.records_added, 2);
    assert_eq!(indexed_texts(&paths), ["alpha", "alpha two", "bravo"]);
    assert!(crate::watch::dirty_needs_ingest(&paths, &HashSet::from([database.clone()])).unwrap());

    // Deleting a task removes its records on the next scan.
    writer
        .execute_batch(
            "DELETE FROM messages WHERE task_id = 'task-b'; DELETE FROM tasks WHERE id = 'task-b';",
        )
        .unwrap();
    full();
    assert_eq!(indexed_texts(&paths), ["alpha", "alpha two"]);
    assert_eq!(full().records_added, 0);

    // A watcher hint for the database (or its WAL) narrows the refresh to Bob only.
    fixtures::insert_message(&writer, "a3", "task-a", "user", &user("alpha three", 4), 4);
    writer
        .execute("UPDATE tasks SET updated_at = 3000 WHERE id = 'task-a'", [])
        .unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let wal = database.with_file_name("bob.db-wal");
    let result = ingest_dirty(&paths, &index, &options, &lease, &HashSet::from([wal])).unwrap();
    assert!(!result.full_scan);
    assert_eq!(result.report.files_scanned, 1);
    assert_eq!(result.report.records_added, 3);
    assert_eq!(indexed_texts(&paths), ["alpha", "alpha three", "alpha two"]);
    drop(index);

    // Deleting the database itself drops every task it owned.
    drop(writer);
    for suffix in ["", "-wal", "-shm"] {
        let _ = fs::remove_file(database.with_file_name(format!("bob.db{suffix}")));
    }
    let report = full();
    assert_eq!(report.files_scanned, 0);
    assert!(indexed_texts(&paths).is_empty());
}

#[test]
fn bob_ingest_accepts_custom_database_names_and_skips_unreadable_ones() {
    use crate::sources::bob::fixtures;

    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let custom = temp.path().join("custom").join("mybob.sqlite");
    let broken = temp.path().join("broken.db");
    fs::write(&broken, "not a database").unwrap();
    let configured = format!("{},{}", custom.display(), broken.display());
    let _env = EnvVarGuard::set(&[("MEMEX_BOB_DB", Some(configured.as_str()))]);
    let writer = fixtures::create(&custom);
    fixtures::insert_task(
        &writer,
        "task-a",
        None,
        "normal",
        "file:/work/a",
        "A",
        1_000,
    );
    fixtures::insert_message(
        &writer,
        "a1",
        "task-a",
        "user",
        r#"{"role":"user","content":"alpha"}"#,
        1,
    );

    let mut options = ingest_options(false, ModelChoice::default());
    options.include_bob = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    // The unreadable database is skipped without aborting the refresh, and named.
    assert_eq!(report.records_added, 1);
    assert_eq!(report.files_skipped, 1);
    assert_eq!(indexed_texts(&paths), ["alpha"]);
    assert_eq!(
        report.diagnostics.unreadable_sources,
        vec![broken.to_string_lossy().into_owned()]
    );
}

#[cfg(unix)]
#[test]
fn bob_exclusions_match_the_real_directory_of_a_symlinked_database() {
    use crate::sources::bob::fixtures;

    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let real = temp.path().join("real");
    fs::create_dir_all(&real).unwrap();
    let link = temp.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let configured = link.join("bob.db");
    let _env = EnvVarGuard::set_os(&[("MEMEX_BOB_DB", Some(configured.as_os_str()))]);
    let writer = fixtures::create(&real.join("bob.db"));
    fixtures::insert_task(
        &writer,
        "task-a",
        None,
        "normal",
        "file:/work/a",
        "A",
        1_000,
    );
    fixtures::insert_message(
        &writer,
        "a1",
        "task-a",
        "user",
        r#"{"role":"user","content":"alpha","_meta":{"timestamp":1}}"#,
        1,
    );

    let mut options = ingest_options(false, ModelChoice::default());
    options.include_bob = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let run = |options: &IngestOptions| {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, options, &lease).unwrap()
    };
    assert_eq!(run(&options).records_added, 1);
    assert_eq!(indexed_texts(&paths), ["alpha"]);

    // Both a directory glob and an exact canonical database exclusion clean up aliases.
    for pattern in [
        format!("{}/**", real.canonicalize().unwrap().display()),
        real.canonicalize()
            .unwrap()
            .join("bob.db")
            .to_string_lossy()
            .into_owned(),
    ] {
        options.exclude_patterns = vec![pattern];
        let report = run(&options);
        assert_eq!(report.records_added, 0);
        assert_eq!(report.files_skipped, 1);
        assert!(indexed_texts(&paths).is_empty());
        options.exclude_patterns.clear();
        assert_eq!(run(&options).records_added, 1);
    }
}

#[test]
fn bob_unreadable_database_is_reported_even_when_nothing_else_changes() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let broken = temp.path().join("broken.db");
    fs::write(&broken, "not a database").unwrap();
    let _env = EnvVarGuard::set_os(&[("MEMEX_BOB_DB", Some(broken.as_os_str()))]);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_bob = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    for _ in 0..2 {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        let report = ingest_all(&paths, &index, &options, &lease).unwrap();
        assert_eq!(report.records_added, 0);
        assert_eq!(
            report.diagnostics.unreadable_sources,
            vec![broken.to_string_lossy().into_owned()]
        );
    }
}

#[test]
fn bob_recovery_keeps_history_while_its_database_is_unreadable() {
    use crate::sources::bob::{fixtures, virtual_path};

    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("bob").join("db").join("bob.db");
    let _env = EnvVarGuard::set_os(&[("MEMEX_BOB_DB", Some(database.as_os_str()))]);
    let writer = fixtures::create(&database);
    fixtures::insert_task(
        &writer,
        "task-a",
        None,
        "normal",
        "file:/work/a",
        "A",
        1_000,
    );
    fixtures::insert_message(
        &writer,
        "a1",
        "task-a",
        "user",
        r#"{"role":"user","content":"alpha","_meta":{"timestamp":1}}"#,
        1,
    );
    writer
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    drop(writer);

    let mut options = ingest_options(false, ModelChoice::default());
    options.include_bob = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let full = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };
    assert_eq!(full().records_added, 1);
    assert_eq!(indexed_texts(&paths), ["alpha"]);

    // An interrupted replay left a publication intent naming the task, and the database
    // is unreadable when recovery runs: the indexed history must survive.
    let task_path = virtual_path(&database, "task-a")
        .to_string_lossy()
        .into_owned();
    PendingIngest {
        next_doc_id: 100,
        source_paths: vec![task_path],
        session_scopes: Vec::new(),
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_ingest_path(&paths), &lease)
    .unwrap();
    let original = fs::read(&database).unwrap();
    fs::write(&database, "not a database").unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let error = ingest_all(&paths, &index, &options, &lease).unwrap_err();
    assert!(
        error.to_string().contains("interrupted replay"),
        "{error:#}"
    );
    drop(index);
    assert_eq!(indexed_texts(&paths), ["alpha"]);

    // Once readable again the recovery replays the task exactly once.
    fs::write(&database, original).unwrap();
    assert_eq!(full().records_added, 1);
    assert_eq!(indexed_texts(&paths), ["alpha"]);
    assert_eq!(full().records_added, 0);
}

#[test]
fn cleanup_recovery_restores_reparsed_survivor_vectors() {
    assert_recovers_vector_crash(false, false);
    assert_recovers_vector_crash(true, false);
}

#[test]
fn cleanup_only_vector_recovery_reconciles_orphans_without_deletion_targets() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = save_search_records(
        &paths,
        &[record(1, "user", "first"), record(2, "assistant", "second")],
    );
    index.publish_generation_if_uninitialized().unwrap();
    let mut vectors =
        VectorIndex::open_or_create(&paths.vectors, 4, Some("test-model")).expect("create vectors");
    vectors.add(1, &[0.0; 4]).unwrap();
    vectors.add(2, &[0.0; 4]).unwrap();
    // This is an orphan from the interrupted vector generation. The marker
    // has no deletion path or session scope, so only live-ID reconciliation
    // can remove it after lexical publication has already completed.
    vectors.add(99, &[0.0; 4]).unwrap();
    vectors.save().unwrap();

    let recovery_lease = ingest_lease(&paths);
    IngestState {
        next_doc_id: 3,
        ..IngestState::default()
    }
    .save_with_lease(&paths.state.join("ingest.json"), &recovery_lease)
    .unwrap();
    PendingIngest {
        next_doc_id: 3,
        source_paths: Vec::new(),
        vector_delete_paths: Vec::new(),
        session_scopes: Vec::new(),
        vector_publication: true,
        embedding_publication: Some(false),
    }
    .save_with_lease(&pending_ingest_path(&paths), &recovery_lease)
    .unwrap();
    drop(recovery_lease);

    // A cleanup-only recovery must be able to use the existing vector
    // store even when the configured embedding model is unavailable.
    let options = ingest_options(false, ModelChoice::gemma());
    ingest_all(
        &paths,
        &open_search_index(&paths),
        &options,
        &ingest_lease(&paths),
    )
    .unwrap();

    assert_eq!(
        VectorIndex::inventory(&paths.vectors)
            .unwrap()
            .unwrap()
            .doc_ids,
        HashSet::from([1, 2])
    );
    assert_eq!(
        PendingIngest::load(&pending_ingest_path(&paths)).unwrap(),
        None
    );
}

#[test]
fn rebuilding_empty_index_replaces_stale_catalog_rows() {
    for has_transcript in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let source_dir = temp.path().join("transcripts");
        fs::create_dir_all(&source_dir).unwrap();
        let transcript = source_dir.join("archived.jsonl");
        if has_transcript {
            fs::write(&transcript, br#"{"type":"user","sessionId":"session","message":{"role":"user","content":[{"type":"text","text":"Actual request"}]},"uuid":"u1","timestamp":"2024-01-01T00:00:00Z"}
"#).unwrap();
        }
        let db = analytics_path(&paths.state);
        let mut old = AnalyticsWriter::open(&db).unwrap();
        for path in [temp.path().join("old-active.jsonl"), transcript.clone()] {
            let mut stale = record(1, "user", "Previous request");
            stale.source = SourceKind::Claude;
            stale.session_id = "session".into();
            stale.source_path = path.to_string_lossy().into_owned();
            old.record(&stale).unwrap();
        }
        old.flush().unwrap();
        AnalyticsStore::open(&db).unwrap().mark_complete().unwrap();
        // The old catalog remains even if ingest state was lost as well.
        let index = open_search_index(&paths);
        let mut options = ingest_options(false, ModelChoice::default());
        options.claude_sources = vec![source_dir];
        ingest_all(&paths, &index, &options, &ingest_lease(&paths)).unwrap();
        let store = AnalyticsStore::open_read_only(&db).unwrap();
        let rows = store
            .query_sessions_detailed(None, None, None, None, None)
            .unwrap();
        assert_eq!(rows.len(), usize::from(has_transcript));
        if has_transcript {
            assert_eq!(rows[0].source_path, transcript.to_string_lossy());
            assert_eq!(rows[0].message_count, 1);
            assert_eq!(rows[0].label.as_deref(), Some("Actual request"));
        }
        assert!(store.complete().unwrap());
    }
}

#[test]
fn reader_identity_counter_survives_ingest_state_and_missing_counter_reparses() {
    use crate::retrieval::canonical_record_id;
    use serde_json::json;
    use std::io::Write;
    for source in [SourceKind::Codex, SourceKind::Claude] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("session.jsonl");
        let (added, question, answer) = if source == SourceKind::Codex {
            (
                json!({"type":"event_msg", "payload":{"type":"task_started", "turn_id":"turn"}}),
                json!({"type":"response_item", "payload":{"type":"message", "role":"user", "content":"Question"}}),
                json!({"type":"response_item", "payload":{"type":"message", "role":"assistant", "content":"Answer"}}),
            )
        } else {
            (
                json!({"type":"user", "message":{"content":[{"type":"image", "source":{"type":"url", "url":"https://example.com/image.png"}}]}}),
                json!({"type":"user", "message":{"content":"Question"}}),
                json!({"type":"assistant", "message":{"content":"Answer"}}),
            )
        };
        fs::write(&path, format!("{added}\n{question}\n")).unwrap();
        let progress = Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], false));
        let next_doc_id = AtomicU64::new(1);
        let (tx_record, rx_record, tx_update, rx_update) = parser_channels();
        let parse = |task: &FileTask| match source {
            SourceKind::Codex => {
                parse_codex_session(task, false, &tx_record, &tx_update, &next_doc_id, &progress)
            }
            SourceKind::Claude => {
                parse_claude_file(task, false, &tx_record, &tx_update, &next_doc_id, &progress)
            }
            _ => unreachable!(),
        };
        let metadata = path.metadata().unwrap();
        let (first, _) = discovery::prepare_file_task(path.clone(), source, false, &metadata, None);
        parse(&first).unwrap();
        let mut incremental = rx_record.try_iter().collect::<Vec<_>>();
        let state = rx_update.try_recv().unwrap().state;
        assert_eq!(state.turn_id, 2);
        assert_eq!(state.legacy_turn_id, Some(1));
        let serialized = serde_json::to_value(state).unwrap();
        let persisted: FileState = serde_json::from_value(serialized.clone()).unwrap();
        let mut missing_counter = serialized;
        missing_counter
            .as_object_mut()
            .unwrap()
            .remove("legacy_turn_id");
        let missing_counter: FileState = serde_json::from_value(missing_counter).unwrap();
        let (rebuild, skip) = discovery::prepare_file_task(
            path.clone(),
            source,
            false,
            &metadata,
            Some(&missing_counter),
        );
        assert!(!skip);
        assert!(rebuild.delete_first() && rebuild.parser_version_invalidated());
        assert_eq!(rebuild.offset, 0);
        assert_eq!(rebuild.legacy_turn_id, Some(0));

        writeln!(
            fs::OpenOptions::new().append(true).open(&path).unwrap(),
            "{answer}"
        )
        .unwrap();
        let (resumed, _) = discovery::prepare_file_task(
            path.clone(),
            source,
            false,
            &path.metadata().unwrap(),
            Some(&persisted),
        );
        assert!(!resumed.delete_first());
        assert_eq!(resumed.legacy_turn_id, Some(1));
        parse(&resumed).unwrap();
        incremental.extend(rx_record.try_iter());
        let state = rx_update.try_recv().unwrap().state;
        assert_eq!(state.legacy_turn_id, Some(2));
        assert_eq!(incremental.last().unwrap().links.legacy_turn_id, Some(1));
        let (full, _) = discovery::prepare_file_task(
            path.clone(),
            source,
            false,
            &path.metadata().unwrap(),
            None,
        );
        parse(&full).unwrap();
        let full = rx_record.try_iter().collect::<Vec<_>>();
        assert_eq!(
            incremental
                .iter()
                .map(canonical_record_id)
                .collect::<Vec<_>>(),
            full.iter().map(canonical_record_id).collect::<Vec<_>>()
        );
    }
}

#[test]
fn checkpoint_session_keeps_unloaded_absent_and_deleted_paths_distinct() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let state_path = paths.state.join("ingest.json");
    let file: FileState = serde_json::from_value(serde_json::json!({
        "size": 12, "mtime": -1, "offset": 12, "turn_id": 2
    }))
    .unwrap();
    let initial = IngestState {
        next_doc_id: 20,
        files: HashMap::from([
            ("known".to_string(), file.clone()),
            ("unloaded".to_string(), file.clone()),
        ]),
        ..IngestState::default()
    };
    initial.save_with_lease(&state_path, &lease).unwrap();
    let mut state = CheckpointSession::open(&state_path, &lease, false, None).unwrap();
    state
        .preload(
            &["known".to_string(), "absent".to_string()],
            FileLoadScope::Targeted,
        )
        .unwrap();
    assert_eq!(state.loaded.len(), 2);
    assert!(state.file("known").is_some());
    assert!(state.file("absent").is_none());
    assert!(!state.loaded.contains_key("unloaded"));
    assert!(state.contains_file("unloaded").unwrap());
    assert!(!state.loaded.contains_key("unloaded"));
    state.upsert_file("known".to_string(), file);
    assert!(!state.commit_final(None, PendingChange::Keep).unwrap());
    state.delete_file("unloaded");
    state
        .preload(&["unloaded".to_string()], FileLoadScope::Targeted)
        .unwrap();
    assert!(state.file("unloaded").is_none());
    let pending = PendingIngest {
        next_doc_id: 99,
        source_paths: vec!["known".to_string()],
        session_scopes: Vec::new(),
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    };
    state.next_doc_id = 99;
    state.commit_intent(&pending).unwrap();
    assert_eq!(
        PendingIngest::load(&pending_ingest_path(&paths)).unwrap(),
        Some(pending)
    );
    assert_eq!(IngestState::load(&state_path).unwrap().next_doc_id, 20);
    assert!(
        IngestState::load(&state_path)
            .unwrap()
            .files
            .contains_key("unloaded")
    );
    assert!(state.commit_final(None, PendingChange::Keep).unwrap());
    assert!(!state.commit_final(None, PendingChange::Keep).unwrap());
    let saved = IngestState::load(&state_path).unwrap();
    assert_eq!(saved.files.len(), 1);
    assert_eq!(saved.files["known"], initial.files["known"]);
}

#[test]
fn full_single_source_reads_and_writes_only_discovered_checkpoint() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "original");
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let state_path = paths.state.join("ingest.json");
    let mut original = IngestState::load(&state_path).unwrap();
    let key = transcript.to_string_lossy().into_owned();
    let file = original.files[&key].clone();
    for number in 0..2000 {
        original
            .files
            .insert(format!("/unrelated/{number}"), file.clone());
    }
    original.save_with_lease(&state_path, &lease).unwrap();
    let database = rusqlite::Connection::open(paths.state.join("checkpoints.sqlite")).unwrap();
    database.execute_batch("CREATE TABLE changed_paths (path TEXT);
        CREATE TRIGGER audit_file_update AFTER UPDATE ON files BEGIN INSERT INTO changed_paths VALUES (NEW.path); END;").unwrap();
    append_claude_message(&transcript, "appended");
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let recovered = recover_checkpoint(&paths, &index, &lease, None).unwrap();
    assert!(recovered.state.loaded.is_empty());
    let pool = parser_thread_pool().unwrap();
    let prepared = prepare_refresh(
        &paths,
        &index,
        &options,
        &pool,
        recovered,
        Narrowing::None,
        None,
    )
    .unwrap();
    assert_eq!(prepared.state.loaded.len(), 1);
    assert!(prepared.state.loaded.contains_key(&key));
    let report = execute_refresh(
        prepared,
        &paths,
        &index,
        &options,
        Arc::new(crate::repository::RepositoryResolver::default()),
        &pool,
    )
    .unwrap();
    assert_eq!(report.records_added, 1);
    let changed: Vec<String> = database
        .prepare("SELECT path FROM changed_paths")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(changed, vec![key.clone()]);
    let saved = IngestState::load(&state_path).unwrap();
    assert_eq!(saved.files.len(), 2001);
    for (path, file) in original.files.iter().filter(|(path, _)| *path != &key) {
        assert_eq!(&saved.files[path], file);
    }
    let cache_path = paths.state.join("scan_cache.json");
    let mut expired_cache = ScanCache::load(&cache_path).unwrap();
    expired_cache.last_scan_ts = 1;
    expired_cache.save_with_lease(&cache_path, &lease).unwrap();
    let version: i64 = database
        .query_row("PRAGMA data_version", [], |row| row.get(0))
        .unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .unwrap()
            .records_added,
        0
    );
    let after: i64 = database
        .query_row("PRAGMA data_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(after, version + 1, "full no-op commits only the scan cache");
    let refreshed_cache = ScanCache::load(&cache_path).unwrap();
    assert!(refreshed_cache.is_fresh(3600));
    refreshed_cache
        .save_with_lease(&cache_path, &lease)
        .unwrap();
    assert_eq!(
        database
            .query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        after,
        "saving the same cache must not change checkpoint rows"
    );
    let changed_rows: usize = database
        .query_row("SELECT count(*) FROM changed_paths", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        changed_rows, 1,
        "full no-op must not rewrite file checkpoints"
    );
}

#[test]
fn checkpoint_failure_after_publication_keeps_pending_recoverable() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "original");
    let other = source.join("other.jsonl");
    append_claude_message(&other, "unrelated");
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let state_path = paths.state.join("ingest.json");
    let before = IngestState::load(&state_path).unwrap();
    // A lexical-only append leaves the original record (and its vector) in place.
    // Replaying the pending path, however, assigns fresh IDs to the entire file.
    let mut vectors = VectorIndex::open_or_create(&paths.vectors, 3, Some("fixture")).unwrap();
    let original_id = index
        .doc_ids_by_source_path(transcript.to_str().unwrap())
        .unwrap()[0];
    let other_id = index
        .doc_ids_by_source_path(other.to_str().unwrap())
        .unwrap()[0];
    vectors.add(original_id, &[0.25, 0.5, 0.75]).unwrap();
    vectors.add(other_id, &[0.75, 0.5, 0.25]).unwrap();
    vectors.save().unwrap();
    drop(vectors);
    let cache_path = paths.state.join("scan_cache.json");
    ScanCache {
        last_scan_ts: 1,
        file_count: 7,
        total_bytes: 42,
    }
    .save_with_lease(&cache_path, &lease)
    .unwrap();
    let cache_before = serde_json::to_value(ScanCache::load(&cache_path).unwrap()).unwrap();
    let database = rusqlite::Connection::open(paths.state.join("checkpoints.sqlite")).unwrap();
    database.execute_batch("CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF scancache_json ON metadata BEGIN SELECT RAISE(FAIL, 'checkpoint failure'); END;").unwrap();
    append_claude_message(&transcript, "appended");
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let error = ingest_all(&paths, &index, &options, &lease).unwrap_err();
    assert!(format!("{error:#}").contains("checkpoint failure"));
    assert!(
        PendingIngest::load(&pending_ingest_path(&paths))
            .unwrap()
            .is_some()
    );
    let saved = IngestState::load(&state_path).unwrap();
    assert_eq!(saved.files, before.files);
    assert_eq!(saved.next_doc_id, before.next_doc_id);
    assert_eq!(saved.opencode_databases, before.opencode_databases);
    assert_eq!(
        serde_json::to_value(ScanCache::load(&cache_path).unwrap()).unwrap(),
        cache_before
    );
    assert!(
        !pending_ingest_path(&paths).exists(),
        "intent must be durable in SQLite"
    );
    assert_eq!(indexed_texts(&paths), ["appended", "original", "unrelated"]);
    assert_eq!(
        VectorIndex::inventory(&paths.vectors)
            .unwrap()
            .unwrap()
            .doc_ids,
        HashSet::from([original_id, other_id])
    );
    database
        .execute_batch("DROP TRIGGER fail_checkpoint;")
        .unwrap();
    let offline = temp.path().join("offline");
    fs::rename(&options.claude_sources[0], &offline).unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let error = ingest_all(&paths, &index, &options, &lease).unwrap_err();
    assert!(error.to_string().contains("interrupted replay"));
    assert_eq!(indexed_texts(&paths), ["appended", "original", "unrelated"]);
    assert!(
        PendingIngest::load(&pending_ingest_path(&paths))
            .unwrap()
            .is_some()
    );
    assert!(
        VectorIndex::open(&paths.vectors)
            .unwrap()
            .contains(original_id)
    );
    fs::rename(&offline, &options.claude_sources[0]).unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(indexed_texts(&paths), ["appended", "original", "unrelated"]);
    assert_eq!(
        VectorIndex::inventory(&paths.vectors)
            .unwrap()
            .unwrap()
            .doc_ids,
        HashSet::from([other_id])
    );
    assert!(
        PendingIngest::load(&pending_ingest_path(&paths))
            .unwrap()
            .is_none()
    );
}

#[test]
fn early_intent_failure_cancels_publication_without_flushing_recovery_changes() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "original");
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    let state_path = paths.state.join("ingest.json");
    let before = IngestState::load(&state_path).unwrap();
    let key = transcript.to_string_lossy().into_owned();
    let pending = PendingIngest {
        next_doc_id: 100,
        source_paths: vec![key.clone()],
        session_scopes: Vec::new(),
        vector_delete_paths: Vec::new(),
        vector_publication: false,
        embedding_publication: Some(false),
    };
    pending
        .save_with_lease(&pending_ingest_path(&paths), &lease)
        .unwrap();
    let cache_before =
        serde_json::to_value(ScanCache::load(&paths.state.join("scan_cache.json")).unwrap())
            .unwrap();
    append_claude_message(&transcript, "appended");
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let recovered = recover_checkpoint(&paths, &index, &lease, None).unwrap();
    assert_eq!(recovered.state.next_doc_id, 100);
    assert!(!recovered.state.contains_file(&key).unwrap());
    let pool = parser_thread_pool().unwrap();
    let mut prepared = prepare_refresh(
        &paths,
        &index,
        &options,
        &pool,
        recovered,
        Narrowing::None,
        None,
    )
    .unwrap();
    prepared
        .state
        .upsert_file("unpublished".to_string(), before.files[&key].clone());
    prepared
        .state
        .opencode_databases
        .insert("unpublished.db".to_string(), Default::default());
    let database = rusqlite::Connection::open(paths.state.join("checkpoints.sqlite")).unwrap();
    database.execute_batch("CREATE TRIGGER fail_intent BEFORE UPDATE OF pending_json ON metadata BEGIN SELECT RAISE(FAIL, 'intent failure'); END;").unwrap();
    let error = execute_refresh(
        prepared,
        &paths,
        &index,
        &options,
        Arc::new(crate::repository::RepositoryResolver::default()),
        &pool,
    )
    .unwrap_err();
    assert!(format!("{error:#}").contains("intent failure"));
    let saved = IngestState::load(&state_path).unwrap();
    assert_eq!(saved.files, before.files);
    assert_eq!(saved.next_doc_id, before.next_doc_id);
    assert_eq!(saved.opencode_databases, before.opencode_databases);
    assert_eq!(
        PendingIngest::load(&pending_ingest_path(&paths)).unwrap(),
        Some(pending)
    );
    assert_eq!(
        serde_json::to_value(ScanCache::load(&paths.state.join("scan_cache.json")).unwrap())
            .unwrap(),
        cache_before
    );
    assert_eq!(indexed_texts(&paths), ["original"]);
    let analytics = AnalyticsStore::open(analytics_path(&paths.state)).unwrap();
    let sessions = analytics
        .query_sessions_detailed(None, None, None, None, None)
        .unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].message_count, 1);
    drop(
        index
            .writer()
            .expect("cancelled writer must be joined and released"),
    );
    database.execute_batch("DROP TRIGGER fail_intent").unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    ingest_all(&paths, &index, &options, &lease).unwrap();
    assert_eq!(indexed_texts(&paths), ["appended", "original"]);
}

#[test]
fn missing_checkpoint_requires_complete_pending_record_coverage() {
    for (targets, next_doc_id, succeeds) in [
        (vec!["source-1.jsonl".to_string()], 2, true),
        (vec!["source-1.jsonl".to_string()], 1, false),
        (vec!["unrelated.jsonl".to_string()], 2, false),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let index = save_search_records(&paths, &[record(1, "user", "interrupted")]);
        PendingIngest {
            next_doc_id,
            source_paths: targets,
            vector_delete_paths: Vec::new(),
            session_scopes: Vec::new(),
            vector_publication: false,
            embedding_publication: Some(false),
        }
        .save(&pending_ingest_path(&paths))
        .unwrap();
        let lease = ingest_lease(&paths);
        let recovered = recover_checkpoint(&paths, &index, &lease, None);
        assert_eq!(recovered.is_ok(), succeeds);
        assert!(
            PendingIngest::load(&pending_ingest_path(&paths))
                .unwrap()
                .is_some()
        );
        if let Ok(recovered) = recovered {
            assert_eq!(recovered.state.next_doc_id, 2);
            assert_eq!(
                IngestState::load(&paths.state.join("ingest.json"))
                    .unwrap()
                    .next_doc_id,
                1
            );
        } else {
            assert!(!paths.state.join("ingest.json").exists());
        }
    }
}

fn can_skip_fresh_scan(
    paths: &Paths,
    index: &SearchIndex,
    options: &IngestOptions,
    ttl_seconds: u64,
) -> Result<bool> {
    let header = CheckpointReader::open(&paths.state.join("ingest.json"))?.header()?;
    super::can_skip_fresh_scan(&header, paths, index, options, ttl_seconds)
}

#[cfg(unix)]
#[test]
fn journal_cursor_expires_when_a_configured_archive_symlink_moves() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    let link = temp.path().join("current");
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.include_pi = true;
    options.extra_paths.pi_paths = vec![link.to_string_lossy().into_owned()];
    let fingerprint = || {
        discovery::start_journal_replay(&paths, &options)
            .wait(journal::REPLAY_TIMEOUT)
            .0
    };
    let first = temp.path().join("first");
    let second = temp.path().join("second");
    fs::create_dir(&first).unwrap();
    fs::create_dir(&second).unwrap();
    std::os::unix::fs::symlink(first, &link).unwrap();
    let initial = fingerprint();
    assert_eq!(fingerprint(), initial);
    fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(second, &link).unwrap();
    assert_ne!(fingerprint(), initial);
}

#[cfg(target_os = "macos")]
#[test]
fn journal_refreshes_narrow_to_changed_paths_and_walk_after_a_directory_rename() {
    use std::io::Write;

    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap().join("claude-projects");
    let project = root.join("project");
    fs::create_dir_all(&project).unwrap();
    let line =
        |text: &str| format!("{{\"type\":\"user\",\"message\":{{\"content\":\"{text}\"}}}}\n");
    fs::write(project.join("first.jsonl"), line("alpha")).unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![root.clone()];
    let settle = || std::thread::sleep(Duration::from_millis(150));
    let refresh = || {
        // Test actual FSEvents selection independently of the 50 ms read
        // budget. Concurrent writes elsewhere on the volume can delay
        // every replay beyond that budget, legitimately forcing a walk.
        let journal = discovery::start_journal_replay(&paths, &options);
        let (fingerprint, replay) = journal.wait(journal::REPLAY_TIMEOUT);
        let index = open_search_index(&paths);
        ingest_selected(
            &paths,
            &index,
            &options,
            &lease,
            Narrowing::Journal {
                replay: journal::ReplayHandle::ready(fingerprint, replay),
                walk: true,
            },
            None,
        )
        .unwrap()
    };
    let indexed = || {
        let index = open_search_index(&paths);
        let mut texts = Vec::new();
        index
            .for_each_record(|record| {
                texts.push(record.text.clone());
                Ok(())
            })
            .unwrap();
        texts.sort();
        texts
    };

    let first = refresh();
    assert!(first.full_scan, "the first refresh has no cursor and walks");
    assert_eq!(first.report.records_added, 1);
    settle();

    let mut appended = fs::OpenOptions::new()
        .append(true)
        .open(project.join("first.jsonl"))
        .unwrap();
    appended.write_all(line("beta").as_bytes()).unwrap();
    drop(appended);
    fs::write(project.join("second.jsonl"), line("gamma")).unwrap();
    settle();
    let refreshed = refresh();
    assert!(
        !refreshed.full_scan,
        "a journaled interval narrows the refresh"
    );
    assert_eq!(refreshed.report.records_added, 2);
    assert_eq!(indexed(), vec!["alpha", "beta", "gamma"]);

    fs::rename(&project, root.join("renamed")).unwrap();
    settle();
    let fourth = refresh();
    assert!(fourth.full_scan, "a renamed directory forces a walk");
    assert_eq!(fourth.report.files_scanned, 2);
    assert_eq!(fourth.report.records_added, 3);
}

#[test]
fn full_scan_preserves_the_cursor_captured_before_fallback() {
    let temp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = open_search_index(&paths);
    let options = ingest_options(false, ModelChoice::gemma());
    let mut recovered = recover_checkpoint(&paths, &index, &lease, None).unwrap();
    let cursor = journal::JournalCursorUpdate {
        fingerprint: "captured-before-fallback".into(),
        cursor: journal::JournalCursor {
            device_uuid: "test-volume".into(),
            event_id: 42,
        },
    };
    recovered.state.journal_cursor = Some(cursor.clone());
    let prepared = prepare_refresh(
        &paths,
        &index,
        &options,
        &parser_thread_pool().unwrap(),
        recovered,
        Narrowing::None,
        None,
    )
    .unwrap();
    assert_eq!(prepared.state.journal_cursor, Some(cursor));
}

#[test]
fn bob_database_and_task_exclusions_apply_on_fresh_index_and_refresh() {
    use crate::sources::bob::{fixtures, virtual_path};
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("bob.db");
    let _env = EnvVarGuard::set_os(&[("MEMEX_BOB_DB", Some(database.as_os_str()))]);
    let writer = fixtures::create(&database);
    for task in ["a", "b"] {
        fixtures::insert_task(&writer, task, None, "normal", "file:/work/a", task, 1_000);
        fixtures::insert_message(
            &writer,
            task,
            task,
            "user",
            &format!(r#"{{"role":"user","content":"{task}","_meta":{{"timestamp":1}}}}"#),
            1,
        );
    }
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_bob = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let run = |options: &IngestOptions| {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, options, &lease).unwrap()
    };
    for pattern in [database.to_string_lossy().into_owned(), "**/bob.db".into()] {
        options.exclude_patterns = vec![pattern.clone()];
        assert_eq!(run(&options).records_added, 0);
        assert!(indexed_texts(&paths).is_empty());
        options.exclude_patterns.clear();
        assert_eq!(run(&options).records_added, 2);
        options.exclude_patterns =
            vec![virtual_path(&database, "a").to_string_lossy().into_owned()];
        run(&options);
        assert_eq!(indexed_texts(&paths), ["b"]);
        options.exclude_patterns = vec![pattern];
        run(&options);
        assert!(indexed_texts(&paths).is_empty());
        assert!(
            IngestState::load(&paths.state.join("ingest.json"))
                .unwrap()
                .files
                .is_empty()
        );
    }
}

#[test]
fn zcode_refresh_preserves_other_session_ids_and_embeddings() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("zcode");
    let database = root.join("cli/db/db.sqlite");
    fs::create_dir_all(database.parent().unwrap()).unwrap();
    let _env = EnvVarGuard::set_os(&[("ZCODE_HOME", Some(root.as_os_str()))]);
    crate::sources::zcode::tests::fixture_db(&database);
    let writer = rusqlite::Connection::open(&database).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    let mut options = ingest_options(true, ModelChoice::potion());
    options.include_zcode = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let full = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };
    let first = full();
    assert_eq!(first.records_embedded, 3);
    let child_records = || {
        SearchIndex::open_or_create(&paths.index)
            .unwrap()
            .records_by_session_id("sess_subagent_child")
            .unwrap()
    };
    let child_id = child_records()[0].doc_id;
    let mut embedder = crate::embed::EmbedderHandle::with_model_and_runtime(
        &ModelChoice::potion(),
        &options.embed_runtime,
    )
    .unwrap();
    let query = embedder
        .embed_texts(&["subagent prompt"])
        .unwrap()
        .remove(0);
    let child_distance = || {
        VectorIndex::open(&paths.vectors)
            .unwrap()
            .search(&query, 20)
            .unwrap()
            .into_iter()
            .find(|(id, _)| *id == child_id)
            .unwrap()
            .1
    };
    let original_distance = child_distance();
    assert_eq!(full().records_added, 0);

    let before = database.metadata().unwrap();
    writer
        .execute(
            "UPDATE part SET data = ?1 WHERE id = 'p_a'",
            [r#"{"type":"text","text":"changed main response"}"#],
        )
        .unwrap();
    assert_eq!(before.len(), database.metadata().unwrap().len());
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let dirty = ingest_dirty(
        &paths,
        &index,
        &options,
        &lease,
        &HashSet::from([database.with_file_name("db.sqlite-wal")]),
    )
    .unwrap();
    assert!(!dirty.full_scan);
    assert_eq!(dirty.report.records_embedded, 2);
    assert_eq!(child_records()[0].doc_id, child_id);
    assert_eq!(child_distance(), original_distance);
    drop(index);

    writer
        .execute("UPDATE model_usage SET input_tokens = input_tokens + 1", [])
        .unwrap();
    let usage_only = full();
    assert_eq!(usage_only.records_added, 0);
    assert_eq!(usage_only.records_embedded, 0);
    assert_eq!(child_records()[0].doc_id, child_id);
    assert_eq!(child_distance(), original_distance);

    // Deleted rows and sessions are reconciled without relying on timestamps.
    writer
        .execute("DELETE FROM part WHERE id = 'p_a'", [])
        .unwrap();
    full();
    assert!(!indexed_texts(&paths).contains(&"changed main response".to_string()));
    writer
        .execute("DELETE FROM session WHERE id = 'sess_subagent_child'", [])
        .unwrap();
    full();
    assert!(child_records().is_empty());
    assert!(
        !VectorIndex::open(&paths.vectors)
            .unwrap()
            .contains(child_id)
    );

    // An unreadable database must not purge its existing sessions.
    let before = indexed_texts(&paths);
    writer
        .execute_batch("ALTER TABLE session RENAME TO unavailable_session")
        .unwrap();
    full();
    assert_eq!(indexed_texts(&paths), before);
    writer
        .execute_batch("ALTER TABLE unavailable_session RENAME TO session")
        .unwrap();
    drop(writer);
    fs::remove_file(&database).unwrap();
    full();
    assert!(indexed_texts(&paths).is_empty());
}

#[test]
fn zcode_store_that_never_existed_is_not_reported_unreadable() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("zcode");
    let _env = EnvVarGuard::set_os(&[("ZCODE_HOME", Some(root.as_os_str()))]);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_zcode = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert!(report.diagnostics.unreadable_sources.is_empty());
}

#[test]
fn zcode_store_removed_with_its_directory_keeps_indexed_sessions() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("zcode");
    let database = root.join("cli/db/db.sqlite");
    fs::create_dir_all(database.parent().unwrap()).unwrap();
    let _env = EnvVarGuard::set_os(&[("ZCODE_HOME", Some(root.as_os_str()))]);
    crate::sources::zcode::tests::fixture_db(&database);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_zcode = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let full = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };
    full();
    let indexed = indexed_texts(&paths);
    assert!(!indexed.is_empty());

    fs::remove_dir_all(&root).unwrap();
    let report = full();
    assert_eq!(indexed_texts(&paths), indexed);
    assert_eq!(
        report.diagnostics.unreadable_sources,
        vec![database.to_string_lossy().into_owned()]
    );
}

#[test]
fn zcode_pending_recovery_preserves_sessions_when_store_directory_is_missing() {
    let _guard = env_lock();
    for has_previous_checkpoint in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("zcode");
        let database = root.join("cli/db/db.sqlite");
        fs::create_dir_all(database.parent().unwrap()).unwrap();
        let _env = EnvVarGuard::set_os(&[("ZCODE_HOME", Some(root.as_os_str()))]);
        crate::sources::zcode::tests::fixture_db(&database);
        let mut options = ingest_options(false, ModelChoice::default());
        options.include_zcode = true;
        let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let lease = ingest_lease(&paths);
        let state_path = paths.state.join("ingest.json");
        IngestState::default()
            .save_with_lease(&state_path, &lease)
            .unwrap();
        let refresh = || {
            let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
            ingest_all(&paths, &index, &options, &lease)
        };
        if has_previous_checkpoint {
            refresh().unwrap();
            // Change every session so recovery hides all of the store's checkpoints.
            rusqlite::Connection::open(&database)
                .unwrap()
                .execute("UPDATE session SET directory = '/work/replay'", [])
                .unwrap();
        }
        let checkpoint =
            rusqlite::Connection::open(paths.state.join("checkpoints.sqlite")).unwrap();
        checkpoint
            .execute_batch("CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF scancache_json ON metadata BEGIN SELECT RAISE(FAIL, 'checkpoint failure'); END;")
            .unwrap();
        let error = refresh().unwrap_err();
        assert!(format!("{error:#}").contains("checkpoint failure"));
        checkpoint
            .execute_batch("DROP TRIGGER fail_checkpoint")
            .unwrap();
        let saved = IngestState::load(&state_path).unwrap();
        assert_eq!(
            saved.files.len(),
            if has_previous_checkpoint { 2 } else { 0 }
        );
        let indexed = indexed_texts(&paths);
        assert_eq!(indexed.len(), 5);
        let pending = PendingIngest::load(&pending_ingest_path(&paths))
            .unwrap()
            .unwrap();
        assert_eq!(pending.source_paths.len(), 2);

        let unavailable = temp.path().join("unavailable");
        fs::rename(&root, &unavailable).unwrap();
        let error = refresh().unwrap_err();
        assert!(
            error.to_string().contains("interrupted replay"),
            "{error:#}"
        );
        assert_eq!(indexed_texts(&paths), indexed);
        assert_eq!(IngestState::load(&state_path).unwrap().files, saved.files);
        assert_eq!(
            PendingIngest::load(&pending_ingest_path(&paths)).unwrap(),
            Some(pending)
        );

        fs::rename(&unavailable, &root).unwrap();
        assert_eq!(refresh().unwrap().records_added, 5);
        assert_eq!(indexed_texts(&paths), indexed);
        assert_eq!(IngestState::load(&state_path).unwrap().files.len(), 2);
        assert!(
            PendingIngest::load(&pending_ingest_path(&paths))
                .unwrap()
                .is_none()
        );
        assert_eq!(refresh().unwrap().records_added, 0);
    }
}

#[test]
fn zcode_migrates_database_checkpoint_and_honors_session_exclusions() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("zcode");
    let database = root.join("cli/db/db.sqlite");
    fs::create_dir_all(database.parent().unwrap()).unwrap();
    let _env = EnvVarGuard::set_os(&[("ZCODE_HOME", Some(root.as_os_str()))]);
    crate::sources::zcode::tests::fixture_db(&database);
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut legacy = record(900, "user", "legacy database-wide copy");
    legacy.source = SourceKind::Zcode;
    legacy.source_path = database.to_string_lossy().into_owned();
    legacy.session_id = "sess_main".into();
    drop(save_search_records(&paths, &[legacy]));
    IngestState {
        next_doc_id: 901,
        files: HashMap::from([(
            database.to_string_lossy().into_owned(),
            FileState {
                size: 0,
                mtime: 0,
                offset: 0,
                turn_id: 0,
                legacy_turn_id: None,
                parser_version: 1,
                pending_tool_calls: HashMap::new(),
                identity: FileIdentity::default(),
                claude_background: None,
                codex_metadata_offsets: None,
            },
        )]),
        ..IngestState::default()
    }
    .save_with_lease(&paths.state.join("ingest.json"), &lease)
    .unwrap();
    let mut options = ingest_options(false, ModelChoice::potion());
    options.include_zcode = true;
    let run = |options: &IngestOptions| {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, options, &lease).unwrap()
    };
    run(&options);
    assert!(!indexed_texts(&paths).contains(&"legacy database-wide copy".to_string()));
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(state.files.len(), 2);
    assert!(!state.files.contains_key(database.to_str().unwrap()));
    let reader =
        crate::state::checkpoint::CheckpointReader::open(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(
        reader.zcode_database_paths().unwrap(),
        HashSet::from([database.to_string_lossy().into_owned()])
    );
    options.exclude_patterns = vec![
        crate::sources::zcode::virtual_path(&database, "sess_main")
            .to_string_lossy()
            .into_owned(),
    ];
    run(&options);
    assert_eq!(indexed_texts(&paths), ["subagent prompt"]);
    options.exclude_patterns = vec![database.to_string_lossy().into_owned()];
    run(&options);
    assert!(indexed_texts(&paths).is_empty());
}

#[test]
fn kilocode_refresh_preserves_other_session_ids_and_embeddings() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("kilo");
    let database = root.join("kilo.db");
    fs::create_dir_all(&root).unwrap();
    let _env = EnvVarGuard::set_os(&[("KILO_DATA_DIR", Some(root.as_os_str()))]);
    crate::sources::kilocode::tests::fixture_db(&database);
    let writer = rusqlite::Connection::open(&database).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    let mut options = ingest_options(true, ModelChoice::potion());
    options.include_kilocode = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let full = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };
    let first = full();
    assert!(first.records_embedded > 0);
    let child_records = || {
        SearchIndex::open_or_create(&paths.index)
            .unwrap()
            .records_by_session_id("ses_child")
            .unwrap()
    };
    let child_id = child_records()[0].doc_id;
    let mut embedder = crate::embed::EmbedderHandle::with_model_and_runtime(
        &ModelChoice::potion(),
        &options.embed_runtime,
    )
    .unwrap();
    let query = embedder.embed_texts(&["child answer"]).unwrap().remove(0);
    let child_distance = || {
        VectorIndex::open(&paths.vectors)
            .unwrap()
            .search(&query, 20)
            .unwrap()
            .into_iter()
            .find(|(id, _)| *id == child_id)
            .unwrap()
            .1
    };
    let original_distance = child_distance();
    assert_eq!(full().records_added, 0);

    // Rewriting a part in place leaves the database size untouched; the
    // per-session content hash still schedules exactly that session.
    let before = database.metadata().unwrap();
    writer
        .execute(
            "UPDATE part SET data = ?1 WHERE id = 'prt_t'",
            [r#"{"type":"text","text":"changed main prompt"}"#],
        )
        .unwrap();
    assert_eq!(before.len(), database.metadata().unwrap().len());
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let dirty = ingest_dirty(
        &paths,
        &index,
        &options,
        &lease,
        &HashSet::from([database.with_file_name("kilo.db-wal")]),
    )
    .unwrap();
    assert!(!dirty.full_scan);
    assert_eq!(child_records()[0].doc_id, child_id);
    assert_eq!(child_distance(), original_distance);
    drop(index);

    let main_ids = || {
        let mut ids = SearchIndex::open_or_create(&paths.index)
            .unwrap()
            .records_by_session_id("ses_main")
            .unwrap()
            .into_iter()
            .map(|record| record.doc_id)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    };
    let original_main_ids = main_ids();

    // A real usage-only commit must preserve the affected session too.
    writer
        .execute_batch(
            "UPDATE message SET data = json_set(data, '$.tokens.input', 999, '$.cost', 4.2),
                time_updated = 10000 WHERE id = 'msg_a';
             UPDATE session SET time_updated = 10000 WHERE id = 'ses_main';
             UPDATE part SET data = json_set(data, '$.tokens.input', 999),
                time_updated = 10000 WHERE id = 'prt_f';",
        )
        .unwrap();
    let usage_only = full();
    assert_eq!(usage_only.records_added, 0);
    assert_eq!(usage_only.records_embedded, 0);
    assert_eq!(main_ids(), original_main_ids);
    assert_eq!(child_records()[0].doc_id, child_id);
    assert_eq!(child_distance(), original_distance);

    // New skipped parts must not change the logical checkpoint size, either.
    writer
        .execute_batch(
            "INSERT INTO part VALUES ('prt_accounting', 'msg_a', 'ses_main', 10000, 10000,
                '{\"type\":\"step-finish\",\"tokens\":{\"input\":999}}');",
        )
        .unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let skipped_part = ingest_dirty(
        &paths,
        &index,
        &options,
        &lease,
        &HashSet::from([database.with_file_name("kilo.db-wal")]),
    )
    .unwrap();
    assert!(!skipped_part.full_scan);
    assert_eq!(skipped_part.report.records_added, 0);
    assert_eq!(skipped_part.report.records_embedded, 0);
    assert_eq!(main_ids(), original_main_ids);
    drop(index);

    writer
        .execute("DELETE FROM part WHERE id = 'prt_t'", [])
        .unwrap();
    full();
    assert!(!indexed_texts(&paths).contains(&"changed main prompt".to_string()));
    writer
        .execute("DELETE FROM session WHERE id = 'ses_child'", [])
        .unwrap();
    full();
    assert!(child_records().is_empty());

    // An unreadable store must not purge its existing sessions.
    let before = indexed_texts(&paths);
    writer
        .execute_batch("ALTER TABLE session RENAME TO unavailable_session")
        .unwrap();
    full();
    assert_eq!(indexed_texts(&paths), before);
    writer
        .execute_batch("ALTER TABLE unavailable_session RENAME TO session")
        .unwrap();
    drop(writer);
    fs::remove_file(&database).unwrap();
    full();
    assert!(indexed_texts(&paths).is_empty());
}

#[test]
fn kilocode_migrates_database_checkpoint_and_honors_session_exclusions() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("kilo");
    let database = root.join("kilo.db");
    fs::create_dir_all(&root).unwrap();
    let _env = EnvVarGuard::set_os(&[("KILO_DATA_DIR", Some(root.as_os_str()))]);
    crate::sources::kilocode::tests::fixture_db(&database);
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut legacy = record(900, "user", "legacy database-wide copy");
    legacy.source = SourceKind::Kilocode;
    legacy.source_path = database.to_string_lossy().into_owned();
    legacy.session_id = "ses_main".into();
    drop(save_search_records(&paths, &[legacy]));
    IngestState {
        next_doc_id: 901,
        files: HashMap::from([(
            database.to_string_lossy().into_owned(),
            FileState {
                size: 0,
                mtime: 0,
                offset: 0,
                turn_id: 0,
                legacy_turn_id: None,
                parser_version: 1,
                pending_tool_calls: HashMap::new(),
                identity: FileIdentity::default(),
                claude_background: None,
                codex_metadata_offsets: None,
            },
        )]),
        ..IngestState::default()
    }
    .save_with_lease(&paths.state.join("ingest.json"), &lease)
    .unwrap();
    let mut options = ingest_options(false, ModelChoice::potion());
    options.include_kilocode = true;
    let run = |options: &IngestOptions| {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, options, &lease).unwrap()
    };
    run(&options);
    assert!(!indexed_texts(&paths).contains(&"legacy database-wide copy".to_string()));
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(state.files.len(), 2);
    assert!(!state.files.contains_key(database.to_str().unwrap()));
    let reader =
        crate::state::checkpoint::CheckpointReader::open(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(
        reader.kilocode_database_paths().unwrap(),
        HashSet::from([database.to_string_lossy().into_owned()])
    );
    options.exclude_patterns = vec![
        crate::sources::kilocode::virtual_path(&database, "ses_main")
            .to_string_lossy()
            .into_owned(),
    ];
    run(&options);
    assert_eq!(indexed_texts(&paths), ["child answer"]);
    options.exclude_patterns = vec![database.to_string_lossy().into_owned()];
    run(&options);
    assert!(indexed_texts(&paths).is_empty());
}

fn write_claude_messages(path: &Path, texts: &[&str]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    for text in texts {
        append_claude_message(path, text);
    }
}

fn indexed_source_paths(paths: &Paths) -> Vec<PathBuf> {
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut source_paths = Vec::new();
    index
        .for_each_record(|record| {
            source_paths.push(PathBuf::from(record.source_path));
            Ok(())
        })
        .unwrap();
    source_paths.sort();
    source_paths.dedup();
    source_paths
}

#[test]
fn workflow_agent_copies_index_once_and_follow_the_more_complete_copy() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("claude-projects");
    let subagents = root.join("-tmp-project/session/subagents");
    let direct = subagents.join("agent-a1.jsonl");
    let workflow = subagents.join("workflows/wf_run/agent-a1.jsonl");
    write_claude_messages(&direct, &["first", "second"]);
    write_claude_messages(&workflow, &["first", "second", "third"]);
    let paths = Paths::new(Some(temporary.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::bge_small());
    options.claude_sources = vec![root];
    let lease = ingest_lease(&paths);
    let open = || SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();

    ingest_all(&paths, &open(), &options, &lease).unwrap();
    assert_eq!(indexed_texts(&paths), ["first", "second", "third"]);
    assert_eq!(
        indexed_source_paths(&paths),
        std::slice::from_ref(&workflow)
    );

    // The direct copy is rewritten as a tail and then resumed. A watcher hint for it alone
    // must preserve the workflow copy's earlier messages under the new projection owner.
    fs::write(&direct, "").unwrap();
    append_claude_message(&direct, "second");
    append_claude_message(&direct, "third");
    append_claude_message(&direct, "fourth");
    let dirty = HashSet::from([direct.clone()]);
    let result = ingest_dirty(&paths, &open(), &options, &lease, &dirty).unwrap();
    assert!(!result.full_scan);
    assert_eq!(
        indexed_texts(&paths),
        ["first", "fourth", "second", "third"]
    );
    assert_eq!(indexed_source_paths(&paths), std::slice::from_ref(&direct));

    // A full scan keeps the same choice.
    ingest_all(&paths, &open(), &options, &lease).unwrap();
    assert_eq!(indexed_source_paths(&paths), std::slice::from_ref(&direct));

    // Without a watcher hint, a full scan still notices that the retired copy grew: listings of
    // unchanged directories hold only indexed files, so the copies are looked up on disk.
    append_claude_message(&workflow, "fourth");
    append_claude_message(&workflow, "fifth");
    ingest_all(&paths, &open(), &options, &lease).unwrap();
    assert_eq!(indexed_source_paths(&paths), [workflow]);
    assert_eq!(
        indexed_texts(&paths),
        ["fifth", "first", "fourth", "second", "third"]
    );
    let analytics = AnalyticsStore::open(analytics_path(&paths.state)).unwrap();
    assert_eq!(analytics.session_count().unwrap(), 1);
}

#[test]
fn several_claude_roots_index_together() {
    let temporary = tempfile::tempdir().unwrap();
    let home = temporary.path();
    let legacy = home.join(".claude/projects");
    let work = home.join(".claude-profiles/work/projects");
    write_claude_messages(
        &legacy.join("-tmp-project/legacy.jsonl"),
        &["legacy question"],
    );
    write_claude_messages(&work.join("-tmp-project/work.jsonl"), &["work question"]);
    let paths = Paths::new(Some(home.join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut options = ingest_options(false, ModelChoice::bge_small());
    options.claude_sources = vec![
        legacy,
        work,
        home.join(".claude-profiles/not-yet-used/projects"),
    ];

    ingest_all(&paths, &index, &options, &ingest_lease(&paths)).unwrap();

    assert_eq!(indexed_texts(&paths), ["legacy question", "work question"]);
}

#[test]
fn moved_claude_config_directory_retires_old_rows_but_keeps_lost_ones() {
    let temporary = tempfile::tempdir().unwrap();
    let home = temporary.path();
    let legacy = home.join(".claude/projects");
    let profile = home.join(".claude-profiles/personal/projects");
    write_claude_messages(
        &legacy.join("-tmp-moved/session.jsonl"),
        &["moved conversation"],
    );
    write_claude_messages(
        &legacy.join("-tmp-lost/session.jsonl"),
        &["lost conversation"],
    );
    let paths = Paths::new(Some(home.join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let index = SearchIndex::open_or_create(&paths.index).unwrap();
    let mut options = ingest_options(false, ModelChoice::bge_small());
    options.claude_sources = vec![legacy.clone(), profile.clone()];
    ingest_all(&paths, &index, &options, &ingest_lease(&paths)).unwrap();

    // The whole config directory moves into a profile; one conversation does not survive.
    fs::create_dir_all(home.join(".claude-profiles")).unwrap();
    fs::rename(home.join(".claude"), home.join(".claude-profiles/personal")).unwrap();
    fs::remove_dir_all(profile.join("-tmp-lost")).unwrap();
    ingest_all(&paths, &index, &options, &ingest_lease(&paths)).unwrap();

    assert_eq!(
        indexed_source_paths(&paths),
        [
            legacy.join("-tmp-lost/session.jsonl"),
            profile.join("-tmp-moved/session.jsonl"),
        ]
    );
    assert_eq!(
        indexed_texts(&paths),
        ["lost conversation", "moved conversation"]
    );
}

#[test]
fn kilocode_store_that_never_existed_is_not_reported_unreadable() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("kilo");
    let _env = EnvVarGuard::set_os(&[("KILO_DATA_DIR", Some(root.as_os_str()))]);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_kilocode = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert!(report.diagnostics.unreadable_sources.is_empty());
    assert_eq!(report.files_skipped, 0);
}

#[test]
fn kilocode_store_removed_with_its_directory_keeps_indexed_sessions() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("kilo");
    let database = root.join("kilo.db");
    fs::create_dir_all(&root).unwrap();
    let _env = EnvVarGuard::set_os(&[("KILO_DATA_DIR", Some(root.as_os_str()))]);
    crate::sources::kilocode::tests::fixture_db(&database);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_kilocode = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let full = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };
    full();
    let indexed = indexed_texts(&paths);
    assert!(!indexed.is_empty());

    // The volume holding the store is gone: keep its sessions and say so.
    fs::remove_dir_all(&root).unwrap();
    let report = full();
    assert_eq!(indexed_texts(&paths), indexed);
    assert_eq!(
        report.diagnostics.unreadable_sources,
        vec![database.to_string_lossy().into_owned()]
    );

    // The store is deleted while its directory remains: the sessions go with it.
    fs::create_dir_all(&root).unwrap();
    let report = full();
    assert!(report.diagnostics.unreadable_sources.is_empty());
    assert!(indexed_texts(&paths).is_empty());
}

#[test]
fn goose_sessions_index_conversations_but_not_turn_context() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("goose");
    let database = root.join("data").join("sessions").join("sessions.db");
    fs::create_dir_all(database.parent().unwrap()).unwrap();
    let _env = EnvVarGuard::set_os(&[("GOOSE_PATH_ROOT", Some(root.as_os_str()))]);
    crate::sources::goose::tests::fixture_db(&database);
    let mut options = ingest_options(false, ModelChoice::potion());
    options.include_goose = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let run = |options: &IngestOptions| {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, options, &lease).unwrap()
    };
    run(&options);
    let indexed = indexed_texts(&paths);
    assert!(indexed.contains(&"List the files".to_string()));
    assert!(indexed.contains(&"One file".to_string()));
    assert!(indexed.contains(&"Count the entries".to_string()));
    // Turn scaffolding and internal CLI sessions never reach the index.
    assert!(!indexed.iter().any(|text| text.contains("<turn-context>")));
    assert!(
        !indexed
            .iter()
            .any(|text| text.contains("internal plumbing"))
    );
    // Reasoning blocks are opt-in, like every other source.
    assert!(!indexed.iter().any(|text| text == "thinking about it"));
    let reader =
        crate::state::checkpoint::CheckpointReader::open(&paths.state.join("ingest.json")).unwrap();
    assert_eq!(
        reader.goose_database_paths().unwrap(),
        HashSet::from([database.to_string_lossy().into_owned()])
    );

    // An excluded session keeps its records out of a fresh index while its
    // sibling still indexes.
    let fresh = Paths::new(Some(temp.path().join("memex-excluded"))).unwrap();
    fresh.ensure_dirs().unwrap();
    let fresh_lease = ingest_lease(&fresh);
    options.exclude_patterns = vec![
        crate::sources::goose::virtual_path(&database, "sess_main")
            .to_string_lossy()
            .into_owned(),
    ];
    let index = SearchIndex::open_or_create_for_continuous_ingest(&fresh.index).unwrap();
    ingest_all(&fresh, &index, &options, &fresh_lease).unwrap();
    assert_eq!(
        indexed_texts(&fresh),
        [
            "Count the entries",
            "[image: image/png]",
            "invalid arguments"
        ]
    );
}

#[test]
fn goose_refresh_preserves_unchanged_sessions_and_reconciles_deletions() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("goose");
    let database = root.join("data/sessions/sessions.db");
    fs::create_dir_all(database.parent().unwrap()).unwrap();
    let _env = EnvVarGuard::set_os(&[("GOOSE_PATH_ROOT", Some(root.as_os_str()))]);
    crate::sources::goose::tests::fixture_db(&database);
    let mut options = ingest_options(false, ModelChoice::potion());
    options.include_goose = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let full = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };
    let session_ids = |session| {
        let mut ids = SearchIndex::open_or_create(&paths.index)
            .unwrap()
            .records_by_session_id(session)
            .unwrap()
            .into_iter()
            .map(|record| record.doc_id)
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    };
    full();
    let original = indexed_texts(&paths);
    let main_ids = session_ids("sess_main");
    let child_ids = session_ids("sess_child");
    assert!(!main_ids.is_empty());
    assert!(!child_ids.is_empty());
    assert_eq!(full().records_added, 0);
    assert_eq!(indexed_texts(&paths), original);
    assert_eq!(session_ids("sess_main"), main_ids);
    assert_eq!(session_ids("sess_child"), child_ids);

    let writer = rusqlite::Connection::open(&database).unwrap();
    writer
        .execute_batch("ALTER TABLE sessions RENAME TO unavailable_sessions")
        .unwrap();
    let report = full();
    assert_eq!(indexed_texts(&paths), original);
    assert_eq!(
        report.diagnostics.unreadable_sources,
        vec![database.to_string_lossy().into_owned()]
    );
    writer
        .execute_batch("ALTER TABLE unavailable_sessions RENAME TO sessions")
        .unwrap();

    // A narrowed refresh must publish the session deletion, not just drop its checkpoint.
    writer
        .execute_batch(
            "DELETE FROM messages WHERE session_id = 'sess_child';
             DELETE FROM sessions WHERE id = 'sess_child';",
        )
        .unwrap();
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let dirty = ingest_dirty(
        &paths,
        &index,
        &options,
        &lease,
        &HashSet::from([database.clone()]),
    )
    .unwrap();
    assert!(!dirty.full_scan);
    drop(index);
    assert!(session_ids("sess_child").is_empty());
    assert_eq!(session_ids("sess_main"), main_ids);

    // Full discovery must publish deletions too, without resurrecting the child.
    writer
        .execute_batch(
            "DELETE FROM messages WHERE session_id = 'sess_main';
             DELETE FROM sessions WHERE id = 'sess_main';",
        )
        .unwrap();
    full();
    assert!(indexed_texts(&paths).is_empty());
}

#[test]
fn goose_store_that_never_existed_is_not_reported_unreadable() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("goose");
    let _env = EnvVarGuard::set_os(&[("GOOSE_PATH_ROOT", Some(root.as_os_str()))]);
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_goose = true;
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    let report = ingest_all(&paths, &index, &options, &lease).unwrap();
    assert!(report.diagnostics.unreadable_sources.is_empty());
    assert_eq!(report.files_skipped, 0);
}

#[test]
fn ingest_kimi_journals_from_kimi_code_home_override() {
    use std::io::Write;

    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let kimi_home = tmp.path().join("kimi-home");
    let session_dir = kimi_home
        .join("sessions")
        .join("wd_kimi-project_0123456789ab")
        .join("session_11111111-2222-3333-4444-555555555555");
    for agent in ["main", "agent-0"] {
        fs::create_dir_all(session_dir.join("agents").join(agent)).expect("create agent dir");
    }
    fs::write(
        session_dir.join("state.json"),
        r#"{"id":"session_11111111-2222-3333-4444-555555555555","version":2,"cwd":"/workspace/kimi-project","title":"Inspect the project","agents":{"main":{"type":"main"},"agent-0":{"type":"sub","parentAgentId":"main"}}}"#,
    )
    .expect("write state");
    let main_wire = session_dir.join("agents/main/wire.jsonl");
    fs::write(
        &main_wire,
        include_str!("../../fixtures/trajectory_parity/kimi.jsonl"),
    )
    .expect("write kimi fixture");
    let subagent_wire = session_dir.join("agents/agent-0/wire.jsonl");
    fs::write(
        &subagent_wire,
        concat!(
            r#"{"type":"metadata","protocol_version":"1.5","created_at":1782864000020}"#,
            "\n",
            r#"{"type":"context.append_message","agentId":"agent-0","message":{"role":"user","content":[{"type":"text","text":"Summarize the README"}],"toolCalls":[],"origin":{"kind":"system_trigger","name":"subagent"}},"time":1782864000021}"#,
            "\n",
            r#"{"type":"context.append_loop_event","agentId":"agent-0","event":{"type":"content.part","uuid":"sub-text-1","stepUuid":"sub-step-1","part":{"type":"text","text":"Summary: project contents"}},"time":1782864000022}"#,
            "\n",
        ),
    )
    .expect("write subagent wire");
    // The sessions tree also holds Kimi's own search cache, which is not a journal.
    fs::create_dir_all(kimi_home.join("sessions/.index-cache")).expect("create cache dir");
    fs::write(kimi_home.join("sessions/.index-cache/scan.json"), "{}").expect("write cache");
    let _env = EnvVarGuard::set_os(&[("KIMI_CODE_HOME", Some(kimi_home.as_os_str()))]);

    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = SearchIndex::open_or_create(&paths.index).expect("index");
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_kimi = true;
    let lease = ingest_lease(&paths);
    let report = ingest_all(&paths, &index, &options, &lease).expect("ingest");
    assert_eq!(report.files_scanned, 2);
    // Reasoning is off; the injected reminder, lifecycle records, the duplicate
    // message projection, and the malformed tail are skipped.
    assert_eq!(report.records_added, 7);
    assert_eq!(report.diagnostics.malformed_json_lines, 1);
    assert!(report.diagnostics.unknown_top_level_types.is_empty());

    let session_id = "session_11111111-2222-3333-4444-555555555555";
    let records = index
        .records_by_session_id(session_id)
        .expect("records by session");
    assert_eq!(records.len(), 5);
    assert!(
        records
            .iter()
            .all(|record| record.source == SourceKind::Kimi)
    );
    assert!(
        records
            .iter()
            .all(|record| record.project == "kimi-project")
    );
    assert!(
        records
            .iter()
            .all(|record| record.source_path == main_wire.to_string_lossy())
    );
    assert!(!records.iter().any(|record| record.role == "reasoning"));
    assert!(
        !records
            .iter()
            .any(|record| record.text.contains("todo list reminder"))
    );
    assert!(
        records
            .iter()
            .any(|record| record.role == "user" && record.text == "Inspect the project")
    );
    assert!(
        records
            .iter()
            .any(|record| record.role == "assistant" && record.text == "I will read the file.")
    );
    assert!(records.iter().any(|record| {
        record.role == "tool_use"
            && record.tool_name.as_deref() == Some("Read")
            && record.links.source_tool_use_id.as_deref() == Some("tool_1")
    }));
    assert!(records.iter().any(|record| {
        record.role == "tool_result"
            && record.text == "project contents"
            && record.tool_name.as_deref() == Some("Read")
            && record.links.parent_tool_use_id.as_deref() == Some("tool_1")
    }));
    assert!(records.iter().any(|record| {
        record.links.conversation_kind.as_deref() == Some("compaction")
            && record.text == "Read the README and reported the project contents."
    }));

    let subagent = index
        .records_by_session_id(&format!("{session_id}:agent-0"))
        .expect("subagent records");
    assert_eq!(subagent.len(), 2);
    assert_eq!(subagent[0].role, "user");
    assert_eq!(subagent[0].text, "Summarize the README");
    assert!(subagent.iter().all(|record| {
        record.links.parent_session_id.as_deref() == Some(session_id)
            && record.links.conversation_kind.as_deref() == Some("subagent")
            && record.source_path == subagent_wire.to_string_lossy()
    }));

    // Journals append in place; a refresh only parses the new lines.
    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .expect("noop ingest")
            .records_added,
        0
    );
    let mut writer = fs::OpenOptions::new()
        .append(true)
        .open(&main_wire)
        .expect("reopen main wire");
    writer
        .write_all(
            concat!(
                r#"{"type":"context.append_message","agentId":"main","message":{"role":"user","content":[{"type":"text","text":"Now run the tests"}],"toolCalls":[],"origin":{"kind":"user"}},"time":1782864000030}"#,
                "\n"
            )
            .as_bytes(),
        )
        .expect("append prompt");
    let appended = ingest_all(&paths, &index, &options, &lease).expect("append ingest");
    assert_eq!(appended.records_added, 1);
    let records = index
        .records_by_session_id(session_id)
        .expect("records after append");
    assert_eq!(records.len(), 6);
    assert!(
        records
            .iter()
            .any(|record| record.role == "user" && record.text == "Now run the tests")
    );
}

#[test]
fn kimi_undo_appended_after_indexing_retracts_the_undone_turn() {
    use std::io::Write;

    let _guard = env_lock();
    let tmp = tempfile::tempdir().expect("tempdir");
    let kimi_home = tmp.path().join("kimi-home");
    let session_dir = kimi_home.join("sessions/wd_repo_0123456789ab/session_undo");
    fs::create_dir_all(session_dir.join("agents/main")).expect("create agent dir");
    let wire = session_dir.join("agents/main/wire.jsonl");
    let prompt = |text: &str, time: u64| {
        format!(
            "{{\"type\":\"context.append_message\",\"agentId\":\"main\",\"message\":{{\"role\":\"user\",\"content\":[{{\"type\":\"text\",\"text\":\"{text}\"}}],\"toolCalls\":[],\"origin\":{{\"kind\":\"user\"}}}},\"time\":{time}}}\n"
        )
    };
    // Line 1 is the header; the first turn is line 2 and the undone one is line 3.
    fs::write(
        &wire,
        r#"{"type":"metadata","protocol_version":"1.5","created_at":1782864000000}"#.to_string()
            + "\n"
            + &prompt("keep this", 1782864000001)
            + &prompt("undo this", 1782864000002),
    )
    .expect("write wire");
    let _env = EnvVarGuard::set_os(&[("KIMI_CODE_HOME", Some(kimi_home.as_os_str()))]);

    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = SearchIndex::open_or_create(&paths.index).expect("index");
    let mut options = ingest_options(false, ModelChoice::default());
    options.include_kimi = true;
    let lease = ingest_lease(&paths);
    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .expect("ingest")
            .records_added,
        2
    );

    fs::OpenOptions::new()
        .append(true)
        .open(&wire)
        .expect("reopen wire")
        .write_all(
            (concat!(
                r#"{"type":"agent.switched","agentId":"main","branch":"b1","reason":"undo","base":{"branch":"main","line":2},"turns":1,"legacyUndoLine":5,"time":1782864000003}"#,
                "\n",
                r#"{"type":"context.undo","agentId":"main","count":1,"time":1782864000003}"#,
                "\n",
                r#"{"type":"context.undone","agentId":"main","turns":1,"fromTurnId":1,"time":1782864000003}"#,
                "\n",
            )
            .to_string()
                + &prompt("retyped", 1782864000004))
                .as_bytes(),
        )
        .expect("append undo");
    ingest_all(&paths, &index, &options, &lease).expect("refresh");

    let mut texts = index
        .records_by_session_id("session_undo")
        .expect("records")
        .into_iter()
        .map(|record| record.text)
        .collect::<Vec<_>>();
    texts.sort();
    assert_eq!(texts, ["keep this", "retyped"]);
}

fn unanswerable_journal() -> journal::ReplayHandle {
    journal::ReplayHandle::spawn(Vec::new(), "no roots".to_string(), |_| None)
}

#[test]
fn bounded_reads_keep_the_index_when_the_journal_cannot_answer_and_strict_reads_walk() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "indexed");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    append_claude_message(&transcript, "appended");

    let bounded = Freshness::Bounded { ttl_seconds: 3600 };
    let index = open_search_index(&paths);
    let report = ingest_if_stale(
        &paths,
        &index,
        &options,
        bounded,
        &lease,
        Some(unanswerable_journal()),
    )
    .unwrap()
    .expect("a journal refresh runs within the TTL");
    assert_eq!(report.records_added, 0);
    assert_eq!(indexed_texts(&paths), ["indexed"]);

    assert!(
        ingest_if_stale(&paths, &index, &options, Freshness::None, &lease, None)
            .unwrap()
            .is_none()
    );

    let report = ingest_if_stale(
        &paths,
        &open_search_index(&paths),
        &options,
        Freshness::Strict,
        &lease,
        Some(unanswerable_journal()),
    )
    .unwrap()
    .expect("a strict read refreshes");
    assert_eq!(report.records_added, 1);
    assert_eq!(indexed_texts(&paths), ["appended", "indexed"]);
}

#[test]
fn session_refresh_targets_name_appended_rewritten_and_unrecorded_transcripts() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let appended = source.join("appended.jsonl");
    let rewritten = source.join("rewritten.jsonl");
    let quiet = source.join("quiet.jsonl");
    append_claude_message(&appended, "appended original");
    append_claude_message(&rewritten, "rewritten original, long enough to shrink");
    append_claude_message(&quiet, "quiet original");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source.clone()];
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    let key = |path: &Path| path.to_string_lossy().into_owned();
    let all = [key(&appended), key(&rewritten), key(&quiet)];
    assert_eq!(
        session_refresh_targets(&paths, all.iter().map(String::as_str)).unwrap(),
        Some(HashSet::new())
    );

    append_claude_message(&appended, "appended later");
    fs::write(&rewritten, "").unwrap();
    append_claude_message(&rewritten, "rewritten");
    let unrecorded = source.join("unrecorded.jsonl");
    append_claude_message(&unrecorded, "unrecorded");
    let sources = [
        key(&appended),
        key(&rewritten),
        key(&quiet),
        key(&unrecorded),
    ];
    let targets = session_refresh_targets(&paths, sources.iter().map(String::as_str))
        .unwrap()
        .expect("every source is a transcript on disk");
    assert_eq!(
        targets,
        HashSet::from([appended.clone(), rewritten.clone(), unrecorded.clone()])
    );

    ingest_session_sources(
        &paths,
        &open_search_index(&paths),
        &options,
        Freshness::Bounded { ttl_seconds: 3600 },
        &lease,
        &targets,
    )
    .unwrap();
    assert_eq!(
        indexed_texts(&paths),
        [
            "appended later",
            "appended original",
            "quiet original",
            "rewritten",
            "unrecorded"
        ]
    );
}

#[test]
fn session_refresh_targets_route_database_sessions_to_their_store_and_refuse_other_shapes() {
    let tmp = tempfile::tempdir().unwrap();
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let database = tmp.path().join("zcode").join("db.sqlite");
    fs::create_dir_all(database.parent().unwrap()).unwrap();
    fs::write(&database, "").unwrap();
    let session = crate::sources::zcode::virtual_path(&database, "session")
        .to_string_lossy()
        .into_owned();
    // The store is always handed on: a WAL-only commit leaves its own metadata unchanged.
    assert_eq!(
        session_refresh_targets(&paths, [session.as_str()]).unwrap(),
        Some(HashSet::from([database.clone()]))
    );

    // A legacy OpenCode session is a directory, and a transcript that is gone cannot be
    // stat'ed; neither can be refreshed on its own.
    let directory = tmp.path().join("storage").join("session");
    fs::create_dir_all(&directory).unwrap();
    let missing = tmp.path().join("missing.jsonl");
    for untargetable in [directory, missing] {
        let untargetable = untargetable.to_string_lossy().into_owned();
        assert_eq!(
            session_refresh_targets(&paths, [session.as_str(), untargetable.as_str()]).unwrap(),
            None
        );
    }
}

#[test]
fn session_reads_that_cannot_be_narrowed_walk_only_when_freshness_allows() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let transcript = source.join("session.jsonl");
    append_claude_message(&transcript, "indexed");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source.clone()];
    let lease = ingest_lease(&paths);
    ingest_all(&paths, &open_search_index(&paths), &options, &lease).unwrap();
    append_claude_message(&source.join("other.jsonl"), "elsewhere");
    // A transcript removed after the read stat'ed it sends the dirty selection to a resync.
    let vanished = HashSet::from([source.join("vanished.jsonl")]);

    ingest_session_sources(
        &paths,
        &open_search_index(&paths),
        &options,
        Freshness::Bounded { ttl_seconds: 3600 },
        &lease,
        &vanished,
    )
    .unwrap();
    assert_eq!(indexed_texts(&paths), ["indexed"]);

    ingest_session_sources(
        &paths,
        &open_search_index(&paths),
        &options,
        Freshness::Strict,
        &lease,
        &vanished,
    )
    .unwrap();
    assert_eq!(indexed_texts(&paths), ["elsewhere", "indexed"]);
}

#[cfg(target_os = "macos")]
#[test]
fn bounded_reads_keep_the_stored_cursor_and_scan_cache_when_the_journal_cannot_answer() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    append_claude_message(&source.join("session.jsonl"), "indexed");
    let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source.clone()];
    let lease = ingest_lease(&paths);
    let state_path = paths.state.join("ingest.json");
    // The replay never finds a previous cursor, so it cannot name changes, but on macOS it
    // still captures where the volume's journal stands.
    let journal = || journal::ReplayHandle::spawn(vec![source.clone()], "claude".into(), |_| None);
    // A walking refresh stores the cursor its replay captured.
    ingest_selected(
        &paths,
        &open_search_index(&paths),
        &options,
        &lease,
        Narrowing::Journal {
            replay: journal(),
            walk: true,
        },
        None,
    )
    .unwrap();
    let stored = || {
        let reader = CheckpointReader::open(&state_path).unwrap();
        (
            reader.load_journal_cursor("claude").unwrap(),
            reader.header().unwrap().scan_cache.last_scan_ts,
        )
    };
    let before = stored();
    assert!(before.0.is_some(), "the walk stored a cursor");
    append_claude_message(&source.join("session.jsonl"), "appended");

    ingest_if_stale(
        &paths,
        &open_search_index(&paths),
        &options,
        Freshness::Bounded { ttl_seconds: 3600 },
        &lease,
        Some(journal()),
    )
    .unwrap();
    assert_eq!(stored(), before);
    assert_eq!(indexed_texts(&paths), ["indexed"]);
}

/// Answers OpenAI-style embedding requests with 3-dimensional vectors until dropped.
fn serve_test_embeddings() -> (String, std::thread::JoinHandle<usize>) {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("bind embedding server");
    let addr = server.server_addr().to_ip().expect("server address");
    let handle = std::thread::spawn(move || {
        let mut requests = 0;
        while let Ok(Some(mut request)) = server.recv_timeout(Duration::from_millis(500)) {
            let mut raw = String::new();
            let _ = request.as_reader().read_to_string(&mut raw);
            let body: serde_json::Value = serde_json::from_str(&raw).unwrap_or_default();
            let count = body["input"].as_array().map_or(1, Vec::len);
            let data: Vec<_> = (0..count)
                .map(|index| serde_json::json!({"index": index, "embedding": [1.0, 0.5, 0.25]}))
                .collect();
            let response = tiny_http::Response::from_string(
                serde_json::json!({"object": "list", "data": data}).to_string(),
            )
            .with_header(
                tiny_http::Header::from_bytes("Content-Type", "application/json").unwrap(),
            );
            let _ = request.respond(response);
            requests += 1;
        }
        requests
    });
    (format!("http://{addr}/v1"), handle)
}

fn budgeted_embedding_writer(
    paths: &Paths,
    index: &SearchIndex,
    base_url: &str,
    records: Vec<Record>,
    embedding_budget: Option<Duration>,
) -> WriterOutcome {
    let (tx_record, rx_record) = unbounded();
    for record in records {
        tx_record.send(record).expect("send record");
    }
    drop(tx_record);
    let (decision_tx, decision_rx) = bounded(1);
    decision_tx
        .send(WriterDecision::Commit {
            session_cwds: Vec::new(),
        })
        .expect("commit");
    let ctx = WriterContext {
        paths: paths.clone(),
        input_bytes: None,
        embedding_budget,
        embeddings: true,
        do_backfill_embeddings: false,
        reset_vector_store: false,
        progress: Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], true)),
        model: ModelChoice::Remote("test-model".to_string()),
        embed_runtime: EmbedRuntimeConfig {
            remote: Some(crate::embed::RemoteEmbedConfig {
                endpoint: crate::remote_embed::RemoteEndpoint {
                    base_url: base_url.to_string(),
                    api_key: None,
                    timeout: Duration::from_secs(5),
                    max_retries: 0,
                },
                dimensions: None,
                redaction: Default::default(),
            }),
            ..EmbedRuntimeConfig::default()
        },
        tool_content_limits: IndexedToolContentLimits::default(),
        reconcile_vector_ids: false,
        scope_targets: Vec::new(),
        opencode_session_cwds: HashMap::new(),
        repositories: Arc::new(crate::repository::RepositoryResolver::default()),
        codex_metadata_checkpoints: HashMap::new(),
        vector_delete_paths: HashSet::new(),
    };
    let writer = index.writer().expect("writer");
    run_writer_fixture(
        index.clone(),
        writer,
        rx_record,
        decision_rx,
        Vec::new(),
        ctx,
    )
    .expect("run writer")
}

#[test]
fn spent_embedding_budget_publishes_records_and_a_later_refresh_backfills_them() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let paths = Paths::new(Some(tmp.path().join("memex"))).expect("paths");
    paths.ensure_dirs().expect("ensure dirs");
    let index = save_search_records(&paths, &[record(1, "user", "existing")]);
    backfill_from_index(analytics_path(&paths.state), &index).expect("seed analytics");
    let (base_url, server) = serve_test_embeddings();

    let outcome = budgeted_embedding_writer(
        &paths,
        &index,
        &base_url,
        vec![record(2, "user", "second"), record(3, "user", "third")],
        Some(Duration::ZERO),
    );
    assert_eq!(
        outcome,
        WriterOutcome::Published {
            records_added: 2,
            records_embedded: 0,
        }
    );
    let index = open_search_index(&paths);
    assert_eq!(index.doc_count().expect("document count"), 3);
    let vectors = VectorIndex::open(&paths.vectors).expect("vector index");
    assert_eq!(vectors.len(), 0);

    let outcome = budgeted_embedding_writer(&paths, &index, &base_url, Vec::new(), None);
    assert_eq!(
        outcome,
        WriterOutcome::Published {
            records_added: 0,
            records_embedded: 3,
        }
    );
    let vectors = VectorIndex::open(&paths.vectors).expect("vector index");
    assert!((1..=3).all(|doc_id| vectors.contains(doc_id)));
    drop(index);
    server.join().expect("embedding server");
}

#[test]
fn embed_budget_drops_buffered_work_once_spent() {
    let progress = Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], true));
    assert!(!EmbedBudget::new(None).spent());
    assert!(!EmbedBudget::new(Some(Duration::from_secs(3600))).spent());

    let mut budget = EmbedBudget::new(Some(Duration::ZERO));
    assert!(budget.spent());
    let mut buffer = vec![
        (1, "one".to_string(), SourceKind::Claude),
        (2, "two".to_string(), SourceKind::Claude),
    ];
    budget.skip(&mut buffer, &progress);
    assert!(buffer.is_empty());
    assert_eq!(budget.skipped, 2);
}

/// Revoke read access so the parser fails on `path`. Returns false where that cannot work
/// (running as root), so the caller can skip.
#[cfg(unix)]
fn make_unreadable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o000)).unwrap();
    fs::File::open(path).is_err()
}

#[cfg(unix)]
fn make_readable(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
}

fn recorded_failures(paths: &Paths) -> Vec<String> {
    failures::FailureLog::load(&paths.state)
        .unwrap()
        .files()
        .map(|failure| failure.path.clone())
        .collect()
}

#[cfg(unix)]
#[test]
fn unparseable_transcript_is_isolated_reported_and_retried_after_it_is_fixed() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let good = source.join("good.jsonl");
    let bad = source.join("bad.jsonl");
    append_claude_message(&good, "good original");
    append_claude_message(&bad, "bad original");
    if !make_unreadable(&bad) {
        return;
    }
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let refresh = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };
    let bad_key = bad.to_string_lossy().into_owned();

    let report = refresh();
    assert_eq!(report.records_added, 1);
    assert_eq!(indexed_texts(&paths), ["good original"]);
    assert_eq!(report.failed_files.len(), 1);
    assert_eq!(report.failed_files[0].path, bad_key);
    assert_eq!(report.failed_files[0].attempts, 1);
    assert_eq!(recorded_failures(&paths), std::slice::from_ref(&bad_key));
    let state = IngestState::load(&paths.state.join("ingest.json")).unwrap();
    assert!(
        !state.files.contains_key(&bad_key),
        "no checkpoint for a failed file"
    );
    assert!(
        failures::status_lines(&paths.state)
            .unwrap()
            .iter()
            .any(|line| line.contains(&bad_key))
    );

    // Unchanged and inside its backoff, the file is left alone instead of failing again.
    append_claude_message(&good, "good appended");
    let report = refresh();
    assert_eq!(report.files_deferred, 1);
    assert!(report.failed_files.is_empty());
    assert_eq!(indexed_texts(&paths), ["good appended", "good original"]);

    // Fixing the file changes its identity, which retries it at once.
    make_readable(&bad);
    let report = refresh();
    assert_eq!(report.files_deferred, 0);
    assert!(report.failed_files.is_empty());
    assert_eq!(
        indexed_texts(&paths),
        ["bad original", "good appended", "good original"]
    );
    assert!(recorded_failures(&paths).is_empty());
    assert!(!paths.state.join("ingest-failures.json").exists());
    assert!(failures::status_lines(&paths.state).unwrap().is_empty());
}

#[cfg(unix)]
#[test]
fn failing_transcript_keeps_its_indexed_records_and_checkpoint() {
    for replace in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("claude");
        fs::create_dir_all(&source).unwrap();
        let good = source.join("good.jsonl");
        let bad = source.join("bad.jsonl");
        append_claude_message(&good, "good original");
        append_claude_message(&bad, "bad original");
        let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let lease = ingest_lease(&paths);
        let mut options = ingest_options(false, ModelChoice::gemma());
        options.claude_sources = vec![source];
        let refresh = || {
            let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
            ingest_all(&paths, &index, &options, &lease).unwrap()
        };
        refresh();
        let bad_key = bad.to_string_lossy().into_owned();
        let state_path = paths.state.join("ingest.json");
        let checkpoint = IngestState::load(&state_path).unwrap().files[&bad_key].clone();

        // An append parses from the checkpoint offset; a rewrite deletes the old records
        // before replaying. Neither may publish when the file cannot be read.
        if replace {
            fs::remove_file(&bad).unwrap();
            append_claude_message(&bad, "bad rewritten");
        } else {
            append_claude_message(&bad, "bad appended");
        }
        append_claude_message(&good, "good appended");
        if !make_unreadable(&bad) {
            return;
        }
        let report = refresh();
        assert_eq!(report.failed_files.len(), 1, "replace={replace}");
        assert_eq!(
            indexed_texts(&paths),
            ["bad original", "good appended", "good original"],
            "replace={replace}"
        );
        assert_eq!(
            IngestState::load(&state_path).unwrap().files[&bad_key],
            checkpoint,
            "replace={replace}"
        );

        make_readable(&bad);
        refresh();
        let expected = if replace {
            vec!["bad rewritten", "good appended", "good original"]
        } else {
            vec![
                "bad appended",
                "bad original",
                "good appended",
                "good original",
            ]
        };
        assert_eq!(indexed_texts(&paths), expected, "replace={replace}");
        assert!(recorded_failures(&paths).is_empty());
    }
}

#[cfg(unix)]
#[test]
fn deferred_transcript_is_retried_once_its_backoff_expires() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let bad = source.join("bad.jsonl");
    append_claude_message(&bad, "bad original");
    if !make_unreadable(&bad) {
        return;
    }
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let refresh = || {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, &options, &lease).unwrap()
    };
    assert_eq!(refresh().failed_files.len(), 1);
    assert_eq!(refresh().files_deferred, 1);

    // Expire the backoff without touching the file: the next refresh tries again and
    // doubles the delay.
    let log_path = paths.state.join("ingest-failures.json");
    let mut log: serde_json::Value = serde_json::from_slice(&fs::read(&log_path).unwrap()).unwrap();
    let entry = log["files"]
        .as_object_mut()
        .unwrap()
        .values_mut()
        .next()
        .unwrap();
    entry["retry_at"] = serde_json::json!(0);
    fs::write(&log_path, serde_json::to_vec(&log).unwrap()).unwrap();
    let report = refresh();
    assert_eq!(report.files_deferred, 0);
    assert_eq!(report.failed_files.len(), 1);
    let failure = &report.failed_files[0];
    assert_eq!(failure.attempts, 2);
    assert_eq!(failure.retry_at - failure.last_seen, 60);
    make_readable(&bad);
}

#[cfg(unix)]
#[test]
fn dirty_hint_for_a_deferred_transcript_needs_no_ingest() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("claude");
    fs::create_dir_all(&source).unwrap();
    let bad = source.join("bad.jsonl");
    append_claude_message(&bad, "bad original");
    if !make_unreadable(&bad) {
        return;
    }
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![source];
    let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index).unwrap();
    assert_eq!(
        ingest_all(&paths, &index, &options, &lease)
            .unwrap()
            .failed_files
            .len(),
        1
    );
    let dirty = HashSet::from([bad.clone()]);
    assert!(!crate::watch::dirty_needs_ingest(&paths, &dirty).unwrap());
    make_readable(&bad);
    append_claude_message(&bad, "bad appended");
    assert!(crate::watch::dirty_needs_ingest(&paths, &dirty).unwrap());
}

#[test]
fn parser_panic_becomes_an_error() {
    let error = catch_parser_panic(|| panic!("malformed line")).unwrap_err();
    assert_eq!(error.to_string(), "parser panicked: malformed line");
    let error = catch_parser_panic(|| panic!("{} lines", 2)).unwrap_err();
    assert_eq!(error.to_string(), "parser panicked: 2 lines");
    catch_parser_panic(|| Ok(())).unwrap();
}

#[test]
fn redaction_applies_before_indexing_across_incremental_passes_and_settings() {
    use std::io::Write;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("claude-projects");
    let project = root.join("project");
    fs::create_dir_all(&project).unwrap();
    let path = project.join("session.jsonl");
    // Assembled at runtime so no contiguous fake token sits in the source.
    let token = format!("gh{}{}", "p_", "Zz9".repeat(12));
    let call = serde_json::json!({
        "type": "assistant",
        "uuid": "a1",
        "message": {"content": [
            {"type": "text", "text": format!("I will push with {token}")},
            {"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": {"command": "cat .env"}},
        ]},
    });
    let result = serde_json::json!({
        "type": "user",
        "uuid": "u2",
        "message": {"content": [
            {"type": "tool_result", "tool_use_id": "toolu_1", "content": "PLAIN_VALUE=abc123xyz"},
        ]},
    });
    let mut writer = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(writer, "{call}").unwrap();

    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = ingest_lease(&paths);
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![root];
    options.redaction = Arc::new(crate::redact::Redactor::new(&[], &[]).unwrap());
    let ingest = |options: &IngestOptions| {
        ingest_all(&paths, &open_search_index(&paths), options, &lease).unwrap()
    };
    let texts = || {
        let mut texts = Vec::new();
        open_search_index(&paths)
            .for_each_record(|record| {
                texts.push(record.text.clone());
                Ok(())
            })
            .unwrap();
        texts.sort();
        texts
    };
    let saved_state = || {
        IngestState::load(&paths.state.join("ingest.json"))
            .unwrap()
            .files[&path.to_string_lossy().into_owned()]
            .clone()
    };

    let report = ingest(&options);
    assert_eq!(report.diagnostics.redacted_secrets, 1);
    assert_eq!(
        saved_state().pending_tool_calls["toolu_1"].withheld_output,
        Some(crate::redact::WithheldOutput::SensitiveFile)
    );
    // The result arrives in a later pass than its call.
    writeln!(writer, "{result}").unwrap();
    let report = ingest(&options);
    assert_eq!(report.diagnostics.withheld_tool_outputs, 1);
    let redacted = texts();
    assert!(redacted.contains(&"I will push with [redacted:github-token]".to_string()));
    assert!(redacted.contains(&"[output withheld: sensitive file]".to_string()));
    assert!(redacted.iter().any(|text| text.contains("cat .env")));
    assert!(
        redacted
            .iter()
            .all(|text| !text.contains(&token) && !text.contains("abc123xyz"))
    );
    assert_eq!(ingest(&options).records_added, 0);

    // Turning redaction off changes the checkpoint version, so history is re-derived raw.
    options.redaction = Arc::new(crate::redact::Redactor::disabled());
    ingest(&options);
    let raw = texts();
    assert!(raw.iter().any(|text| text.contains(&token)));
    assert!(raw.contains(&"PLAIN_VALUE=abc123xyz".to_string()));
    assert_eq!(
        saved_state().parser_version,
        crate::sources::index_state_version(SourceKind::Claude)
    );
}
