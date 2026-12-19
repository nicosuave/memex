use super::*;
use crate::ingest::{ingest_all, tests::ingest_options};
use crate::test_support::{EnvVarGuard, env_lock};
use std::fs;
use std::time::Duration;

#[test]
fn disabled_sources_cannot_retire_pending_transcripts_or_database_sessions() {
    let _guard = env_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("claude");
    let transcript = root.join("session.jsonl");
    fs::create_dir(&root).unwrap();
    fs::write(
        &transcript,
        "{\"type\":\"user\",\"message\":{\"content\":\"present\"}}\n",
    )
    .unwrap();
    let zcode = temp.path().join("zcode");
    let database = zcode.join("cli/db/db.sqlite");
    let _env = EnvVarGuard::set_os(&[("ZCODE_HOME", Some(zcode.as_os_str()))]);
    fs::create_dir_all(database.parent().unwrap()).unwrap();
    crate::sources::zcode::tests::fixture_db(&database);
    let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
    paths.ensure_dirs().unwrap();
    let lease = IngestLease::acquire(&paths, "test", Duration::from_secs(1)).unwrap();
    let mut enabled = ingest_options(false, ModelChoice::gemma());
    enabled.claude_sources = vec![root];
    enabled.include_zcode = true;
    let disabled = ingest_options(false, ModelChoice::gemma());
    let refresh = |options| {
        let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
        ingest_all(&paths, &index, options, &lease)
    };
    assert_eq!(refresh(&enabled).unwrap().records_added, 6);
    let marker = pending_ingest_path(&paths);
    for path in [
        transcript,
        crate::sources::zcode::virtual_path(&database, "sess_main"),
    ] {
        let pending = PendingIngest {
            next_doc_id: 100,
            source_paths: vec![path.to_string_lossy().into_owned()],
            vector_delete_paths: vec![],
            session_scopes: vec![],
            vector_publication: false,
            embedding_publication: Some(false),
        };
        pending.save_with_lease(&marker, &lease).unwrap();
        let error = refresh(&disabled).unwrap_err();
        assert!(
            error.to_string().contains("interrupted replay"),
            "{error:#}"
        );
        assert_eq!(PendingIngest::load(&marker).unwrap(), Some(pending));
        assert_eq!(
            SearchIndex::open_existing(&paths.index)
                .unwrap()
                .doc_count()
                .unwrap(),
            6
        );
        assert!(refresh(&enabled).unwrap().records_added > 0);
        assert!(PendingIngest::load(&marker).unwrap().is_none());
        assert_eq!(
            SearchIndex::open_existing(&paths.index)
                .unwrap()
                .doc_count()
                .unwrap(),
            6
        );
    }
}
