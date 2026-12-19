//! Exercise the real incremental index against a fresh rebuild of the same
//! files. The rebuild gets no directory stamps, parser offsets or catalog.
use super::*;

#[derive(Debug, Clone, Copy)]
enum Edit {
    Append,
    Replace,
    Truncate,
    DeleteAndRecreate,
    Rename,
    PartialLine,
    Progress,
    MissedEvent,
    InterruptedPublication,
}

const EDITS: [Edit; 9] = [
    Edit::Append,
    Edit::Replace,
    Edit::Truncate,
    Edit::DeleteAndRecreate,
    Edit::Rename,
    Edit::PartialLine,
    Edit::Progress,
    Edit::MissedEvent,
    Edit::InterruptedPublication,
];

fn append(path: &Path, bytes: &[u8]) -> Result<()> {
    fs::OpenOptions::new()
        .append(true)
        .open(path)?
        .write_all(bytes)?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    records: Vec<String>,
    sessions: Vec<String>,
    files: HashMap<String, FileState>,
}

fn snapshot(paths: &Paths) -> Result<Snapshot> {
    let mut state = IngestState::load(&paths.state.join("ingest.json"))?;
    assert!(PendingIngest::load(&pending_ingest_path(paths))?.is_none());
    for (path, file) in &mut state.files {
        let bytes = fs::read(path)?;
        assert_eq!(file.size, bytes.len() as u64);
        assert!(file.offset <= file.size);
        // Appends intentionally retain the original prefix length. Validate
        // the fingerprint at that length instead of comparing different spans.
        let prefix = &bytes[..file.identity.prefix_bytes as usize];
        assert_eq!(
            file.identity.prefix_sha256.take(),
            Some(format!("{:x}", Sha256::digest(prefix)))
        );
        file.identity.prefix_bytes = 0;
    }
    let index = SearchIndex::open_existing(&paths.index)?;
    let mut ids = HashSet::new();
    let mut records = Vec::new();
    index.for_each_record(|mut record| {
        assert!(
            ids.insert(record.doc_id),
            "duplicate doc_id {}",
            record.doc_id
        );
        assert!((1..state.next_doc_id).contains(&record.doc_id));
        assert!(state.files.contains_key(&record.source_path));
        // Fresh and incremental allocators can legitimately assign different
        // IDs. Keep every logical field, including ordinals and event links.
        record.doc_id = 0;
        records.push(serde_json::to_string(&record)?);
        Ok(())
    })?;
    records.sort();
    assert_eq!(index.doc_count()?, records.len());
    let catalog = AnalyticsStore::open_read_only(analytics_path(&paths.state))?;
    assert!(catalog.complete()?);
    let mut sessions = catalog
        .query_sessions_detailed(None, None, None, None, None)?
        .iter()
        .map(serde_json::to_string)
        .collect::<serde_json::Result<Vec<_>>>()?;
    sessions.sort();
    Ok(Snapshot {
        records,
        sessions,
        files: state.files,
    })
}

fn run_seed(seed: u64, steps: usize) -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("claude");
    fs::create_dir(&root)?;
    let mut files = [
        root.join("a.jsonl"),
        root.join("b.jsonl"),
        root.join("c.jsonl"),
    ];
    for (i, file) in files.iter().enumerate() {
        append_claude_message(file, &format!("initial-{i}"));
    }
    // An empty corpus legitimately escalates a dirty refresh to a rebuild.
    // Keep a stable session so the missed-event case always tests narrowing.
    append_claude_message(&root.join("stable.jsonl"), "stable");
    let mut options = ingest_options(false, ModelChoice::gemma());
    options.claude_sources = vec![root.clone()];
    let paths = Paths::new(Some(temp.path().join("memex")))?;
    paths.ensure_dirs()?;
    let refresh = |dirty: Option<&Path>| -> Result<()> {
        let lease = ingest_lease(&paths);
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index)?;
        let report = if let Some(path) = dirty {
            let hints = HashSet::from([path.canonicalize()?]);
            let update = ingest_dirty(&paths, &index, &options, &lease, &hints)?;
            assert!(!update.full_scan);
            update.report
        } else {
            ingest_all(&paths, &index, &options, &lease)?
        };
        assert!(report.failed_files.is_empty(), "{report:?}");
        assert_eq!(report.files_deferred, 0);
        Ok(())
    };
    let compare = || -> Result<()> {
        let dir = tempfile::tempdir_in(temp.path())?;
        let clean = Paths::new(Some(dir.path().to_owned()))?;
        clean.ensure_dirs()?;
        let index = SearchIndex::open_or_create_for_rebuild(&clean.index)?;
        let report = ingest_all(&clean, &index, &options, &ingest_lease(&clean))?;
        assert!(report.failed_files.is_empty(), "{report:?}");
        assert_eq!(snapshot(&paths)?, snapshot(&clean)?);
        Ok(())
    };
    refresh(None)?;
    for block in 0..steps.div_ceil(EDITS.len()) {
        // Shuffle each block deterministically so a short CI run still
        // exercises every edit. Replaying a seed needs no host RNG state.
        let draw = Sha256::digest(format!("{seed}/{block}"));
        let mut edits = EDITS;
        for i in 1..edits.len() {
            edits.swap(i, usize::from(draw[i]) % (i + 1));
        }
        for (i, edit) in edits.into_iter().enumerate() {
            let step = block * EDITS.len() + i;
            if step >= steps {
                break;
            }
            let slot = usize::from(draw[EDITS.len() + i]) % files.len();
            let file = &files[slot];
            eprintln!(
                "MEMEX_DIFF_SEED={seed} MEMEX_DIFF_SEEDS=1 MEMEX_DIFF_STEPS={} {edit:?} slot={slot}",
                step + 1
            );
            let event = format!("event-{step}");
            match edit {
                Edit::Append => append_claude_message(file, &event),
                Edit::Replace => {
                    let replacement = root.join("replacement.tmp");
                    append_claude_message(&replacement, &event);
                    fs::rename(replacement, file)?;
                }
                Edit::Truncate => fs::write(file, b"")?,
                Edit::DeleteAndRecreate => {
                    fs::remove_file(file)?;
                    refresh(None)?;
                    compare()?;
                    append_claude_message(file, &event);
                }
                Edit::Rename => {
                    let target = root.join(format!("moved-{step}.jsonl"));
                    fs::rename(file, &target)?;
                    files[slot] = target;
                }
                Edit::PartialLine => {
                    let line = serde_json::json!({
                        "type": "assistant", "uuid": event,
                        "message": {"role": "assistant", "content": event}
                    });
                    let line = format!("{line}\n");
                    let (prefix, suffix) = line.as_bytes().split_at(line.len() / 2);
                    append(file, prefix)?;
                    refresh(Some(file))?;
                    compare()?;
                    append(file, suffix)?;
                }
                Edit::Progress => append_claude_progress(file),
                Edit::InterruptedPublication => {
                    let cuts = [
                        "analytics",
                        "lexical",
                        "vectors",
                        "complete",
                        "checkpoint",
                        "idle",
                    ];
                    let cut = cuts[usize::from(draw[2 * EDITS.len()]) % cuts.len()];
                    append_claude_message(file, &event);
                    eprintln!("interrupting at {cut}");
                    protocol_replay::interrupt(temp.path(), cut);
                    let pending = PendingIngest::load(&pending_ingest_path(&paths))?;
                    assert_eq!(pending.is_some(), cut != "idle");
                }
                Edit::MissedEvent => {
                    append_claude_message(file, &event);
                    let missed = format!("missed-{step}");
                    append_claude_message(&files[(slot + 1) % files.len()], &missed);
                    refresh(Some(file))?;
                    let texts = indexed_texts(&paths);
                    assert!(texts.contains(&event));
                    assert!(!texts.contains(&missed));
                }
            }
            let full_scan = matches!(
                edit,
                Edit::Rename | Edit::MissedEvent | Edit::InterruptedPublication
            );
            refresh((!full_scan).then_some(&files[slot]))?;
            compare()?;
        }
    }
    Ok(())
}

#[test]
fn seeded_refreshes_match_clean_rebuilds() -> Result<()> {
    let setting = |key, default: u64| {
        std::env::var(key).map_or(default, |value| {
            value.parse().expect("expected an unsigned integer")
        })
    };
    let start = setting("MEMEX_DIFF_SEED", 1);
    let count = setting("MEMEX_DIFF_SEEDS", 2);
    let steps = usize::try_from(setting("MEMEX_DIFF_STEPS", EDITS.len() as u64))?;
    assert!(count > 0 && steps > 0);
    for n in 0..count {
        run_seed(start.checked_add(n).expect("seed overflow"), steps)?;
    }
    Ok(())
}
