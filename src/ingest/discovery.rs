use super::*;
use crate::sources::antigravity;
use crate::state::checkpoint::FileLoadScope;

#[cfg(test)]
mod recovery_tests;

pub(super) const FILE_IDENTITY_PREFIX_BYTES: usize = 4096;

pub(super) struct TranscriptDiscovery {
    pub tasks: Vec<FileTask>,
    pub unchanged_identities: Vec<(String, FileIdentity)>,
    pub files_scanned: usize,
    pub files_skipped: usize,
    pub total_bytes: u64,
    pub session_ids: HashSet<String>,
    pub superseded_projections: HashSet<String>,
    openclaw: SessionDatabaseDiscovery,
    antigravity_profiles: Vec<PathBuf>,
}

pub(super) fn discover_transcripts(
    paths: &Paths,
    options: &IngestOptions,
    excluder: &PathExcluder,
    state: &mut CheckpointSession,
    pool: &rayon::ThreadPool,
    selected: Option<&[crate::sources::SourceFile]>,
    mut walk: Option<&mut directories::StampedWalk>,
) -> Result<TranscriptDiscovery> {
    use crate::sources;

    let full_scan = selected.is_none();
    let mut files = selected.unwrap_or_default().to_vec();
    let roots = options
        .extra_paths
        .resolver(options.include_pi && options.include_omp);
    // Browser acquisition is explicit; normal indexing only reads durable snapshots.
    if full_scan {
        files.extend(crate::browser_history::discover(
            paths,
            options.include_chatgpt,
            options.include_claude_ai,
        )?);
    }
    for root in options.claude_sources.iter().filter(|_| full_scan) {
        if root.exists() {
            files.extend(sources::claude::discover(
                root,
                options.include_agents,
                walk.as_deref_mut(),
            )?);
        }
    }
    // Compressed rollouts whose plain original is still on disk and owns the session.
    let mut shadowed_rollouts = Vec::new();
    if options.include_codex && full_scan {
        let homes = roots(SourceKind::Codex);
        let (rollouts, shadowed) =
            sources::codex::discover_rollouts_with_shadowed(&homes, walk.as_deref_mut());
        files.extend(rollouts);
        shadowed_rollouts = shadowed;
        files.extend(
            sources::codex::history_paths(&homes)
                .into_iter()
                .map(|path| sources::SourceFile {
                    source: SourceKind::Codex,
                    path,
                }),
        );
    }
    if options.include_cursor && full_scan {
        files.extend(sources::cursor::discover_in(&roots(SourceKind::Cursor)));
    }
    if options.include_pi && full_scan {
        files.extend(sources::pi::discover(
            &roots(SourceKind::Pi),
            walk.as_deref_mut(),
        ));
    }
    if options.include_omp && full_scan {
        files.extend(sources::omp::discover_in(
            &roots(SourceKind::Omp),
            walk.as_deref_mut(),
        ));
    }
    let mut superseded_projections = HashSet::new();
    let mut openclaw = SessionDatabaseDiscovery::default();
    if options.include_openclaw {
        if full_scan {
            files.extend(sources::openclaw::physical_files(&roots(
                SourceKind::OpenClaw,
            )));
        }
        let databases: Vec<_> = files
            .extract_if(.., |file| {
                file.source == SourceKind::OpenClaw && sources::openclaw::is_database(&file.path)
            })
            .collect();
        if !full_scan {
            for database in &databases {
                files.extend(sources::openclaw::legacy_files(&database.path));
            }
        }
        openclaw = discover_openclaw(
            options,
            excluder,
            state,
            databases,
            &mut superseded_projections,
        )?;
        files.retain(|file| {
            file.source != SourceKind::OpenClaw
                || !superseded_projections.contains(file.path.to_string_lossy().as_ref())
        });
    }
    if options.include_copilot && full_scan {
        files.extend(sources::copilot::discover_in(&roots(SourceKind::Copilot)));
    }
    if options.include_grok && full_scan {
        files.extend(sources::grok::discover_in(&roots(SourceKind::Grok)));
    }
    if options.include_hermes && full_scan {
        let profiles = roots(SourceKind::Hermes);
        files.extend(sources::hermes::discover_from_roots(&profiles));
    }
    if options.include_jcode && full_scan {
        files.extend(sources::jcode::discover_in(&roots(SourceKind::Jcode)));
    }
    if options.include_muse && full_scan {
        files.extend(sources::muse::discover_in(&roots(SourceKind::Muse), walk));
    }
    let antigravity_profiles = if options.include_antigravity {
        antigravity::profile_roots_for(options.antigravity_paths.as_deref())
    } else {
        Vec::new()
    };
    if options.include_antigravity && full_scan {
        files.extend(antigravity::discover_in(&antigravity_profiles));
    }
    if options.include_kiro && full_scan {
        files.extend(sources::kiro::discover_in(&roots(SourceKind::Kiro)));
    }
    if options.include_kimi && full_scan {
        files.extend(sources::kimi::discover_in(&roots(SourceKind::Kimi)));
    }

    // A hint can name a compressed rollout while Codex is still writing it beside the plain
    // original, which keeps ownership until it is removed.
    if !full_scan {
        for file in &mut files {
            if file.source != SourceKind::Codex || sources::codex::is_history_path(&file.path) {
                continue;
            }
            file.path = sources::codex::preferred_rollout(std::mem::take(&mut file.path));
            let compressed = sources::codex::compressed_rollout(&file.path);
            if !sources::codex::is_compressed_rollout(&file.path) && compressed.is_file() {
                shadowed_rollouts.push(compressed);
            }
        }
    }

    // A watcher hint names the file that changed, not necessarily the projection
    // that owns its conversation. Resolve ownership here for both scan modes.
    // A session indexed from its archive moves back to a plain original that reappears.
    superseded_projections.extend(
        shadowed_rollouts
            .into_iter()
            .filter(|path| !excluder.is_excluded(&path.with_extension("")))
            .map(|path| path.to_string_lossy().into_owned()),
    );
    for file in &mut files {
        if file.source != SourceKind::Antigravity {
            continue;
        }
        let Some(session) = antigravity::projection_session_id(&file.path) else {
            continue;
        };
        let projections = antigravity::projection_paths(&session, &antigravity_profiles);
        let mut winner = None;
        for candidate in &projections {
            if !excluder.is_excluded(candidate)
                && discovered_metadata(candidate)?.is_some_and(|metadata| metadata.is_file())
            {
                winner = Some(candidate.clone());
                break;
            }
        }
        if let Some(winner) = winner {
            file.path = winner.clone();
            superseded_projections.extend(
                projections
                    .into_iter()
                    .filter(|path| *path != winner)
                    .map(|path| path.to_string_lossy().into_owned()),
            );
        }
    }
    // Claude workflow runs store each agent transcript twice, and the copies diverge. Index
    // their chronological union under one path and retire the other projections. Watcher hints
    // name one copy, and reused directory listings hold indexed files only, so find the sibling
    // copies on disk in both scan modes.
    let agents = files
        .iter()
        .filter(|file| file.source == SourceKind::Claude)
        .filter_map(|file| crate::sources::claude::agent_copy_key(&file.path))
        .collect::<HashSet<_>>();
    let mut workflow_runs = HashMap::new();
    let mut candidates = Vec::new();
    for (subagents, name) in agents {
        let runs = workflow_runs
            .entry(subagents.clone())
            .or_insert_with(|| crate::sources::claude::workflow_runs(&subagents));
        candidates.extend(crate::sources::claude::agent_copies(
            &subagents, runs, &name,
        ));
    }
    let owners = crate::sources::claude::agent_copy_owners(
        candidates
            .into_iter()
            .filter(|path| !excluder.is_excluded(path)),
    );
    let mut agent_copies = HashMap::<PathBuf, Vec<crate::sources::claude::AgentCopy>>::new();
    for (copy, owner) in &owners {
        let metadata = discovered_metadata(copy)?.ok_or_else(|| {
            anyhow!(
                "Claude agent copy {} disappeared during discovery; retry the refresh",
                copy.display()
            )
        })?;
        agent_copies
            .entry(owner.clone())
            .or_default()
            .push(crate::sources::claude::AgentCopy {
                path: copy.clone(),
                size: metadata.len(),
                metadata_sha256: format!(
                    "{:x}",
                    Sha256::digest(serde_json::to_vec(&file_identity(copy, &metadata, 0))?)
                ),
            });
        if copy != owner {
            superseded_projections.insert(copy.to_string_lossy().into_owned());
        }
    }
    for copies in agent_copies.values_mut() {
        copies.sort_by(|left, right| left.path.cmp(&right.path));
    }
    for file in &mut files {
        if let Some(owner) = owners.get(&file.path) {
            file.path = owner.clone();
        }
    }
    files.sort_by(|left, right| left.path.cmp(&right.path));
    files.dedup();

    state.preload(
        &files
            .iter()
            .filter(|file| !excluder.is_excluded(&file.path))
            .map(|file| file.path.to_string_lossy().into_owned())
            .collect::<Vec<_>>(),
        if full_scan {
            FileLoadScope::Bulk
        } else {
            FileLoadScope::Targeted
        },
    )?;
    let loaded = &state.loaded;
    let session_ids = selected
        .filter(|files| {
            files.iter().any(|file| {
                file.source == SourceKind::Codex
                    && crate::sources::codex::is_history_path(&file.path)
            })
        })
        .map(|files| selection::codex_session_ids(options, state, files))
        .transpose()?
        .unwrap_or_default();

    enum Observed {
        Excluded,
        Missing {
            session_id: Option<String>,
        },
        File {
            task: Box<FileTask>,
            skip: bool,
            session_id: Option<String>,
        },
    }
    let observations = pool.install(|| {
        files
            .into_par_iter()
            .map(|file| -> Result<Observed> {
                let path = file.path;
                if excluder.is_excluded(&path) {
                    return Ok(Observed::Excluded);
                }
                let session_id = (file.source == SourceKind::Codex
                    && !crate::sources::codex::is_history_path(&path))
                .then(|| crate::sources::codex::session_id_from_path(&path))
                .flatten();
                let Some(metadata) = discovered_metadata(&path)? else {
                    return Ok(Observed::Missing { session_id });
                };
                let key = path.to_string_lossy().into_owned();
                let previous = loaded
                    .get(&key)
                    .expect("checkpoint path must be preloaded")
                    .as_ref();
                let (mut task, mut skip) = prepare_versioned_file_task(
                    path,
                    file.source,
                    options.index_state_version(file.source),
                    &metadata,
                    previous,
                );
                if file.source == SourceKind::Claude {
                    if let Some(copies) = agent_copies.get(&task.path) {
                        task.claude_agent_copies = copies.clone();
                    }
                    let fingerprint = if task.claude_agent_copies.is_empty() {
                        crate::sources::claude::fork_fingerprint(
                            &task.path,
                            previous
                                .and_then(|state| state.identity.source_metadata_sha256.as_deref()),
                            matches!(task.change, FileChange::Unchanged | FileChange::Append),
                        )
                    } else {
                        let mut hash = Sha256::new();
                        for copy in &task.claude_agent_copies {
                            let path = copy.path.as_os_str().as_encoded_bytes();
                            hash.update((path.len() as u64).to_le_bytes());
                            hash.update(path);
                            hash.update(copy.size.to_le_bytes());
                            hash.update(copy.metadata_sha256.as_bytes());
                        }
                        Some(format!("{:x}", hash.finalize()))
                    };
                    task.identity.source_metadata_sha256 = fingerprint.clone();
                    if previous.and_then(|state| state.identity.source_metadata_sha256.as_ref())
                        != fingerprint.as_ref()
                    {
                        // Either copy changed or the group gained/lost a member. A byte offset
                        // into one physical file cannot incrementally update the merged union.
                        // For a `/branch` fork, its origin transcript appeared or disappeared,
                        // which decides whether its copied history is indexed.
                        task.change = if previous.is_some() {
                            FileChange::Replaced
                        } else {
                            FileChange::New
                        };
                        task.offset = 0;
                        task.turn_id = 0;
                        task.legacy_turn_id = Some(0);
                        task.pending_tool_calls.clear();
                        task.claude_background = None;
                        skip = false;
                    }
                }
                Ok(Observed::File {
                    task: Box::new(task),
                    skip,
                    session_id,
                })
            })
            .collect::<Result<Vec<_>>>()
    })?;
    let mut result = TranscriptDiscovery {
        tasks: Vec::new(),
        unchanged_identities: Vec::new(),
        files_scanned: 0,
        files_skipped: 0,
        total_bytes: 0,
        session_ids,
        superseded_projections,
        openclaw,
        antigravity_profiles,
    };
    for observation in observations {
        match observation {
            Observed::Excluded => result.files_skipped += 1,
            Observed::Missing { session_id } => {
                result.session_ids.extend(session_id);
                result.files_skipped += 1;
            }
            Observed::File {
                task,
                skip,
                session_id,
            } => {
                result.session_ids.extend(session_id);
                result.files_scanned += 1;
                result.total_bytes += task.size;
                if skip {
                    result.files_skipped += 1;
                    result
                        .unchanged_identities
                        .push((task.path.to_string_lossy().into_owned(), task.identity));
                } else {
                    result.tasks.push(*task);
                }
            }
        }
    }
    Ok(result)
}

/// Directory stamps are only reusable while the roots and filters that produced them hold.
fn discovery_fingerprint(options: &IngestOptions) -> String {
    let mut hash = Sha256::new();
    // v3: listings reused under v2 omitted compressed Codex rollouts (`.jsonl.zst`).
    hash.update(b"memex-directory-stamps-v3");
    let mut feed = |bytes: &[u8]| {
        hash.update((bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
    };
    for root in &options.claude_sources {
        feed(root.as_os_str().as_encoded_bytes());
    }
    // Only these sources reuse directory listings. Preserve existing stamps without
    // extra paths and distinguish source boundaries when configured.
    let resolve = options
        .extra_paths
        .resolver(options.include_pi && options.include_omp);
    for (source, enabled) in [
        (SourceKind::Codex, options.include_codex),
        (SourceKind::Pi, options.include_pi),
        (SourceKind::Omp, options.include_omp),
        (SourceKind::Muse, options.include_muse),
    ] {
        let configured = !options.extra_paths.patterns(source).is_empty();
        if configured && !enabled {
            continue;
        }
        let roots = resolve(source);
        let directories = if source == SourceKind::Codex {
            crate::sources::codex::rollout_roots(&roots)
        } else {
            roots
        };
        if configured {
            feed(source.label().as_bytes());
            feed(&(directories.len() as u64).to_le_bytes());
        }
        for root in directories {
            feed(root.as_os_str().as_encoded_bytes());
        }
    }
    for flag in [
        options.include_agents,
        options.include_codex,
        options.include_pi,
        options.include_omp,
        options.include_muse,
    ] {
        feed(&[u8::from(flag)]);
    }
    for pattern in &options.exclude_patterns {
        feed(pattern.as_bytes());
    }
    // Stamps taken under other redaction settings cannot vouch that files beneath them were
    // parsed under these. Disabled redaction keeps the fingerprint it always had.
    if options.redaction.is_enabled() {
        feed(&options.redaction.fold_version(0).to_le_bytes());
    }
    format!("{:x}", hash.finalize())
}

/// Start replaying the file-system event journal from the cursor persisted by the last
/// committed refresh, on its own thread, before the checkpoint is opened.
pub(crate) fn start_journal_replay(
    paths: &Paths,
    options: &IngestOptions,
) -> journal::ReplayHandle {
    let (roots, fingerprint) = journal_targets(options);
    let state_path = paths.state.join("ingest.json");
    journal::ReplayHandle::spawn(roots, fingerprint, move |fingerprint| {
        CheckpointReader::open(&state_path)
            .and_then(|reader| reader.load_journal_cursor(fingerprint))
            .ok()
            .flatten()
    })
}

/// Collect the replay. Returns the cursor to persist with this refresh and, when the journal
/// was complete within budget, the paths that may have changed. `None` hints mean the caller
/// must walk.
fn journal_hints(
    journal: journal::ReplayHandle,
    state: &CheckpointSession,
    options: &IngestOptions,
) -> Result<(
    Option<journal::JournalCursorUpdate>,
    Option<HashSet<PathBuf>>,
)> {
    let (fingerprint, replay) = journal.wait(journal::REPLAY_BUDGET);
    let cursor = replay.next.map(|cursor| journal::JournalCursorUpdate {
        fingerprint,
        cursor,
    });
    let hints = match replay.outcome {
        journal::Replay::Changed(mut paths) => {
            let since = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
                .saturating_sub(crate::watch::HOT_WINDOW.as_secs()) as i64;
            paths.extend(
                state
                    .sweep_candidate_keys(since)?
                    .into_iter()
                    .map(PathBuf::from),
            );
            // A Bob database with no indexed task yet has no checkpoint to sweep from;
            // its first WAL-only commits still need a look on every journal refresh.
            if options.include_bob {
                paths.extend(
                    options
                        .extra_paths
                        .roots(SourceKind::Bob)
                        .into_iter()
                        .filter(|database| database.is_file()),
                );
            }
            // The zcode store is in the same position: WAL-only commits leave no
            // checkpoint to sweep from until the first full index sees it.
            if options.include_zcode {
                paths.extend(crate::sources::zcode::db_paths_for(
                    &options.extra_paths.roots(SourceKind::Zcode),
                ));
            }
            // KiloCode writes the same way: WAL-only commits leave no checkpoint
            // to sweep from until the first full index sees the store.
            if options.include_kilocode {
                paths.extend(crate::sources::kilocode::db_paths_for(
                    &options.extra_paths.roots(SourceKind::Kilocode),
                ));
            }
            if options.include_goose {
                paths.extend(crate::sources::goose::db_paths_for(
                    &options.extra_paths.roots(SourceKind::Goose),
                ));
            }
            if options.include_openclaw {
                paths.extend(crate::sources::openclaw::database_paths(
                    &options.extra_paths.roots(SourceKind::OpenClaw),
                ));
            }
            crate::profiling::count!("journal.hints", paths.len());
            Some(paths)
        }
        journal::Replay::Unusable(_) => {
            crate::profiling::count!("journal.fallbacks", 1);
            None
        }
    };
    Ok((cursor, hints))
}

/// FSEvents needs canonical directories, but checkpoints use the configured spelling.
/// A new root or a symlink retargeted to an existing archive must invalidate the cursor.
fn journal_targets(options: &IngestOptions) -> (Vec<PathBuf>, String) {
    let mut hash = Sha256::new();
    hash.update(b"memex-journal-v2");
    hash.update(discovery_fingerprint(options).as_bytes());
    // Different globs and changes in profile priority can share the same watch parent.
    for source in options.enabled_session_sources() {
        for pattern in options.extra_paths.patterns(source) {
            hash.update(source.label().as_bytes());
            hash.update((pattern.len() as u64).to_le_bytes());
            hash.update(pattern.as_bytes());
        }
    }
    if options.include_antigravity {
        hash.update(b"antigravity-profiles");
        for profile in antigravity::profile_roots_for(options.antigravity_paths.as_deref()) {
            let bytes = profile.as_os_str().as_encoded_bytes();
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
    }
    let mut targets = Vec::new();
    for root in crate::watch::watch_roots(options) {
        let Ok(target) = root.canonicalize() else {
            continue;
        };
        for path in [&root, &target] {
            let bytes = path.as_os_str().as_encoded_bytes();
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
        targets.push(target);
    }
    (targets, format!("{:x}", hash.finalize()))
}

pub(super) fn modified_ns(metadata: &std::fs::Metadata) -> Option<i64> {
    metadata
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|time| time.as_nanos().min(i64::MAX as u128) as i64)
}

pub(super) fn changed_ns(metadata: &std::fs::Metadata) -> Option<i64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (metadata.ctime_nsec() != 0).then(|| {
            metadata
                .ctime()
                .saturating_mul(1_000_000_000)
                .saturating_add(metadata.ctime_nsec())
        })
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        None
    }
}

pub(super) fn unchanged_file_metadata(
    previous: &FileState,
    metadata: &std::fs::Metadata,
    parser_version: u32,
) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        previous.size == metadata.len()
            && previous.parser_version == parser_version
            && previous.identity.device == Some(metadata.dev())
            && previous.identity.inode == Some(metadata.ino())
            && previous.identity.modified_ns.is_some()
            && previous.identity.modified_ns == modified_ns(metadata)
            && previous.identity.changed_ns.is_some()
            && previous.identity.changed_ns == changed_ns(metadata)
    }
    #[cfg(not(unix))]
    {
        let _ = (previous, metadata, parser_version);
        false
    }
}

pub(super) fn file_identity(
    path: &Path,
    metadata: &std::fs::Metadata,
    prefix_bytes: usize,
) -> FileIdentity {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;

    let prefix_sha256 = if metadata.is_file() {
        File::open(path).ok().and_then(|mut file| {
            let mut bytes = vec![0; prefix_bytes];
            let read = file.read(&mut bytes).ok()?;
            crate::profiling::count!("ingest.prefix_reads", 1);
            crate::profiling::count!("ingest.prefix_bytes", read);
            bytes.truncate(read);
            Some(format!("{:x}", Sha256::digest(&bytes)))
        })
    } else {
        None
    };

    FileIdentity {
        source_metadata_sha256: None,
        bob_database: None,
        zcode_database: None,
        kilocode_database: None,
        goose_database: None,
        sqlite_wal: None,
        #[cfg(unix)]
        device: Some(metadata.dev()),
        #[cfg(not(unix))]
        device: None,
        #[cfg(unix)]
        inode: Some(metadata.ino()),
        #[cfg(not(unix))]
        inode: None,
        prefix_sha256,
        prefix_bytes: prefix_bytes as u64,
        modified_ns: modified_ns(metadata),
        changed_ns: changed_ns(metadata),
    }
}

#[cfg(test)]
pub(super) fn prepare_file_task(
    path: PathBuf,
    source: SourceKind,
    include_reasoning: bool,
    metadata: &std::fs::Metadata,
    previous: Option<&FileState>,
) -> (FileTask, bool) {
    let parser_version = crate::sources::index_state_version_for(source, include_reasoning);
    prepare_versioned_file_task(path, source, parser_version, metadata, previous)
}

/// `parser_version` is the checkpoint version under the current settings
/// ([`IngestOptions::index_state_version`]); a different recorded one reparses the file.
pub(super) fn prepare_versioned_file_task(
    path: PathBuf,
    source: SourceKind,
    parser_version: u32,
    metadata: &std::fs::Metadata,
    previous: Option<&FileState>,
) -> (FileTask, bool) {
    crate::profiling::span!("ingest.file_check");
    let size = metadata.len();
    let mtime = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0);
    let prefix_bytes = previous
        .map(|state| {
            if state.identity.prefix_bytes > 0 {
                state.identity.prefix_bytes
            } else {
                state.size.min(FILE_IDENTITY_PREFIX_BYTES as u64)
            }
        })
        .unwrap_or_else(|| size.min(FILE_IDENTITY_PREFIX_BYTES as u64))
        .min(size) as usize;
    let mut identity = previous
        .filter(|previous| unchanged_file_metadata(previous, metadata, parser_version))
        .map(|previous| previous.identity.clone())
        .unwrap_or_else(|| file_identity(&path, metadata, prefix_bytes));
    if (source == SourceKind::Antigravity && crate::sources::antigravity::is_db_path(&path))
        || matches!(
            source,
            SourceKind::Hermes | SourceKind::Zcode | SourceKind::Kilocode
        )
    {
        identity.sqlite_wal = Some(crate::state::SqliteWalIdentity::read(&path));
    }
    if source == SourceKind::Kiro {
        identity.source_metadata_sha256 = Some(crate::sources::kiro::metadata_fingerprint(&path));
    }
    if source == SourceKind::Kimi {
        identity.source_metadata_sha256 = Some(crate::sources::kimi::metadata_fingerprint(&path));
    }
    if matches!(source, SourceKind::Pi | SourceKind::Omp) {
        // A fork's projection depends on its parent file; the header naming it is re-read
        // only when the file's prefix changed.
        let kept_prefix = previous.filter(|previous| {
            previous.parser_version == parser_version
                && !plan::file_was_replaced(&previous.identity, &identity)
        });
        identity.source_metadata_sha256 = crate::sources::pi::lineage_fingerprint(
            &path,
            kept_prefix.and_then(|previous| previous.identity.source_metadata_sha256.as_deref()),
            kept_prefix.is_some(),
        );
    }
    let mut change = plan::classify_file(source, size, mtime, &identity, parser_version, previous);
    if source == SourceKind::Hermes
        && let Ok(checkpoint) =
            crate::sources::hermes::checkpoint(&path, previous.map(|state| state.offset))
    {
        let generation = checkpoint.generation;
        identity.source_metadata_sha256 = Some(generation.clone());
        change = match previous {
            Some(previous)
                if previous.parser_version == parser_version
                    // SQLite checkpoints rewrite the header in place. Use the inode
                    // when available, and the prefix identity on other platforms.
                    && previous.identity.device == identity.device
                    && previous.identity.inode == identity.inode
                    && (identity.inode.is_some()
                        || !plan::file_was_replaced(&previous.identity, &identity))
                    && previous.identity.source_metadata_sha256.as_deref()
                        == checkpoint.previous_generation.as_deref()
                    && checkpoint.max_message_id >= previous.offset =>
            {
                if checkpoint.max_message_id == previous.offset {
                    FileChange::Unchanged
                } else {
                    FileChange::Append
                }
            }
            Some(_) => FileChange::Replaced,
            None => FileChange::New,
        };
    }
    let (mut offset, mut turn_id, mut pending_tool_calls) = match (change, previous) {
        (FileChange::Append | FileChange::Unchanged, Some(previous)) => (
            previous.offset,
            previous.turn_id,
            previous.pending_tool_calls.clone(),
        ),
        _ => (0, 0, HashMap::new()),
    };
    let claude = resolve_claude_background(&path, source, size, previous, change);
    // A Kimi undo or step retry retracts lines earlier passes indexed; only a full parse
    // drops them. If the tail cannot be inspected, fail safe by reparsing.
    let kimi_retraction = source == SourceKind::Kimi
        && change == FileChange::Append
        && crate::sources::kimi::has_retraction_since(&path, offset, size).unwrap_or(true);
    // A compressed Codex rollout has no byte offset to resume from: its checkpoint records
    // the compressed size only as a change marker, so any growth reparses the whole file.
    let compressed_rollout = source == SourceKind::Codex
        && change == FileChange::Append
        && crate::sources::codex::is_compressed_rollout(&path);
    if claude.reparse || kimi_retraction || compressed_rollout {
        change = FileChange::Replaced;
        offset = 0;
        turn_id = 0;
        pending_tool_calls.clear();
    }
    let claude_background = claude.background;

    (
        FileTask {
            path,
            source,
            offset,
            turn_id,
            legacy_turn_id: if matches!(source, SourceKind::Claude | SourceKind::Codex)
                && offset == 0
            {
                Some(0)
            } else {
                previous.and_then(|previous| previous.legacy_turn_id)
            },
            size,
            mtime,
            change,
            pending_tool_calls,
            identity,
            parser_version,
            codex_metadata_offsets: previous
                .filter(|_| source == SourceKind::Codex && offset > 0 && !change.replaces_records())
                .and_then(|state| state.codex_metadata_offsets.clone()),
            claude_background,
            claude_agent_copies: Vec::new(),
        },
        change == FileChange::Unchanged,
    )
}

/// Claude marks a whole transcript as a background session with a file-level flag that can
/// appear long after its first records were indexed. Discovering it late reclassifies every
/// record in the file, so the transcript is reparsed from zero when the marker turns up.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ClaudeBackground {
    background: Option<bool>,
    reparse: bool,
}

fn resolve_claude_background(
    path: &Path,
    source: SourceKind,
    size: u64,
    previous: Option<&FileState>,
    change: FileChange,
) -> ClaudeBackground {
    if source != SourceKind::Claude {
        return ClaudeBackground::default();
    }
    if change.replaces_records() {
        // A replacement must rediscover the marker from the new contents.
        return ClaudeBackground::default();
    }
    let mut resolved = ClaudeBackground {
        background: previous.and_then(|state| state.claude_background),
        reparse: false,
    };
    match resolved.background {
        Some(true) => {}
        Some(false) if size > previous.map_or(0, |state| state.offset) => {
            match crate::sources::claude::has_background_session_kind_since(
                path,
                previous.map_or(0, |state| state.offset),
                size,
            ) {
                // If the tail cannot be inspected, fail safe by reparsing; parsing
                // will surface a persistent read failure.
                Ok(true) | Err(_) => {
                    resolved.background = None;
                    resolved.reparse = true;
                }
                Ok(false) => {}
            }
        }
        None if previous.is_some() => {
            // State written before this was tracked needs a one-time full check;
            // later appends inspect only their own tail.
            resolved.background =
                crate::sources::claude::has_background_session_kind_since(path, 0, size).ok();
            if resolved.background == Some(true) && previous.is_some_and(|state| state.offset > 0) {
                resolved.reparse = true;
            }
        }
        _ => {}
    }
    resolved
}

pub(super) fn discovered_metadata(path: &Path) -> Result<Option<std::fs::Metadata>> {
    match path.metadata() {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("read metadata for {}", path.display())),
    }
}

/// Check the file *after* opening its container. A root that came back
/// since an earlier NotFound may still contain the file.
pub(super) fn absent_from_readable_parent(path: &Path) -> bool {
    path.parent()
        .is_some_and(|parent| std::fs::read_dir(parent).is_ok())
        && matches!(path.try_exists(), Ok(false))
}

pub(super) fn is_not_found(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    })
}

pub(super) struct OpenCodeDiscovery {
    pub session_links: HashMap<PathBuf, crate::sources::opencode::SessionLinks>,
    pub ready_databases: Vec<PreparedOpencodeDatabase>,
    pub ready_owned_sessions: HashMap<String, HashSet<String>>,
    pub diagnostics: crate::sources::ParseDiagnostics,
    pub scope_targets: Vec<SessionScope>,
    pub session_cwds: HashMap<SessionScope, String>,
    pub database_states: HashMap<String, crate::state::OpencodeDatabaseState>,
    pub database_paths_to_delete: Vec<String>,
    pub legacy_paths_to_delete: Vec<String>,
    pub tasks: Vec<FileTask>,
    pub unchanged_identities: Vec<(String, FileIdentity)>,
    pub files_scanned: usize,
    pub files_skipped: usize,
    pub total_bytes: u64,
    pub deferred_pending_scopes: Vec<SessionScope>,
}

#[derive(Default)]
pub(super) struct SessionDatabaseDiscovery {
    pub tasks: Vec<FileTask>,
    pub unchanged_identities: Vec<(String, FileIdentity)>,
    pub files_scanned: usize,
    pub files_skipped: usize,
    pub total_bytes: u64,
    /// Virtual paths whose session vanished from a readable database, or whose database
    /// was itself deleted.
    pub missing_paths: Vec<String>,
    /// Only a successful inventory, exclusion or confirmed deletion can
    /// authorize retiring a pending session without a replacement.
    pub reconciled_databases: HashSet<PathBuf>,
    pub diagnostics: crate::sources::ParseDiagnostics,
}

/// Bob keeps every task in one SQLite database; each task becomes the virtual file
/// `<db>/<task_id>` so state, deletes and session metadata stay per source path. The
/// database is never stat'ed as a transcript: task aggregates drive change detection,
/// and `plan::classify_file` maps any growth to a delete-first replay of that task.
///
/// `selected` narrows a refresh to the databases a watcher saw change; `None` covers
/// every configured database.
pub(super) fn discover_bob(
    options: &IngestOptions,
    excluder: &PathExcluder,
    state: &mut CheckpointSession,
    selected: Option<&[crate::sources::SourceFile]>,
) -> Result<SessionDatabaseDiscovery> {
    let mut result = SessionDatabaseDiscovery::default();
    if !options.include_bob {
        return Ok(result);
    }
    let databases = match selected {
        Some(files) => files
            .iter()
            .map(|file| file.path.clone())
            .collect::<Vec<_>>(),
        None => options.extra_paths.roots(SourceKind::Bob),
    };
    if databases.is_empty() {
        return Ok(result);
    }
    crate::profiling::span!("bob.discover");
    let parser_version = options.index_state_version(SourceKind::Bob);
    let mut readable: Vec<PathBuf> = Vec::new();
    let mut absent: Vec<PathBuf> = Vec::new();
    let mut current: HashSet<String> = HashSet::new();
    for database in databases {
        let canonical_database =
            crate::sources::bob::canonical_alias(&database).filter(|alias| *alias != database);
        if excluder.is_excluded(&database)
            || canonical_database
                .as_ref()
                .is_some_and(|alias| excluder.is_excluded(alias))
        {
            // Exclusion is authoritative even when the store is locked or unavailable.
            // Reconcile all previously owned tasks without opening the database.
            result.files_skipped += 1;
            absent.push(database);
            continue;
        }
        match database.metadata() {
            // Like the generic sweep, a deletion counts only while the containing
            // directory is still readable; an unmounted volume must not purge history,
            // and a pending replay must wait for it like any other unavailable database.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if absent_from_readable_parent(&database) {
                    absent.push(database);
                }
                continue;
            }
            Err(_) => {
                result
                    .diagnostics
                    .unreadable_sources
                    .push(database.to_string_lossy().into_owned());
                result.files_skipped += 1;
                continue;
            }
            Ok(metadata) if !metadata.is_file() => continue,
            Ok(_) => {}
        }
        let tasks = match crate::sources::bob::enumerate_tasks(&database) {
            Ok(tasks) => tasks,
            // A locked or mid-migration database must not fail the refresh; its indexed
            // tasks stay until it can be read again.
            Err(_) => {
                result
                    .diagnostics
                    .unreadable_sources
                    .push(database.to_string_lossy().into_owned());
                result.files_skipped += 1;
                continue;
            }
        };
        let keys = tasks
            .iter()
            .map(|task| {
                crate::sources::bob::virtual_path(&database, &task.id)
                    .to_string_lossy()
                    .into_owned()
            })
            .collect::<Vec<_>>();
        // Point lookups: Bob keys are a small share of the files table even on a full scan.
        state.preload(&keys, FileLoadScope::Targeted)?;
        current.extend(keys.iter().cloned());
        // A virtual path cannot be canonicalized (`ENOTDIR`), so exclusions written against
        // the real directory of a symlinked database are checked on the alias explicitly.
        for (task, key) in tasks.iter().zip(keys) {
            let path = PathBuf::from(&key);
            let excluded = excluder.is_excluded(&path)
                || canonical_database
                    .as_ref()
                    .is_some_and(|alias| excluder.is_excluded(&alias.join(&task.id)));
            if excluded {
                result.files_skipped += 1;
                // The generic exclusion cleanup only sees the configured spelling.
                if state.file(&key).is_some() {
                    state.delete_file(&key);
                    result.missing_paths.push(key);
                }
                continue;
            }
            result.files_scanned += 1;
            result.total_bytes += task.message_count;
            let identity = FileIdentity {
                bob_database: Some(database.to_string_lossy().into_owned()),
                prefix_sha256: Some(task.fingerprint()),
                prefix_bytes: 1,
                ..FileIdentity::default()
            };
            let size = task.message_count;
            let mtime = (task.updated_at / 1000) as i64;
            let change = plan::classify_file(
                SourceKind::Bob,
                size,
                mtime,
                &identity,
                parser_version,
                state.file(&key),
            );
            if change == FileChange::Unchanged {
                result.files_skipped += 1;
                result.unchanged_identities.push((key, identity));
                continue;
            }
            result.tasks.push(FileTask {
                path,
                source: SourceKind::Bob,
                offset: 0,
                turn_id: 0,
                legacy_turn_id: None,
                size,
                mtime,
                change,
                pending_tool_calls: HashMap::new(),
                identity,
                parser_version,
                codex_metadata_offsets: None,
                claude_background: None,
                claude_agent_copies: Vec::new(),
            });
        }
        readable.push(database);
    }
    // The generic missing-file sweep skips virtual paths (they stat as `ENOTDIR`), so
    // tasks deleted from a readable database, and every task of a deleted database, are
    // reconciled here in one pass over the tracked keys.
    if !readable.is_empty() || !absent.is_empty() {
        for key in state.file_keys()? {
            let Some((owner, _)) = crate::sources::bob::split_virtual_path(Path::new(&key)) else {
                continue;
            };
            let vanished =
                absent.contains(&owner) || (readable.contains(&owner) && !current.contains(&key));
            if vanished {
                state.delete_file(&key);
                result.missing_paths.push(key);
            }
        }
    }
    result.reconciled_databases.extend(readable);
    result.reconciled_databases.extend(absent);
    Ok(result)
}

/// ZCode sessions own independent checkpoints. Hash conversation rows rather than
/// the database/WAL so accounting-only commits never schedule transcript replay.
pub(super) fn discover_zcode(
    options: &IngestOptions,
    excluder: &PathExcluder,
    state: &mut CheckpointSession,
    selected: Option<&[crate::sources::SourceFile]>,
) -> Result<SessionDatabaseDiscovery> {
    let mut result = SessionDatabaseDiscovery::default();
    if !options.include_zcode {
        return Ok(result);
    }
    let databases = match selected {
        Some(files) => files.iter().map(|file| file.path.clone()).collect(),
        None => options
            .extra_paths
            .roots(SourceKind::Zcode)
            .into_iter()
            .map(|root| crate::sources::zcode::database_path(&root))
            .collect::<Vec<_>>(),
    };
    let parser_version = options.index_state_version(SourceKind::Zcode);
    for database in databases {
        let alias = database.canonicalize().ok();
        let excluded = excluder.is_excluded(&database)
            || alias
                .as_ref()
                .is_some_and(|path| excluder.is_excluded(path));
        let missing = database
            .metadata()
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound);
        let absent = missing && absent_from_readable_parent(&database);
        if missing && !excluded && !absent && !has_indexed_zcode_sessions(state, &database)? {
            continue;
        }
        let sessions = if excluded || absent {
            Vec::new()
        } else {
            match crate::sources::zcode::enumerate_sessions(&database) {
                Ok(sessions) => sessions,
                Err(_) => {
                    result
                        .diagnostics
                        .unreadable_sources
                        .push(database.to_string_lossy().into_owned());
                    result.files_skipped += 1;
                    continue;
                }
            }
        };
        let mut current = HashSet::new();
        let keys = sessions
            .iter()
            .map(|session| {
                crate::sources::zcode::virtual_path(&database, &session.id)
                    .to_string_lossy()
                    .into_owned()
            })
            .collect::<Vec<_>>();
        state.preload(&keys, FileLoadScope::Targeted)?;
        for (session, key) in sessions.into_iter().zip(keys) {
            let path = PathBuf::from(&key);
            if excluder.is_excluded(&path)
                || alias.as_ref().is_some_and(|alias| {
                    excluder.is_excluded(&crate::sources::zcode::virtual_path(alias, &session.id))
                })
            {
                result.files_skipped += 1;
                continue;
            }
            current.insert(key.clone());
            result.files_scanned += 1;
            result.total_bytes += session.size;
            let identity = FileIdentity {
                zcode_database: Some(database.to_string_lossy().into_owned()),
                prefix_sha256: Some(session.fingerprint),
                prefix_bytes: 1,
                ..FileIdentity::default()
            };
            let change = plan::classify_file(
                SourceKind::Zcode,
                session.size,
                0,
                &identity,
                parser_version,
                state.file(&key),
            );
            if change == FileChange::Unchanged {
                result.files_skipped += 1;
                result.unchanged_identities.push((key, identity));
                continue;
            }
            result.tasks.push(FileTask {
                path,
                source: SourceKind::Zcode,
                offset: 0,
                turn_id: 0,
                legacy_turn_id: None,
                size: session.size,
                mtime: 0,
                change,
                pending_tool_calls: HashMap::new(),
                identity,
                parser_version,
                codex_metadata_offsets: None,
                claude_background: None,
                claude_agent_copies: Vec::new(),
            });
        }
        // Reconcile only after a successful inventory (or confirmed removal).
        for key in state.file_keys()? {
            if zcode_database_owns(&database, &key) && !current.contains(&key) {
                state.delete_file(&key);
                result.missing_paths.push(key);
            }
        }
        result.reconciled_databases.insert(database);
    }
    Ok(result)
}

fn has_indexed_zcode_sessions(state: &CheckpointSession, database: &Path) -> Result<bool> {
    // Recovery hides pending paths from the working checkpoint. A first
    // interrupted publication may leave only the intent as ownership evidence.
    Ok(state
        .persisted_file_keys()?
        .iter()
        .chain(
            state
                .pending
                .iter()
                .flat_map(|pending| &pending.source_paths),
        )
        .any(|key| zcode_database_owns(database, key)))
}

fn zcode_database_owns(database: &Path, key: &str) -> bool {
    let is_legacy_database_checkpoint = Path::new(key) == database;
    is_legacy_database_checkpoint
        || crate::sources::zcode::split_virtual_path(Path::new(key))
            .is_some_and(|(owner, _)| owner == database)
}

fn has_indexed_kilocode_sessions(state: &CheckpointSession, database: &Path) -> Result<bool> {
    // Recovery hides pending paths from the working checkpoint. A first
    // interrupted publication may leave only the intent as ownership evidence.
    Ok(state
        .persisted_file_keys()?
        .iter()
        .chain(
            state
                .pending
                .iter()
                .flat_map(|pending| &pending.source_paths),
        )
        .any(|key| kilocode_database_owns(database, key)))
}

/// The raw database key is the pre-session-scoped checkpoint; virtual session
/// paths carry their owning store.
fn kilocode_database_owns(database: &Path, key: &str) -> bool {
    Path::new(key) == database
        || crate::sources::kilocode::split_virtual_path(Path::new(key))
            .is_some_and(|(owner, _)| owner == database)
}

/// KiloCode sessions own independent checkpoints. Hash conversation rows rather than
/// the database/WAL so accounting-only commits never schedule transcript replay.
pub(super) fn discover_kilocode(
    options: &IngestOptions,
    excluder: &PathExcluder,
    state: &mut CheckpointSession,
    selected: Option<&[crate::sources::SourceFile]>,
) -> Result<SessionDatabaseDiscovery> {
    let mut result = SessionDatabaseDiscovery::default();
    if !options.include_kilocode {
        return Ok(result);
    }
    let databases = match selected {
        Some(files) => files.iter().map(|file| file.path.clone()).collect(),
        None => options
            .extra_paths
            .roots(SourceKind::Kilocode)
            .into_iter()
            .map(|root| crate::sources::kilocode::database_path(&root))
            .collect::<Vec<_>>(),
    };
    let parser_version = options.index_state_version(SourceKind::Kilocode);
    for database in databases {
        let alias = database.canonicalize().ok();
        let excluded = excluder.is_excluded(&database)
            || alias
                .as_ref()
                .is_some_and(|path| excluder.is_excluded(path));
        // Like ZCode: a store that never existed is absent, while one that vanished
        // with its directory (an unmounted volume) stays unreadable so its sessions
        // are kept.
        let missing = database
            .metadata()
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound);
        let absent = missing && absent_from_readable_parent(&database);
        if missing && !excluded && !absent && !has_indexed_kilocode_sessions(state, &database)? {
            continue;
        }
        let sessions = if excluded || absent {
            Vec::new()
        } else {
            match crate::sources::kilocode::enumerate_sessions(&database) {
                Ok(sessions) => sessions,
                Err(_) => {
                    result
                        .diagnostics
                        .unreadable_sources
                        .push(database.to_string_lossy().into_owned());
                    result.files_skipped += 1;
                    continue;
                }
            }
        };
        let mut current = HashSet::new();
        let keys = sessions
            .iter()
            .map(|session| {
                crate::sources::kilocode::virtual_path(&database, &session.id)
                    .to_string_lossy()
                    .into_owned()
            })
            .collect::<Vec<_>>();
        state.preload(&keys, FileLoadScope::Targeted)?;
        for (session, key) in sessions.into_iter().zip(keys) {
            let path = PathBuf::from(&key);
            if excluder.is_excluded(&path)
                || alias.as_ref().is_some_and(|alias| {
                    excluder
                        .is_excluded(&crate::sources::kilocode::virtual_path(alias, &session.id))
                })
            {
                result.files_skipped += 1;
                continue;
            }
            current.insert(key.clone());
            result.files_scanned += 1;
            result.total_bytes += session.size;
            let identity = FileIdentity {
                kilocode_database: Some(database.to_string_lossy().into_owned()),
                prefix_sha256: Some(session.fingerprint),
                prefix_bytes: 1,
                ..FileIdentity::default()
            };
            let change = plan::classify_file(
                SourceKind::Kilocode,
                session.size,
                0,
                &identity,
                parser_version,
                state.file(&key),
            );
            if change == FileChange::Unchanged {
                result.files_skipped += 1;
                result.unchanged_identities.push((key, identity));
                continue;
            }
            result.tasks.push(FileTask {
                path,
                source: SourceKind::Kilocode,
                offset: 0,
                turn_id: 0,
                legacy_turn_id: None,
                size: session.size,
                mtime: 0,
                change,
                pending_tool_calls: HashMap::new(),
                identity,
                parser_version,
                codex_metadata_offsets: None,
                claude_background: None,
                claude_agent_copies: Vec::new(),
            });
        }
        // Reconcile only after a successful inventory (or confirmed removal).
        // The raw database key is the pre-session-scoped checkpoint; replace it once.
        for key in state.file_keys()? {
            if kilocode_database_owns(&database, &key) && !current.contains(&key) {
                state.delete_file(&key);
                result.missing_paths.push(key);
            }
        }
        result.reconciled_databases.insert(database);
    }
    Ok(result)
}

/// A database and its sibling JSONL directory share one namespace. Reconcile
/// each selected agent independently, including on WAL-only refreshes.
fn discover_openclaw(
    options: &IngestOptions,
    excluder: &PathExcluder,
    state: &mut CheckpointSession,
    databases: Vec<crate::sources::SourceFile>,
    superseded: &mut HashSet<String>,
) -> Result<SessionDatabaseDiscovery> {
    use crate::sources::openclaw;
    let mut result = SessionDatabaseDiscovery::default();
    let mut current = HashSet::new();
    let source = SourceKind::OpenClaw;
    let parser_version = options.index_state_version(source);
    for file in databases {
        let database = file.path;
        let alias = database.canonicalize().ok();
        if excluder.is_excluded(&database)
            || alias
                .as_ref()
                .is_some_and(|path| excluder.is_excluded(path))
        {
            result.reconciled_databases.insert(database);
            continue;
        }
        let Ok(inventory) = openclaw::inventory(&database) else {
            result
                .diagnostics
                .unreadable_sources
                .push(database.display().to_string());
            result.files_skipped += 1;
            continue;
        };
        for id in inventory
            .archived
            .iter()
            .chain(inventory.sessions.iter().map(|session| &session.id))
        {
            if let Some(path) = openclaw::legacy_path(&database, id)
                && path.is_file()
            {
                superseded.insert(path.to_string_lossy().into_owned());
            }
        }
        let keys = inventory
            .sessions
            .iter()
            .map(|s| {
                openclaw::virtual_path(&database, &s.id)
                    .to_string_lossy()
                    .into_owned()
            })
            .collect::<Vec<_>>();
        state.preload(&keys, FileLoadScope::Targeted)?;
        for (session, key) in inventory.sessions.into_iter().zip(keys) {
            let path = PathBuf::from(&key);
            if excluder.is_excluded(&path)
                || alias.as_ref().is_some_and(|alias| {
                    excluder.is_excluded(&openclaw::virtual_path(alias, &session.id))
                })
            {
                result.files_skipped += 1;
                continue;
            }
            current.insert(key.clone());
            let Some((fingerprint, size)) = session.fingerprint else {
                result.diagnostics.unreadable_sources.push(key);
                result.files_skipped += 1;
                continue;
            };
            result.files_scanned += 1;
            result.total_bytes += size;
            let identity = FileIdentity {
                source_metadata_sha256: Some(fingerprint),
                ..FileIdentity::default()
            };
            let change =
                plan::classify_file(source, size, 0, &identity, parser_version, state.file(&key));
            if change == FileChange::Unchanged {
                result.files_skipped += 1;
                result.unchanged_identities.push((key, identity));
                continue;
            }
            result.tasks.push(FileTask {
                path,
                source,
                offset: 0,
                turn_id: 0,
                legacy_turn_id: None,
                size,
                mtime: 0,
                change,
                pending_tool_calls: HashMap::new(),
                identity,
                parser_version,
                codex_metadata_offsets: None,
                claude_background: None,
                claude_agent_copies: Vec::new(),
            });
        }
        result.reconciled_databases.insert(database);
    }
    if !result.reconciled_databases.is_empty() {
        for key in state.file_keys()? {
            if let Some((owner, _)) = openclaw::split_virtual_path(Path::new(&key))
                && result.reconciled_databases.contains(&owner)
                && !current.contains(&key)
            {
                state.delete_file(&key);
                result.missing_paths.push(key);
            }
        }
    }
    Ok(result)
}

fn has_indexed_goose_sessions(state: &CheckpointSession, database: &Path) -> Result<bool> {
    // Recovery hides pending paths from the working checkpoint. A first
    // interrupted publication may leave only the intent as ownership evidence.
    Ok(state
        .persisted_file_keys()?
        .iter()
        .chain(
            state
                .pending
                .iter()
                .flat_map(|pending| &pending.source_paths),
        )
        .any(|key| goose_database_owns(database, key)))
}

/// The raw database key is the pre-session-scoped checkpoint; virtual session
/// paths carry their owning store.
fn goose_database_owns(database: &Path, key: &str) -> bool {
    Path::new(key) == database
        || crate::sources::goose::split_virtual_path(Path::new(key))
            .is_some_and(|(owner, _)| owner == database)
}

/// goose sessions own independent checkpoints. Hash conversation rows rather than
/// the database/WAL so usage-only commits never schedule transcript replay.
pub(super) fn discover_goose(
    options: &IngestOptions,
    excluder: &PathExcluder,
    state: &mut CheckpointSession,
    selected: Option<&[crate::sources::SourceFile]>,
) -> Result<SessionDatabaseDiscovery> {
    let mut result = SessionDatabaseDiscovery::default();
    if !options.include_goose {
        return Ok(result);
    }
    let databases = match selected {
        Some(files) => files.iter().map(|file| file.path.clone()).collect(),
        None => options
            .extra_paths
            .roots(SourceKind::Goose)
            .into_iter()
            .map(|root| crate::sources::goose::database_path(&root))
            .collect::<Vec<_>>(),
    };
    let parser_version = options.index_state_version(SourceKind::Goose);
    for database in databases {
        let alias = database.canonicalize().ok();
        let excluded = excluder.is_excluded(&database)
            || alias
                .as_ref()
                .is_some_and(|path| excluder.is_excluded(path));
        // A store that never existed is absent, while one that vanished with
        // its directory (an unmounted volume) stays unreadable so its sessions
        // are kept.
        let missing = database
            .metadata()
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound);
        let absent = missing && absent_from_readable_parent(&database);
        if missing && !excluded && !absent && !has_indexed_goose_sessions(state, &database)? {
            continue;
        }
        let sessions = if excluded || absent {
            Vec::new()
        } else {
            match crate::sources::goose::enumerate_sessions(&database) {
                Ok(sessions) => sessions,
                Err(_) => {
                    result
                        .diagnostics
                        .unreadable_sources
                        .push(database.to_string_lossy().into_owned());
                    result.files_skipped += 1;
                    continue;
                }
            }
        };
        let mut current = HashSet::new();
        let keys = sessions
            .iter()
            .map(|session| {
                crate::sources::goose::virtual_path(&database, &session.id)
                    .to_string_lossy()
                    .into_owned()
            })
            .collect::<Vec<_>>();
        state.preload(&keys, FileLoadScope::Targeted)?;
        for (session, key) in sessions.into_iter().zip(keys) {
            let path = PathBuf::from(&key);
            if excluder.is_excluded(&path)
                || alias.as_ref().is_some_and(|alias| {
                    excluder.is_excluded(&crate::sources::goose::virtual_path(alias, &session.id))
                })
            {
                result.files_skipped += 1;
                continue;
            }
            current.insert(key.clone());
            result.files_scanned += 1;
            result.total_bytes += session.size;
            let identity = FileIdentity {
                goose_database: Some(database.to_string_lossy().into_owned()),
                prefix_sha256: Some(session.fingerprint),
                prefix_bytes: 1,
                ..FileIdentity::default()
            };
            let change = plan::classify_file(
                SourceKind::Goose,
                session.size,
                0,
                &identity,
                parser_version,
                state.file(&key),
            );
            if change == FileChange::Unchanged {
                result.files_skipped += 1;
                result.unchanged_identities.push((key, identity));
                continue;
            }
            result.tasks.push(FileTask {
                path,
                source: SourceKind::Goose,
                offset: 0,
                turn_id: 0,
                legacy_turn_id: None,
                size: session.size,
                mtime: 0,
                change,
                pending_tool_calls: HashMap::new(),
                identity,
                parser_version,
                codex_metadata_offsets: None,
                claude_background: None,
                claude_agent_copies: Vec::new(),
            });
        }
        // Reconcile only after a successful inventory (or confirmed removal).
        // The raw database key is the pre-session-scoped checkpoint; replace it once.
        for key in state.file_keys()? {
            if goose_database_owns(&database, &key) && !current.contains(&key) {
                state.delete_file(&key);
                result.missing_paths.push(key);
            }
        }
        result.reconciled_databases.insert(database);
    }
    Ok(result)
}

pub(super) fn discover_opencode(
    paths: &Paths,
    index: &SearchIndex,
    options: &IngestOptions,
    selected: Option<&[crate::sources::SourceFile]>,
    state: &mut CheckpointSession,
    pending_recovery: &Option<PendingIngest>,
    next_doc_id: &Arc<AtomicU64>,
) -> Result<Option<OpenCodeDiscovery>> {
    let full_scan = selected.is_none();
    let excluder = build_path_excluder(options)?;
    let mut tasks = Vec::new();
    let mut unchanged_identities = Vec::new();
    let mut files_scanned = 0;
    let mut files_skipped = 0;
    let mut total_bytes = 0;
    let mut opencode_discovered_database_paths = HashSet::new();
    let mut deferred_pending_scopes = pending_recovery
        .as_ref()
        .map(|pending| pending.session_scopes.clone())
        .unwrap_or_default();
    let mut opencode_ready_databases: Vec<PreparedOpencodeDatabase> = Vec::new();
    let mut opencode_ready_owned_sessions: HashMap<String, HashSet<String>> = HashMap::new();
    let mut opencode_diagnostics: crate::sources::ParseDiagnostics = Default::default();
    let mut opencode_scope_targets: Vec<SessionScope> = Vec::new();
    let mut opencode_session_cwds: HashMap<SessionScope, String> = HashMap::new();
    let mut opencode_database_states: HashMap<String, crate::state::OpencodeDatabaseState> =
        HashMap::new();
    let mut opencode_database_paths_to_delete: Vec<String> = Vec::new();
    let mut opencode_database_outcomes: HashMap<String, OpencodeDatabaseOutcome> = HashMap::new();
    let mut opencode_legacy_paths_to_delete: Vec<String> = Vec::new();
    let mut session_links = HashMap::new();
    let opencode_state_version = options
        .redaction
        .fold_version(crate::sources::opencode::DATABASE_STATE_VERSION);
    if options.include_opencode && selected.is_none_or(|databases| !databases.is_empty()) {
        let roots = if full_scan {
            options.extra_paths.roots(SourceKind::Opencode)
        } else {
            Vec::new()
        };
        let database_files = if let Some(databases) = selected {
            databases.to_vec()
        } else {
            crate::sources::opencode::discover_databases_from_roots(&roots)?
        };
        let mut planned_databases = Vec::new();
        for source_file in database_files {
            let path = source_file.path;
            if excluder.is_excluded(&path) {
                files_skipped += 1;
                continue;
            }
            let key = path.to_string_lossy().to_string();
            opencode_discovered_database_paths.insert(key.clone());
            let Some(meta) = (match discovered_metadata(&path) {
                Ok(meta) => meta,
                Err(error) => {
                    if !full_scan {
                        return Err(error)
                            .with_context(|| format!("stat changed database {}", path.display()));
                    }
                    opencode_database_outcomes.insert(key, OpencodeDatabaseOutcome::Failed);
                    files_skipped += 1;
                    continue;
                }
            }) else {
                if !full_scan {
                    return Ok(None);
                }
                opencode_database_outcomes.insert(key, OpencodeDatabaseOutcome::Failed);
                files_skipped += 1;
                continue;
            };
            files_scanned += 1;
            total_bytes += meta.len();
            // The scanner knows only its own state version; a checkpoint recorded under other
            // redaction settings is presented as stale so every session rehydrates.
            let previous = state.opencode_databases.get(&key).map(|previous| {
                let mut previous = previous.clone();
                previous.parser_version = if previous.parser_version == opencode_state_version {
                    crate::sources::opencode::DATABASE_STATE_VERSION
                } else {
                    0
                };
                previous
            });
            let previous = previous.as_ref();
            match crate::sources::opencode::scan_database(&path, previous) {
                Ok(scan) => {
                    if !full_scan
                        && previous.is_none_or(|previous| {
                            let sessions = scan
                                .sessions
                                .iter()
                                .map(|session| session.id.clone())
                                .collect::<HashSet<_>>();
                            sessions != previous.owned_session_ids
                        })
                    {
                        return Ok(None);
                    }
                    opencode_database_outcomes.insert(key, OpencodeDatabaseOutcome::Planned);
                    planned_databases.push(PlannedOpencodeDatabase { path, scan });
                }
                Err(error) => {
                    if !full_scan {
                        return Err(error)
                            .with_context(|| format!("scan changed database {}", path.display()));
                    }
                    // A bad/locked modern database must not hide the compatible JSON store.
                    opencode_database_outcomes.insert(key, OpencodeDatabaseOutcome::Failed);
                    files_skipped += 1;
                }
            }
        }
        planned_databases.sort_by(|left, right| left.path.cmp(&right.path));

        for database in planned_databases {
            let path = database.path.to_string_lossy().to_string();
            let mut hydration_session_ids = database.scan.dirty_session_ids.clone();
            if let Some(pending) = &pending_recovery {
                hydration_session_ids.extend(
                    pending
                        .session_scopes
                        .iter()
                        .filter(|scope| scope.source_path == path)
                        .map(|scope| scope.session_id.clone()),
                );
                hydration_session_ids.sort();
                hydration_session_ids.dedup();
            }
            match prehydrate_opencode_database(
                &database.path,
                &database.scan,
                &hydration_session_ids,
                next_doc_id,
                &paths.state,
            ) {
                Ok(prepared) => {
                    opencode_database_outcomes.insert(path, OpencodeDatabaseOutcome::Ready);
                    opencode_diagnostics.merge(prepared.diagnostics.clone());
                    opencode_ready_databases.push(prepared);
                }
                Err(error) => {
                    if !full_scan {
                        return Err(error).with_context(|| {
                            format!("parse changed database {}", database.path.display())
                        });
                    }
                    opencode_database_outcomes.insert(path, OpencodeDatabaseOutcome::Failed);
                    files_skipped += 1;
                }
            }
        }
        // The first ready database claims a duplicate session. Follow the
        // same root order as usage (live stores before extra archives), keeping
        // the path order from planning for databases in the same directory.
        if roots.len() > 1 {
            let priority = roots
                .iter()
                .enumerate()
                .map(|(index, root)| (root.as_path(), index))
                .collect::<HashMap<_, _>>();
            opencode_ready_databases.sort_by_key(|database| {
                database
                    .path
                    .parent()
                    .and_then(|root| priority.get(root).copied())
            });
        }

        // A missing root is not a successful inventory of its databases.
        // A first publication can have pending scopes but no saved owner yet.
        for path in state.opencode_databases.keys().chain(
            deferred_pending_scopes
                .iter()
                .map(|scope| &scope.source_path),
        ) {
            if !full_scan
                || opencode_discovered_database_paths.contains(path)
                || opencode_database_outcomes.contains_key(path)
            {
                continue;
            }
            let db = Path::new(path);
            let confirmed_absent = excluder.is_excluded(db) || absent_from_readable_parent(db);
            let outcome = if confirmed_absent {
                OpencodeDatabaseOutcome::ConfirmedAbsent
            } else {
                OpencodeDatabaseOutcome::Failed
            };
            opencode_database_outcomes.insert(path.clone(), outcome);
        }
        let mut owner_by_session = HashMap::<String, String>::new();
        let mut failed_previous = state
            .opencode_databases
            .iter()
            .filter(|(path, _)| {
                matches!(
                    classify_opencode_database_outcome(
                        opencode_database_outcomes.get(*path).copied(),
                        opencode_discovered_database_paths.contains(*path),
                        full_scan,
                    ),
                    OpencodeDatabaseOutcome::Failed
                )
            })
            .collect::<Vec<_>>();
        failed_previous.sort_by_key(|(path, _)| *path);
        for (path, previous) in failed_previous {
            for session_id in &previous.owned_session_ids {
                claim_opencode_session_owner(&mut owner_by_session, session_id.clone(), path);
            }
        }
        for database in &opencode_ready_databases {
            let path = database.path.to_string_lossy().to_string();
            for session in &database.scan.sessions {
                claim_opencode_session_owner(&mut owner_by_session, session.id.clone(), &path);
            }
        }
        for (path, previous) in &state.opencode_databases {
            let outcome = classify_opencode_database_outcome(
                opencode_database_outcomes.get(path).copied(),
                opencode_discovered_database_paths.contains(path),
                full_scan,
            );
            if outcome != OpencodeDatabaseOutcome::Ready {
                if outcome == OpencodeDatabaseOutcome::ConfirmedAbsent {
                    opencode_database_paths_to_delete.push(path.clone());
                }
                continue;
            }
            for session_id in &previous.owned_session_ids {
                if owner_by_session.get(session_id) != Some(path) {
                    opencode_scope_targets.push(SessionScope {
                        source_path: path.clone(),
                        session_id: session_id.clone(),
                    });
                }
            }
        }

        for database in &opencode_ready_databases {
            let path = database.path.to_string_lossy().to_string();
            let owned_sessions = database
                .scan
                .sessions
                .iter()
                .filter(|session| owner_by_session.get(&session.id) == Some(&path))
                .collect::<Vec<_>>();
            let owned_session_ids = owned_sessions
                .iter()
                .map(|session| session.id.clone())
                .collect::<HashSet<_>>();
            opencode_ready_owned_sessions.insert(path.clone(), owned_session_ids.clone());
            for session in &owned_sessions {
                opencode_session_cwds.insert(
                    SessionScope {
                        source_path: path.clone(),
                        session_id: session.id.clone(),
                    },
                    session.directory.clone(),
                );
            }
            for session_id in &database.scan.dirty_session_ids {
                if owner_by_session.get(session_id) == Some(&path) {
                    opencode_scope_targets.push(SessionScope {
                        source_path: path.clone(),
                        session_id: session_id.clone(),
                    });
                }
            }
            opencode_database_states.insert(
                path,
                crate::state::OpencodeDatabaseState {
                    parser_version: opencode_state_version,
                    event_rowid: database.scan.cursor.event_rowid,
                    event_id: database.scan.cursor.event_id.clone(),
                    v2_session_ids: database
                        .scan
                        .v2_session_ids
                        .intersection(&owned_session_ids)
                        .cloned()
                        .collect(),
                    owned_session_ids,
                    session_cursors: database.scan.session_cursors.clone(),
                },
            );
        }
        deferred_pending_scopes.retain(|scope| {
            let outcome = classify_opencode_database_outcome(
                opencode_database_outcomes.get(&scope.source_path).copied(),
                opencode_discovered_database_paths.contains(&scope.source_path),
                full_scan,
            );
            if matches!(
                outcome,
                OpencodeDatabaseOutcome::Ready | OpencodeDatabaseOutcome::ConfirmedAbsent
            ) {
                opencode_scope_targets.push(scope.clone());
                return false;
            }
            true
        });
        opencode_scope_targets.sort_by(|left, right| {
            left.source_path
                .cmp(&right.source_path)
                .then_with(|| left.session_id.cmp(&right.session_id))
        });
        opencode_scope_targets.dedup();
        opencode_database_paths_to_delete.sort();
        opencode_database_paths_to_delete.dedup();

        let opencode_files = if full_scan {
            crate::sources::opencode::discover_sessions_from_roots(&roots)?
        } else {
            Vec::new()
        };
        // A healthy v2 database owns its root's history, including sessions deleted
        // before this scan. Frozen JSON must not recreate those absent sessions.
        // Only ready databases qualify, preserving fallback after a database failure.
        let v2_roots = opencode_ready_databases
            .iter()
            .filter(|database| database.scan.v2)
            .filter_map(|database| database.path.parent().map(Path::to_path_buf))
            .collect::<HashSet<_>>();
        let database_owns_legacy = |path: &Path| {
            path.ancestors()
                .nth(3)
                .is_some_and(|root| v2_roots.contains(root))
                || path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|session| owner_by_session.contains_key(session))
        };
        let legacy_candidates = opencode_files
            .iter()
            .filter(|file| !excluder.is_excluded(&file.path) && database_owns_legacy(&file.path))
            .map(|file| file.path.to_string_lossy().into_owned())
            .collect::<HashSet<_>>();
        state.preload(
            &opencode_files
                .iter()
                .filter(|file| {
                    !excluder.is_excluded(&file.path) && !database_owns_legacy(&file.path)
                })
                .map(|file| file.path.to_string_lossy().into_owned())
                .collect::<Vec<_>>(),
            if full_scan {
                FileLoadScope::Bulk
            } else {
                FileLoadScope::Targeted
            },
        )?;
        let mut legacy_cleanup = index.source_paths_with_records(&legacy_candidates)?;
        if !legacy_candidates.is_empty() {
            let analytics = AnalyticsStore::open_read_only(analytics_path(&paths.state))?;
            legacy_cleanup.extend(analytics.source_paths(&legacy_candidates)?);
        }
        for source_file in opencode_files {
            let path = source_file.path;
            if excluder.is_excluded(&path) {
                files_skipped += 1;
                continue;
            }
            if database_owns_legacy(&path) {
                let path_key = path.to_string_lossy().to_string();
                if state.contains_file(&path_key)?
                    || legacy_cleanup.contains(&path_key)
                    || pending_recovery
                        .as_ref()
                        .is_some_and(|pending| pending.source_paths.contains(&path_key))
                {
                    state.delete_file(&path_key);
                    opencode_legacy_paths_to_delete.push(path_key);
                }
                files_skipped += 1;
                continue;
            }
            let Some(meta) = discovered_metadata(&path)? else {
                files_skipped += 1;
                continue;
            };
            files_scanned += 1;
            total_bytes += meta.len();
            let key = path.to_string_lossy().to_string();
            let (task, skip) = prepare_versioned_file_task(
                path,
                SourceKind::Opencode,
                options.index_state_version(SourceKind::Opencode),
                &meta,
                state.file(&key),
            );
            if skip {
                unchanged_identities.push((key, task.identity));
                files_skipped += 1;
                continue;
            }
            tasks.push(task);
        }
        if !tasks.is_empty() {
            session_links = crate::sources::opencode::session_links_by_path(&roots);
        }
    }

    Ok(Some(OpenCodeDiscovery {
        session_links,
        ready_databases: opencode_ready_databases,
        ready_owned_sessions: opencode_ready_owned_sessions,
        diagnostics: opencode_diagnostics,
        scope_targets: opencode_scope_targets,
        session_cwds: opencode_session_cwds,
        database_states: opencode_database_states,
        database_paths_to_delete: opencode_database_paths_to_delete,
        legacy_paths_to_delete: opencode_legacy_paths_to_delete,
        tasks,
        unchanged_identities,
        files_scanned,
        files_skipped,
        total_bytes,
        deferred_pending_scopes,
    }))
}

/// Glob-based path exclusion applied at discovery time so matched
/// transcripts never enter the index. Empty pattern sets disable matching.
#[derive(Debug, Clone)]
pub(crate) struct PathExcluder {
    pub(super) set: Option<globset::GlobSet>,
}

impl PathExcluder {
    pub(crate) fn build(patterns: &[String]) -> Result<Self> {
        if patterns.is_empty() {
            return Ok(Self { set: None });
        }
        let mut builder = globset::GlobSetBuilder::new();
        for pattern in patterns {
            builder.add(
                globset::GlobBuilder::new(pattern)
                    .literal_separator(false)
                    .build()
                    .with_context(|| format!("invalid exclude pattern: {pattern}"))?,
            );
        }
        let set = builder
            .build()
            .context("failed to compile exclude patterns")?;
        Ok(Self { set: Some(set) })
    }

    pub(crate) fn is_excluded(&self, path: &Path) -> bool {
        let Some(set) = &self.set else {
            return false;
        };
        set.is_match(path)
            || path
                .canonicalize()
                .is_ok_and(|canonical| canonical != path && set.is_match(&canonical))
    }
}

pub(crate) fn build_path_excluder(options: &IngestOptions) -> Result<PathExcluder> {
    let expanded = crate::config::expand_exclude_patterns(options.exclude_patterns.clone());
    PathExcluder::build(&expanded)
}

pub(super) struct PreparedRefresh {
    pub full_scan: bool,
    pub scan_cache: Option<ScanCache>,
    pub state: CheckpointSession,
    pub recovering_pending_ingest: bool,
    pub empty_index_rebuild: bool,
    pub next_doc_id: Arc<AtomicU64>,
    pub tasks: Vec<FileTask>,
    pub files_scanned: usize,
    pub files_skipped: usize,
    pub total_bytes: u64,
    pub session_ids: HashSet<String>,
    pub deferred_pending_scopes: Vec<SessionScope>,
    pub opencode_ready_databases: Vec<PreparedOpencodeDatabase>,
    pub opencode_ready_owned_sessions: HashMap<String, HashSet<String>>,
    pub opencode_diagnostics: crate::sources::ParseDiagnostics,
    pub opencode_scope_targets: Vec<SessionScope>,
    pub opencode_session_cwds: HashMap<SessionScope, String>,
    pub opencode_session_links: HashMap<PathBuf, crate::sources::opencode::SessionLinks>,
    pub recover_embeddings: bool,
    pub reconcile_pending_vector_ids: bool,
    pub delete_paths: Vec<String>,
    pub vector_delete_paths: HashSet<String>,
    pub installed_opencode_states: HashMap<String, crate::state::OpencodeDatabaseState>,
    pub opencode_database_state_changed: bool,
    pub identities_changed: bool,
    /// The selection this refresh resolved, so a retry that isolates failing files covers
    /// exactly the same sources.
    pub selection: ResolvedSelection,
    /// Previously failing files discovery left untouched this refresh.
    pub deferred_paths: Vec<String>,
    /// Failure entries this refresh can retire after it commits.
    pub settled_failures: Vec<String>,
    /// Tasks whose parse failure must fail the refresh instead of being isolated.
    pub pinned_paths: HashSet<PathBuf>,
}

/// What a refresh resolved its [`Narrowing`] to: the files and databases to observe (`None`
/// for a full scan) and the journal cursor to persist with it.
#[derive(Clone)]
pub(super) struct ResolvedSelection {
    selected: Option<(
        Vec<crate::sources::SourceFile>,
        Vec<crate::sources::SourceFile>,
    )>,
    journal_cursor: Option<journal::JournalCursorUpdate>,
    journal_narrowed: bool,
}

/// How a refresh limits discovery: to event hints from a watcher or a session read, to a
/// journal replay started before the checkpoint was opened, or not at all. A refresh that may
/// not `walk` leaves the index as it stands when its hints or replay cannot name what changed.
pub(super) enum Narrowing<'a> {
    Dirty {
        paths: &'a HashSet<PathBuf>,
        walk: bool,
    },
    Journal {
        replay: journal::ReplayHandle,
        walk: bool,
    },
    /// A selection an earlier attempt of the same refresh resolved.
    Resolved(ResolvedSelection),
    None,
}

pub(super) fn prepare_refresh(
    paths: &Paths,
    index: &SearchIndex,
    options: &IngestOptions,
    pool: &rayon::ThreadPool,
    recovered: publication::RecoveredCheckpoint,
    narrowing: Narrowing<'_>,
    mut scan_cache: Option<ScanCache>,
) -> Result<PreparedRefresh> {
    let (dirty, journal, walk, resolved) = match narrowing {
        Narrowing::Dirty { paths, walk } => (Some(paths), None, walk, None),
        Narrowing::Journal { replay, walk } => (None, Some(replay), walk, None),
        Narrowing::Resolved(resolved) => (None, None, true, Some(resolved)),
        Narrowing::None => (None, None, true, None),
    };
    let publication::RecoveredCheckpoint {
        mut state,
        pending_recovery,
        empty_index_rebuild,
        carried_missing_paths,
    } = recovered;
    let recovering_pending_ingest = pending_recovery.is_some();
    let failure_log = failures::FailureLog::load(&paths.state)?;
    let state_path = paths.state.join("ingest.json");
    let selected = if let Some(dirty) = dirty
        && !recovering_pending_ingest
        && !empty_index_rebuild
        && state_path.exists()
    {
        match selection::resolve_dirty(options, dirty, &state)? {
            selection::DirtySelection::Paths { files, databases } => Some((files, databases)),
            selection::DirtySelection::Resync if walk => None,
            selection::DirtySelection::Resync => Some((Vec::new(), Vec::new())),
        }
    } else {
        None
    };
    let mut journal_cursor = state.journal_cursor.take();
    let mut journal_narrowed = false;
    let selected = match (selected, journal) {
        (None, Some(journal))
            if dirty.is_none()
                && !recovering_pending_ingest
                && !empty_index_rebuild
                && state_path.exists()
                && !state.clears_files() =>
        {
            let (cursor, hints) = journal_hints(journal, &state, options)?;
            let narrowed = match hints {
                Some(mut hints) => {
                    // The cursor may already cover the only event for a file that
                    // failed before it acquired a checkpoint. Retry it when due
                    // even if this replay and the hot-file sweep are both empty.
                    let now = failures::now_secs();
                    for failure in failure_log
                        .files()
                        .filter(|failure| failure.retry_at <= now)
                    {
                        let path = Path::new(&failure.path);
                        hints.insert(virtual_database(path).unwrap_or_else(|| path.to_owned()));
                    }
                    match selection::resolve_dirty(options, &hints, &state)? {
                        selection::DirtySelection::Paths { files, databases } => {
                            Some((files, databases))
                        }
                        selection::DirtySelection::Resync => None,
                    }
                }
                None => None,
            };
            match narrowed {
                Some(selected) => {
                    crate::profiling::count!("journal.narrowed_refreshes", 1);
                    journal_cursor = cursor;
                    journal_narrowed = true;
                    Some(selected)
                }
                None if walk => {
                    journal_cursor = cursor;
                    None
                }
                // The interval the replay could not name stays behind the stored cursor, so
                // the next walk or usable replay still covers it.
                None => Some((Vec::new(), Vec::new())),
            }
        }
        (selected, Some(journal)) => {
            // The hints cannot be used here, but the cursor was captured before anything was
            // read, so it still describes what this refresh is about to cover. Dropping it
            // would make the next refresh replay an interval this scan already handled.
            let (cursor, _) = journal_hints(journal, &state, options)?;
            journal_cursor = cursor;
            selected
        }
        (selected, None) => selected,
    };
    let (selected, journal_cursor, journal_narrowed) = match resolved {
        Some(resolved) => (
            resolved.selected,
            resolved.journal_cursor,
            resolved.journal_narrowed,
        ),
        None => (selected, journal_cursor, journal_narrowed),
    };
    let selection = ResolvedSelection {
        selected: selected.clone(),
        journal_cursor: journal_cursor.clone(),
        journal_narrowed,
    };
    let full_scan = selected.is_none();
    state.journal_cursor = journal_cursor;

    // Index-time exclusion: matched transcripts never enter the index, and
    // records previously indexed from now-excluded paths are removed.
    #[cfg(feature = "profiling")]
    let discovery_profile = crate::profiling::Scope::enter("ingest.discovery");
    let excluder = build_path_excluder(options)?;
    let mut excluded_state_paths: Vec<String> = Vec::new();
    if full_scan && excluder.set.is_some() {
        for key in state.file_keys()? {
            if excluder.is_excluded(Path::new(&key)) {
                state.delete_file(&key);
                excluded_state_paths.push(key);
            }
        }
    }
    let next_doc_id = Arc::new(AtomicU64::new(state.next_doc_id));

    let mut tasks = Vec::new();
    let mut unchanged_identities = Vec::new();
    let mut files_scanned = 0usize;
    let mut files_skipped = 0usize;
    let mut total_bytes = 0u64;
    // A dirty-set refresh sees only what it was handed; the others cover the whole interval
    // and may re-arm the scan-cache TTL.
    if !(full_scan || journal_narrowed) {
        scan_cache = None;
    } else if scan_cache.is_none() {
        scan_cache = Some(std::mem::take(&mut state.scan_cache));
    }
    // Reuse reconstructs an unchanged directory from the rows the last successful refresh
    // persisted. Session-level deletes (pending-intent recovery) and clears must not hide files
    // that are still on disk, so they never feed the walk.
    let mut walk = if full_scan {
        let fingerprint = discovery_fingerprint(options);
        let (previous, mut known) = if state.clears_files() {
            (HashMap::new(), Vec::new())
        } else {
            (
                state.load_directory_stamps(&fingerprint)?,
                state.persisted_file_keys()?,
            )
        };
        // A file that failed before it was ever indexed has no checkpoint row, so a reused
        // directory would forget it; keep it known so it is retried.
        known.extend(failure_log.files().map(|failure| failure.path.clone()));
        // Database-backed virtual paths are reconciled by their source adapters,
        // never by the transcript directory walk.
        let known = known.into_iter().filter(|key| {
            !crate::sources::bob::matches_path(key)
                && crate::sources::zcode::split_virtual_path(Path::new(key)).is_none()
                && crate::sources::kilocode::split_virtual_path(Path::new(key)).is_none()
                && crate::sources::goose::split_virtual_path(Path::new(key)).is_none()
                && crate::sources::openclaw::split_virtual_path(Path::new(key)).is_none()
        });
        Some((
            directories::StampedWalk::new(previous, known.map(PathBuf::from)),
            fingerprint,
        ))
    } else {
        None
    };
    let transcripts = discovery::discover_transcripts(
        paths,
        options,
        &excluder,
        &mut state,
        pool,
        selected.as_ref().map(|(files, _)| files.as_slice()),
        walk.as_mut().map(|(walk, _)| walk),
    )?;
    let now = failures::now_secs();
    let pending_paths = pending_recovery
        .iter()
        .flat_map(|pending| pending.source_paths.iter().map(String::as_str))
        .collect::<HashSet<_>>();
    let mut deferral = Deferral {
        log: &failure_log,
        now,
        pending_paths: &pending_paths,
        deferred: Vec::new(),
    };
    let mut transcripts = transcripts;
    let superseded_projections = &mut transcripts.superseded_projections;
    transcripts.tasks.retain(|task| {
        if !deferral.defers(task) {
            return true;
        }
        // A deferred owner keeps the projections it would have replaced: retiring them
        // without indexing their union would drop their records.
        for copy in &task.claude_agent_copies {
            superseded_projections.remove(copy.path.to_string_lossy().as_ref());
        }
        if task.source == SourceKind::Codex {
            let compressed = crate::sources::codex::compressed_rollout(&task.path);
            superseded_projections.remove(compressed.to_string_lossy().as_ref());
        }
        if task.source == SourceKind::Antigravity
            && let Some(session) = antigravity::projection_session_id(&task.path)
        {
            for projection in
                antigravity::projection_paths(&session, &transcripts.antigravity_profiles)
            {
                superseded_projections.remove(projection.to_string_lossy().as_ref());
            }
        }
        false
    });
    // When a profile no longer matches a glob, projection_paths cannot name its
    // old files. Compare the paths' projection IDs, since a SQLite trajectory ID
    // can differ from the name shared by the database and its transcript.
    let new_projections = transcripts
        .tasks
        .iter()
        .filter(|task| {
            task.source == SourceKind::Antigravity && matches!(task.change, FileChange::New)
        })
        .filter_map(|task| {
            Some((
                antigravity::projection_session_id(&task.path)?,
                task.path.as_path(),
            ))
        })
        .collect::<HashMap<_, _>>();
    if !new_projections.is_empty() && analytics_path(&paths.state).exists() {
        let analytics = AnalyticsStore::open_read_only(analytics_path(&paths.state))?;
        for old in analytics.paths_for_source(SourceKind::Antigravity)? {
            let path = Path::new(&old);
            if let Some(id) = antigravity::projection_session_id(path)
                && new_projections
                    .get(&id)
                    .is_some_and(|winner| *winner != path)
            {
                superseded_projections.insert(old);
            }
        }
    }
    if let Some((walk, fingerprint)) = walk {
        crate::profiling::count!("discovery.directories_reused", walk.counters().reused);
        crate::profiling::count!(
            "discovery.directories_enumerated",
            walk.counters().enumerated
        );
        state.directory_stamps = Some(walk.finish(fingerprint));
    }
    tasks.extend(transcripts.tasks);
    unchanged_identities.extend(transcripts.unchanged_identities);
    files_scanned += transcripts.files_scanned;
    files_skipped += transcripts.files_skipped;
    total_bytes += transcripts.total_bytes;
    let session_ids = transcripts.session_ids;
    let mut superseded_paths =
        index.source_paths_with_records(&transcripts.superseded_projections)?;
    if !transcripts.superseded_projections.is_empty() && analytics_path(&paths.state).exists() {
        let analytics = AnalyticsStore::open_read_only(analytics_path(&paths.state))?;
        superseded_paths.extend(analytics.source_paths(&transcripts.superseded_projections)?);
    }
    let mut settled_failures = Vec::new();
    for path in transcripts.superseded_projections {
        if failure_log.contains(&path) {
            settled_failures.push(path.clone());
        }
        if state.contains_file(&path)? || pending_paths.contains(path.as_str()) {
            superseded_paths.insert(path);
        }
    }
    for path in &superseded_paths {
        state.delete_file(path);
    }

    // Route narrowed refreshes to the owning database adapter.
    let (bob_selected, zcode_selected, kilocode_selected, goose_selected, opencode_selected) =
        match selected.as_ref() {
            Some((_, databases)) => {
                let (bob, databases): (Vec<_>, Vec<_>) = databases
                    .iter()
                    .cloned()
                    .partition(|file| file.source == SourceKind::Bob);
                let (zcode, databases): (Vec<_>, Vec<_>) = databases
                    .into_iter()
                    .partition(|file| file.source == SourceKind::Zcode);
                let (kilocode, databases): (Vec<_>, Vec<_>) = databases
                    .into_iter()
                    .partition(|file| file.source == SourceKind::Kilocode);
                let (goose, opencode): (Vec<_>, Vec<_>) = databases
                    .into_iter()
                    .partition(|file| file.source == SourceKind::Goose);
                (
                    Some(bob),
                    Some(zcode),
                    Some(kilocode),
                    Some(goose),
                    Some(opencode),
                )
            }
            None => (None, None, None, None, None),
        };
    let mut reconciled_databases = HashSet::new();
    let mut missing_sessions = Vec::new();
    let mut database_diagnostics = crate::sources::ParseDiagnostics::default();
    for database in [
        transcripts.openclaw,
        discover_bob(options, &excluder, &mut state, bob_selected.as_deref())?,
        discover_zcode(options, &excluder, &mut state, zcode_selected.as_deref())?,
        discover_kilocode(options, &excluder, &mut state, kilocode_selected.as_deref())?,
        discover_goose(options, &excluder, &mut state, goose_selected.as_deref())?,
    ] {
        for mut task in database.tasks {
            // Recovery hid these checkpoints, but their records can still
            // be live. Never publish just the deletion after a parse error.
            if deferral.pinned(&task) {
                task.change = FileChange::Replaced;
            } else if deferral.defers(&task) {
                continue;
            }
            tasks.push(task);
        }
        unchanged_identities.extend(database.unchanged_identities);
        files_scanned += database.files_scanned;
        files_skipped += database.files_skipped;
        total_bytes += database.total_bytes;
        missing_sessions.extend(database.missing_paths);
        reconciled_databases.extend(database.reconciled_databases);
        database_diagnostics.merge(database.diagnostics);
    }

    let Some(opencode) = discovery::discover_opencode(
        paths,
        index,
        options,
        opencode_selected.as_deref(),
        &mut state,
        &pending_recovery,
        &next_doc_id,
    )?
    else {
        // Database discovery above already dropped vanished sessions from `state`.
        let mut carried_missing_paths = carried_missing_paths;
        carried_missing_paths.extend(missing_sessions);
        return prepare_refresh(
            paths,
            index,
            options,
            pool,
            publication::RecoveredCheckpoint {
                state,
                pending_recovery,
                empty_index_rebuild,
                carried_missing_paths,
            },
            Narrowing::None,
            scan_cache,
        );
    };
    tasks.extend(opencode.tasks);
    unchanged_identities.extend(opencode.unchanged_identities);
    files_scanned += opencode.files_scanned;
    files_skipped += opencode.files_skipped;
    total_bytes += opencode.total_bytes;
    let deferred_pending_scopes = opencode.deferred_pending_scopes;
    let opencode_ready_databases = opencode.ready_databases;
    let opencode_ready_owned_sessions = opencode.ready_owned_sessions;
    let mut opencode_diagnostics = opencode.diagnostics;
    opencode_diagnostics.merge(database_diagnostics);
    let opencode_scope_targets = opencode.scope_targets;
    let opencode_session_cwds = opencode.session_cwds;
    let opencode_database_states = opencode.database_states;
    let opencode_database_paths_to_delete = opencode.database_paths_to_delete;
    let opencode_legacy_paths_to_delete = opencode.legacy_paths_to_delete;

    // Discovery inventories can be incomplete when a source is disabled or a root is
    // unavailable, so absence from discovery never removes state on its own. A direct
    // NotFound confirms removal only while the file's immediate container is still
    // readable: otherwise one unavailable ancestor looks like every transcript under it
    // was deleted individually. A Claude transcript found at the same relative path under
    // another readable root also confirms a move, even when its old config directory is gone.
    let mut missing_state_paths = Vec::new();
    if full_scan {
        let claude_roots = options
            .claude_sources
            .iter()
            .filter(|root| root.is_dir() && std::fs::read_dir(root).is_ok())
            .collect::<Vec<_>>();
        let confirmed_missing = |path: &Path| {
            absent_from_readable_parent(path)
                || crate::sources::claude::project_relative_path(path).is_some_and(|relative| {
                    claude_roots
                        .iter()
                        .any(|root| !path.starts_with(root) && root.join(&relative).is_file())
                })
        };
        // Recovery deletes every pending path. A disabled source or skipped
        // directory can leave even an existing file without a replacement.
        // Only retire virtual sessions after their owner was reconciled.
        if !pending_paths.is_empty() {
            let replayed = tasks
                .iter()
                .map(|task| task.path.as_path())
                .chain(opencode_ready_databases.iter().map(|db| db.path.as_path()))
                .chain(opencode_legacy_paths_to_delete.iter().map(Path::new))
                .collect::<HashSet<_>>();
            for &key in &pending_paths {
                let path = Path::new(key);
                if replayed.contains(path)
                    || excluder.is_excluded(path)
                    || superseded_paths.contains(key)
                    || reconciled_databases.contains(path)
                {
                    continue;
                }
                if let Some(database) = virtual_database(path) {
                    anyhow::ensure!(
                        reconciled_databases.contains(&database) || excluder.is_excluded(&database),
                        "cannot confirm database inventory for {key} during interrupted replay"
                    );
                } else {
                    anyhow::ensure!(
                        matches!(path.try_exists(), Ok(false)) && confirmed_missing(path),
                        "cannot confirm removal of {key} during interrupted replay"
                    );
                }
            }
        }
        for path in state.file_keys()? {
            // Goose virtual paths sit beside sessions.db rather than beneath it.
            // Their absence on disk says nothing about whether the session exists.
            if crate::sources::goose::split_virtual_path(Path::new(&path)).is_some() {
                continue;
            }
            if let Some((database, _)) =
                crate::sources::openclaw::split_virtual_path(Path::new(&path))
            {
                if options.include_openclaw && absent_from_readable_parent(&database) {
                    state.delete_file(&path);
                    missing_state_paths.push(path);
                }
                continue;
            }
            if let Ok(false) = Path::new(&path).try_exists()
                && confirmed_missing(Path::new(&path))
            {
                state.delete_file(&path);
                missing_state_paths.push(path);
            }
        }
    }
    missing_state_paths.extend(missing_sessions);
    missing_state_paths.extend(carried_missing_paths);

    // Previously indexed records under now-excluded paths must be deleted even
    // when there is no ingest state entry for them (e.g. state loss or legacy runs).
    let mut excluded_index_paths: Vec<String> = Vec::new();
    if full_scan && excluder.set.is_some() {
        index.for_each_record(|record| {
            if excluder.is_excluded(Path::new(&record.source_path)) {
                excluded_index_paths.push(record.source_path.clone());
            }
            Ok(())
        })?;
        excluded_index_paths.sort();
        excluded_index_paths.dedup();
    }
    files_skipped += excluded_state_paths.len();

    // Markers written before `embedding_publication` existed recorded every vector
    // publication as an embedding publication; preserve that recovery behavior. Pure
    // deletion recovery needs no model, but a mixed batch can also replay surviving files
    // under new document IDs, so restore their vector coverage before live-ID
    // reconciliation discards the previous IDs.
    let recover_embeddings = pending_recovery.as_ref().is_some_and(|pending| {
        pending
            .embedding_publication
            .unwrap_or(pending.vector_publication)
            || (pending.vector_publication
                && crate::vector::VectorIndex::exists(&paths.vectors)
                && tasks.iter().any(|task| {
                    let path = task.path.to_string_lossy();
                    pending
                        .source_paths
                        .iter()
                        .any(|source| source == path.as_ref())
                        && !pending
                            .vector_delete_paths
                            .iter()
                            .any(|source| source == path.as_ref())
                }))
    });
    // A previous replay may already have retired the original IDs, so a
    // lookup by path alone cannot find every orphan in an existing store.
    let reconcile_pending_vector_ids = pending_recovery.as_ref().is_some_and(|pending| {
        pending.vector_publication
            || (!pending.source_paths.is_empty()
                && crate::vector::VectorIndex::exists(&paths.vectors))
    });
    let mut vector_delete_paths: HashSet<String> = pending_recovery
        .as_ref()
        .map(|pending| pending.vector_delete_paths.iter().cloned().collect())
        .unwrap_or_default();
    // Replay deletes the entire path and assigns fresh document IDs, even if
    // the interrupted operation was a lexical-only append. Retire its old
    // vectors before the original IDs disappear from the lexical index.
    if let Some(pending) = &pending_recovery {
        vector_delete_paths.extend(pending.source_paths.iter().cloned());
    }
    vector_delete_paths.extend(opencode_database_paths_to_delete.iter().cloned());
    vector_delete_paths.extend(opencode_legacy_paths_to_delete.iter().cloned());
    vector_delete_paths.extend(missing_state_paths.iter().cloned());
    vector_delete_paths.extend(superseded_paths.iter().cloned());
    // A newly excluded transcript loses its indexed records, so its embeddings have to go
    // with them; otherwise they stay live and keep matching semantic searches.
    vector_delete_paths.extend(excluded_state_paths.iter().cloned());
    vector_delete_paths.extend(excluded_index_paths.iter().cloned());
    vector_delete_paths.extend(
        tasks
            .iter()
            .filter(|task| task.delete_first())
            .map(|task| task.path.to_string_lossy().into_owned()),
    );
    let mut delete_paths = pending_recovery
        .as_ref()
        .map(|pending| pending.source_paths.clone())
        .unwrap_or_default();
    delete_paths.extend(opencode_database_paths_to_delete.clone());
    delete_paths.extend(opencode_legacy_paths_to_delete.clone());
    delete_paths.extend(missing_state_paths);
    delete_paths.extend(superseded_paths);
    delete_paths.extend(excluded_state_paths);
    delete_paths.extend(excluded_index_paths);
    delete_paths.extend(
        tasks
            .iter()
            .filter(|task| task.delete_first())
            .map(|task| task.path.to_string_lossy().to_string()),
    );
    delete_paths.sort();
    delete_paths.dedup();
    let mut installed_opencode_states = state.opencode_databases.clone();
    for path in &opencode_database_paths_to_delete {
        installed_opencode_states.remove(path);
    }
    installed_opencode_states.extend(opencode_database_states.clone());
    let opencode_database_state_changed = installed_opencode_states != state.opencode_databases;

    #[cfg(feature = "profiling")]
    drop(discovery_profile);
    crate::profiling::count!("ingest.files_scanned", files_scanned);
    crate::profiling::count!("ingest.files_skipped", files_skipped);
    crate::profiling::count!("ingest.parse_tasks", tasks.len());
    crate::profiling::count!(
        "opencode.legacy_deletes_scheduled",
        opencode_legacy_paths_to_delete.len()
    );
    crate::profiling::count!(
        "opencode.scope_deletes_scheduled",
        opencode_scope_targets.len()
    );
    crate::profiling::count!(
        "opencode.database_deletes_scheduled",
        opencode_database_paths_to_delete.len()
    );
    let pinned_paths = tasks
        .iter()
        .filter(|task| deferral.pinned(task))
        .map(|task| task.path.clone())
        .collect();
    let deferred_paths = deferral.deferred;
    files_skipped += deferred_paths.len();
    // A stamp can survive an unavailable root. If it returns after the
    // walk, the failure log may be the only record of an unindexed file.
    // Settle by observed outcomes, never by the root being readable later.
    if !failure_log.is_empty() {
        let parsed = tasks
            .iter()
            .map(|task| task.path.as_path())
            .collect::<HashSet<_>>();
        for failure in failure_log.files() {
            let key = &failure.path;
            let path = Path::new(key);
            if deferred_paths.contains(key) {
                continue;
            }
            if parsed.contains(path)
                || delete_paths.binary_search(key).is_ok()
                || excluder.is_excluded(path)
                || match virtual_database(path) {
                    Some(database) => reconciled_databases.contains(&database),
                    None => full_scan && absent_from_readable_parent(path),
                }
            {
                settled_failures.push(key.clone());
            }
        }
    }
    let mut identities_changed = false;
    for (path, identity) in unchanged_identities {
        if failure_log.contains(&path) {
            settled_failures.push(path.clone());
        }
        if let Some(previous) = state.file(&path)
            && previous.identity != identity
        {
            let mut updated = previous.clone();
            updated.identity = identity;
            state.upsert_file(path, updated);
            identities_changed = true;
        }
    }

    Ok(PreparedRefresh {
        full_scan,
        scan_cache,
        state,
        recovering_pending_ingest,
        empty_index_rebuild,
        next_doc_id,
        tasks,
        files_scanned,
        files_skipped,
        total_bytes,
        session_ids,
        deferred_pending_scopes,
        opencode_ready_databases,
        opencode_ready_owned_sessions,
        opencode_diagnostics,
        opencode_scope_targets,
        opencode_session_cwds,
        opencode_session_links: opencode.session_links,
        recover_embeddings,
        reconcile_pending_vector_ids,
        delete_paths,
        vector_delete_paths,
        installed_opencode_states,
        opencode_database_state_changed,
        identities_changed,
        selection,
        deferred_paths,
        settled_failures,
        pinned_paths,
    })
}

/// Decides which previously failing tasks a refresh leaves alone. See [`failures`].
struct Deferral<'a> {
    log: &'a failures::FailureLog,
    now: u64,
    pending_paths: &'a HashSet<&'a str>,
    deferred: Vec<String>,
}

impl Deferral<'_> {
    /// Tasks whose failure cannot be isolated. An interrupted publication must replay every
    /// path its intent names, or recovery would publish their deletion with no replacement.
    /// OpenCode sessions share database ownership with sibling tasks.
    fn pinned(&self, task: &FileTask) -> bool {
        let path = task.path.to_string_lossy();
        task.source == SourceKind::Opencode
            || self.pending_paths.contains(path.as_ref())
            || virtual_database(&task.path).is_some_and(|database| {
                self.pending_paths
                    .contains(database.to_string_lossy().as_ref())
            })
    }

    fn defers(&mut self, task: &FileTask) -> bool {
        let deferred = !self.pinned(task) && self.log.defers(task, self.now);
        if deferred {
            self.deferred.push(task.path.to_string_lossy().into_owned());
        }
        deferred
    }
}

fn virtual_database(path: &Path) -> Option<PathBuf> {
    crate::sources::bob::split_virtual_path(path)
        .or_else(|| crate::sources::zcode::split_virtual_path(path))
        .or_else(|| crate::sources::kilocode::split_virtual_path(path))
        .or_else(|| crate::sources::goose::split_virtual_path(path))
        .or_else(|| crate::sources::openclaw::split_virtual_path(path))
        .map(|(database, _)| database)
}

pub(super) fn can_skip_fresh_scan(
    header: &CheckpointHeader,
    paths: &Paths,
    index: &SearchIndex,
    options: &IngestOptions,
    ttl_seconds: u64,
) -> Result<bool> {
    if header.pending.is_some() {
        return Ok(false);
    }
    if options.include_opencode {
        let roots = options.extra_paths.roots(SourceKind::Opencode);
        let databases = match crate::sources::opencode::discover_databases_from_roots(&roots) {
            Ok(databases) => databases,
            Err(_) => return Ok(false),
        };
        if !databases.is_empty() {
            return Ok(false);
        }
    }
    if index.doc_count()? == 0 {
        return Ok(false);
    }
    if !header.scan_cache.is_fresh(ttl_seconds) {
        return Ok(false);
    }
    // Only a read: an unreadable or outdated store is incomplete, and the refresh that
    // follows opens it for writing.
    if !AnalyticsStore::is_complete(analytics_path(&paths.state)) && index.doc_count()? > 0 {
        return Ok(false);
    }
    can_skip_noop_index(paths, index, options)
}

pub(super) fn can_skip_noop_index(
    paths: &Paths,
    index: &SearchIndex,
    options: &IngestOptions,
) -> Result<bool> {
    crate::profiling::span!("vectors.compatibility");
    if !options.embeddings {
        return Ok(true);
    }
    if !crate::vector::VectorIndex::exists(&paths.vectors) {
        return Ok(false);
    }
    let vector_index = crate::vector::VectorIndex::open(&paths.vectors)?;
    // Without a statically known size, a matching identity vouches for the stored
    // dimensions, so a no-op poll never loads a model or contacts a server.
    if vector_index.model() != Some(options.model.identity().as_ref())
        || options
            .model
            .known_dimensions(&options.embed_runtime)
            .is_some_and(|dimensions| vector_index.dimensions() != dimensions)
    {
        return Ok(false);
    }
    vector_index_covers_embeddable_records(index, &vector_index)
}

pub(super) fn vector_index_covers_embeddable_records(
    index: &SearchIndex,
    vector_index: &crate::vector::VectorIndex,
) -> Result<bool> {
    crate::profiling::span!("vectors.coverage_check");
    let mut covers_all = true;
    index.for_each_record(|record| {
        if record_needs_embedding(&record) && !vector_index.contains(record.doc_id) {
            covers_all = false;
        }
        Ok(())
    })?;
    Ok(covers_all)
}

pub(super) fn record_needs_embedding(record: &Record) -> bool {
    is_embedding_role(&record.role) && crate::vector_backfill::has_embeddable_text(&record.text)
}

pub(super) fn vector_migration(
    vector_dir: &Path,
    tasks: &[FileTask],
    configured_model: &ModelChoice,
) -> VectorMigration {
    let rebuild = tasks.iter().any(|task| task.parser_version_invalidated())
        && crate::vector::VectorIndex::exists(vector_dir);
    let model = if rebuild {
        crate::vector::VectorIndex::open(vector_dir)
            .ok()
            .and_then(|index| {
                index
                    .model()
                    .and_then(|model| ModelChoice::parse(model).ok())
            })
            .unwrap_or_else(|| configured_model.clone())
    } else {
        configured_model.clone()
    };
    VectorMigration { rebuild, model }
}
