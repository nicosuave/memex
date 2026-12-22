use super::*;

pub(super) fn open_vector_index_for_ingest(
    vector_dir: &Path,
    dimensions: usize,
    model: &ModelChoice,
    replace: bool,
) -> Result<crate::vector::VectorIndex> {
    let identity = model.identity();
    if replace {
        crate::vector::VectorIndex::empty_replacement(vector_dir, dimensions, Some(&identity))
    } else {
        crate::vector::VectorIndex::open_or_create(vector_dir, dimensions, Some(&identity))
    }
}

pub(super) fn writer_loop(
    index: SearchIndex,
    rx: Receiver<Record>,
    decision_rx: Receiver<WriterDecision>,
    delete_paths: Vec<String>,
    ctx: WriterContext,
) -> Result<WriterOutcome> {
    crate::profiling::span!("ingest.writer");
    let first = rx.recv().ok();
    if first.is_none()
        && delete_paths.is_empty()
        && ctx.scope_targets.is_empty()
        && !ctx.do_backfill_embeddings
        && !ctx.reset_vector_store
        && !ctx.reconcile_vector_ids
        && !writer_fast_path_needs_vectors(&index, &ctx)?
    {
        return match decision_rx.recv() {
            Ok(WriterDecision::Commit { .. }) => {
                index.publish_generation_if_uninitialized()?;
                crate::profiling::count!("ingest.checkpoint_only_returns", 1);
                Ok(WriterOutcome::CheckpointsOnly)
            }
            _ => Ok(WriterOutcome::Cancelled),
        };
    }
    let index = if index.is_writable() {
        index
    } else {
        SearchIndex::open_or_create_for_continuous_ingest(&ctx.paths.index)?
    };
    let mut writer = index
        .writer_for_ingest(ctx.input_bytes)
        .context("failed to initialize the Tantivy index writer")?;
    let WriterContext {
        paths,
        input_bytes: _,
        embedding_budget,
        embeddings,
        do_backfill_embeddings,
        reset_vector_store,
        progress,
        model,
        embed_runtime,
        tool_content_limits,
        reconcile_vector_ids,
        scope_targets,
        opencode_session_cwds,
        repositories,
        codex_metadata_checkpoints,
        vector_delete_paths,
    } = ctx;
    let mut analytics =
        AnalyticsWriter::with_repositories(analytics_path(&paths.state), repositories)?;
    for (path, (offset, metadata_offsets)) in codex_metadata_checkpoints {
        analytics.set_codex_metadata_checkpoint(path, offset, metadata_offsets);
    }
    // The vector store is the only consumer of these IDs, so they are looked up only when
    // one is opened below.
    let vector_store_exists = crate::vector::VectorIndex::exists(&paths.vectors);
    let scoped_doc_ids = if embeddings || vector_store_exists {
        index.doc_ids_by_sources(
            &scope_targets,
            delete_paths
                .iter()
                .filter(|path| vector_delete_paths.contains(*path))
                .map(String::as_str),
        )?
    } else {
        HashSet::new()
    };
    for scope in &scope_targets {
        index.delete_by_source_scope(&mut writer, scope)?;
    }
    for path in &delete_paths {
        index.delete_by_source_path(&mut writer, path);
    }
    for (scope, cwd) in &opencode_session_cwds {
        analytics.set_session_cwd(
            SourceKind::Opencode,
            &scope.source_path,
            &scope.session_id,
            cwd,
        );
    }

    let mut count = 0usize;
    let mut embedded_count = 0usize;
    let mut vector_index = None;
    let mut embedder: Option<EmbedderHandle> = None;
    let mut embed_buffer: Vec<(u64, String, SourceKind)> = Vec::new();
    let mut index_pending = [0u64; SOURCE_COUNT];
    let mut budget = EmbedBudget::new(embedding_budget);
    let batch_size = embed_runtime.batch_size();
    if embeddings {
        // A model whose vector size is known opens the store without loading; the model
        // then loads on the first batch that needs it, so a refresh with nothing to embed
        // never loads one.
        let dims = match model.known_dimensions(&embed_runtime) {
            Some(dims) => dims,
            None => loaded_embedder(&mut embedder, &model, &embed_runtime)?.dims,
        };
        vector_index = Some(open_vector_index_for_ingest(
            &paths.vectors,
            dims,
            &model,
            reset_vector_store,
        )?);
        progress.set_embed_ready();
    } else if (reconcile_vector_ids || !scoped_doc_ids.is_empty()) && vector_store_exists {
        vector_index = Some(crate::vector::VectorIndex::open(&paths.vectors)?);
    }
    if let Some(vindex) = vector_index.as_mut() {
        vindex.remove_doc_ids(&scoped_doc_ids)?;
    }

    #[cfg(feature = "profiling")]
    let mut last_stamp = std::time::Instant::now();
    #[cfg(feature = "profiling")]
    let stamp = |name: &'static str, last: &mut std::time::Instant| {
        let now = std::time::Instant::now();
        crate::profiling::record_count(name, now.duration_since(*last).as_micros() as u64);
        *last = now;
    };
    for mut record in first.into_iter().chain(rx.iter()) {
        #[cfg(feature = "profiling")]
        stamp("writer.recv_us", &mut last_stamp);
        // Parsers apply the limit before queueing; enforce it here as a defensive boundary too.
        let _ = limit_record_tool_content(&mut record, tool_content_limits);
        analytics.record(&record)?;
        #[cfg(feature = "profiling")]
        stamp("writer.analytics_us", &mut last_stamp);
        let embed_text = (embeddings && !reset_vector_store && record_needs_embedding(&record))
            .then(|| truncate_for_embedding(record.text.clone()));
        let (doc_id, source) = (record.doc_id, record.source);
        index.add_record_owned(&mut writer, record)?;
        #[cfg(feature = "profiling")]
        stamp("writer.add_us", &mut last_stamp);
        let source_idx = source.idx();
        index_pending[source_idx] += 1;
        if index_pending[source_idx] >= INDEX_PROGRESS_BATCH {
            progress.add_indexed(source, index_pending[source_idx]);
            index_pending[source_idx] = 0;
        }
        if let Some(text) = embed_text {
            if budget.spent() {
                budget.skip(&mut embed_buffer, &progress);
                budget.skipped += 1;
            } else {
                if let Some(vindex) = vector_index.as_ref()
                    && !vindex.contains(doc_id)
                {
                    progress.add_embed_total(source, 1);
                    progress.add_embed_pending(source, 1);
                    embed_buffer.push((doc_id, text, source));
                }
                if embed_buffer.len() >= batch_size {
                    embedded_count += flush_embeddings(
                        &mut embed_buffer,
                        loaded_embedder(&mut embedder, &model, &embed_runtime)?,
                        vector_index.as_mut().unwrap(),
                        &progress,
                    )?;
                }
            }
        }
        count += 1;
    }

    // Flush any remaining index progress
    for (idx, &pending) in index_pending.iter().enumerate() {
        if pending > 0
            && let Some(source) = SourceKind::from_idx(idx)
        {
            progress.add_indexed(source, pending);
        }
    }

    match decision_rx.recv() {
        Ok(WriterDecision::Commit { session_cwds }) => {
            for session in &session_cwds {
                analytics.set_session_cwd(
                    session.source,
                    &session.source_path,
                    &session.session_id,
                    &session.cwd,
                );
            }
        }
        Ok(WriterDecision::Cancel) | Err(_) => {
            writer.rollback()?;
            return Ok(WriterOutcome::Cancelled);
        }
    }

    let prepared_analytics = analytics.prepare();
    prepared_analytics.commit(&delete_paths, &scope_targets)?;
    #[cfg(test)]
    super::tests::protocol_replay::boundary("lexical");
    {
        crate::profiling::span!("lexical.commit");
        writer.commit()?;
    }
    let mut staged_vectors = None;
    if reconcile_vector_ids {
        let mut live_doc_ids = HashSet::new();
        index.for_each_record(|record| {
            if record_needs_embedding(&record) {
                live_doc_ids.insert(record.doc_id);
            }
            Ok(())
        })?;
        if let Some(vindex) = vector_index.as_mut() {
            vindex.retain_doc_ids(&live_doc_ids)?;
        }
    }
    if embeddings {
        if budget.spent() {
            budget.skip(&mut embed_buffer, &progress);
        } else if !embed_buffer.is_empty() {
            embedded_count += flush_embeddings(
                &mut embed_buffer,
                loaded_embedder(&mut embedder, &model, &embed_runtime)?,
                vector_index.as_mut().unwrap(),
                &progress,
            )?;
        }

        let needs_vector_backfill = match vector_index.as_ref() {
            Some(vindex) => {
                vindex.needs_backfill() || !vector_index_covers_embeddable_records(&index, vindex)?
            }
            None => false,
        };
        if do_backfill_embeddings || needs_vector_backfill {
            embedded_count += backfill_embeddings(
                &index,
                &mut embedder,
                &model,
                &embed_runtime,
                vector_index.as_mut().unwrap(),
                &progress,
                &mut budget,
            )?;
        }
        budget.warn_if_skipped();
    }
    // An unchanged store opened from a generation would stage a copy of what is published.
    if let Some(vindex) = vector_index.as_ref()
        && vindex.has_unpublished_changes()
    {
        staged_vectors = Some(vindex.stage()?);
    }
    // Release the model now: a long-lived process refreshes many times.
    drop(embedder);
    {
        crate::profiling::span!("lexical.merge_wait");
        writer.wait_merging_threads()?;
    }
    index.check_continuous_segment_limit()?;
    // A deletion can create a new small tier too. Remember it while we
    // still own the ingest lease, before CURRENT or the checkpoint can
    // become visible without the scheduler ever getting to run.
    if index.needs_compaction(&crate::machine::reclaim_rule(&paths))? {
        crate::machine::note_compaction_pending(&paths)?;
    }
    index.publish_generation()?;
    #[cfg(test)]
    super::tests::protocol_replay::boundary("vectors");
    if let Some(staged) = staged_vectors {
        staged.publish()?;
    }
    #[cfg(test)]
    super::tests::protocol_replay::boundary("complete");
    crate::profiling::count!("ingest.records_added", count);
    crate::profiling::count!("ingest.records_embedded", embedded_count);
    Ok(WriterOutcome::Published {
        records_added: count,
        records_embedded: embedded_count,
    })
}

/// Check whether the empty-stream fast path must yield to outstanding vector work.
///
/// The execution layer only verifies vector coverage when nothing else changed,
/// so a clear `do_backfill_embeddings` flag does not imply the vector store is
/// complete. When embeddings are enabled, confirm coverage before accepting the
/// checkpoint-only return; a fully covered store still takes the fast path
/// without loading the embedding model.
fn writer_fast_path_needs_vectors(index: &SearchIndex, ctx: &WriterContext) -> Result<bool> {
    if !ctx.embeddings {
        return Ok(false);
    }
    if !crate::vector::VectorIndex::exists(&ctx.paths.vectors) {
        // No vector store: work is outstanding iff some record could need one.
        let mut needs_embedding = false;
        index.for_each_record(|record| {
            needs_embedding |= record_needs_embedding(&record);
            Ok(())
        })?;
        return Ok(needs_embedding);
    }
    let vector_index = crate::vector::VectorIndex::open(&ctx.paths.vectors)?;
    // Without a statically known size, a matching identity vouches for the stored
    // dimensions, so the fast path never loads a model or contacts a server.
    if vector_index.model() != Some(ctx.model.identity().as_ref())
        || ctx
            .model
            .known_dimensions(&ctx.embed_runtime)
            .is_some_and(|dimensions| vector_index.dimensions() != dimensions)
    {
        return Ok(true);
    }
    Ok(vector_index.needs_backfill()
        || !vector_index_covers_embeddable_records(index, &vector_index)?)
}

/// The refresh's embedder, loaded by the first caller that has something to embed.
fn loaded_embedder<'a>(
    embedder: &'a mut Option<EmbedderHandle>,
    model: &ModelChoice,
    runtime: &EmbedRuntimeConfig,
) -> Result<&'a mut EmbedderHandle> {
    if embedder.is_none() {
        *embedder = Some(EmbedderHandle::with_model_and_runtime(model, runtime)?);
    }
    Ok(embedder.as_mut().expect("embedder loaded above"))
}

pub(super) fn backfill_embeddings(
    index: &SearchIndex,
    embedder: &mut Option<EmbedderHandle>,
    model: &ModelChoice,
    runtime: &EmbedRuntimeConfig,
    vector_index: &mut crate::vector::VectorIndex,
    progress: &Arc<Progress>,
    budget: &mut EmbedBudget,
) -> Result<usize> {
    crate::profiling::span!("vectors.backfill");
    use std::cell::Cell;
    let embedded_count = Cell::new(0usize);
    let mut embed_buffer: Vec<(u64, String, SourceKind)> = Vec::new();
    let batch_size = runtime.batch_size();
    index.for_each_record(|record| {
        if !record_needs_embedding(&record) || vector_index.contains(record.doc_id) {
            return Ok(());
        }
        if budget.spent() {
            budget.skip(&mut embed_buffer, progress);
            budget.skipped += 1;
            return Ok(());
        }
        progress.add_embed_total(record.source, 1);
        progress.add_embed_pending(record.source, 1);
        embed_buffer.push((
            record.doc_id,
            truncate_for_embedding(record.text),
            record.source,
        ));
        if embed_buffer.len() >= batch_size {
            let embedder = loaded_embedder(embedder, model, runtime)?;
            let n = flush_embeddings(&mut embed_buffer, embedder, vector_index, progress)?;
            embedded_count.set(embedded_count.get() + n);
        }
        Ok(())
    })?;
    if budget.spent() {
        budget.skip(&mut embed_buffer, progress);
    } else if !embed_buffer.is_empty() {
        let embedder = loaded_embedder(embedder, model, runtime)?;
        let n = flush_embeddings(&mut embed_buffer, embedder, vector_index, progress)?;
        embedded_count.set(embedded_count.get() + n);
    }
    Ok(embedded_count.get())
}

/// Wall-clock limit on the embedding work of one refresh. Embedding is checked between
/// batches, so one batch can run past the deadline; records past it publish without vectors
/// and a later refresh backfills them.
pub(super) struct EmbedBudget {
    limit: Option<std::time::Duration>,
    deadline: Option<std::time::Instant>,
    /// Records left without vectors because the budget was spent.
    pub(super) skipped: usize,
}

impl EmbedBudget {
    pub(super) fn new(limit: Option<std::time::Duration>) -> Self {
        Self {
            limit,
            deadline: limit.map(|limit| std::time::Instant::now() + limit),
            skipped: 0,
        }
    }

    pub(super) fn spent(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
    }

    /// Drop buffered work that the spent budget will not embed.
    pub(super) fn skip(
        &mut self,
        buffer: &mut Vec<(u64, String, SourceKind)>,
        progress: &Arc<Progress>,
    ) {
        for (_, _, source) in buffer.drain(..) {
            progress.sub_embed_pending(source, 1);
            self.skipped += 1;
        }
    }

    pub(super) fn warn_if_skipped(&self) {
        if self.skipped > 0
            && let Some(limit) = self.limit
        {
            eprintln!(
                "warning: embedding budget of {}s spent; {} records were indexed without \
                 vectors and will be embedded by a later refresh or `memex index embed`",
                limit.as_secs(),
                self.skipped
            );
        }
    }
}

pub(crate) fn pending_ingest_path(paths: &Paths) -> PathBuf {
    paths.state.join("ingest.pending.json")
}

pub(super) fn finalized_pending_ingest(
    deferred_scopes: &[SessionScope],
    next_doc_id: u64,
) -> PendingChange {
    if deferred_scopes.is_empty() {
        return PendingChange::Clear;
    }
    PendingChange::Replace(PendingIngest {
        next_doc_id,
        source_paths: Vec::new(),
        vector_delete_paths: Vec::new(),
        session_scopes: pending_scope_union(&[], deferred_scopes),
        vector_publication: false,
        embedding_publication: Some(false),
    })
}

pub(super) fn pending_scope_union(
    active_scopes: &[SessionScope],
    deferred_scopes: &[SessionScope],
) -> Vec<SessionScope> {
    let mut scopes = active_scopes
        .iter()
        .chain(deferred_scopes)
        .cloned()
        .collect::<Vec<_>>();
    scopes.sort_by(|left, right| {
        left.source_path
            .cmp(&right.source_path)
            .then_with(|| left.session_id.cmp(&right.session_id))
    });
    scopes.dedup();
    scopes
}

pub(super) fn prepare_pending_ingest_recovery(
    state: &mut CheckpointSession,
) -> Option<PendingIngest> {
    let pending = state.pending.clone()?;

    for source_path in &pending.source_paths {
        state.delete_file(source_path);
        if crate::sources::opencode::is_database_path(source_path) {
            state.opencode_databases.remove(source_path);
        }
    }
    state.next_doc_id = state.next_doc_id.max(pending.next_doc_id);
    Some(pending)
}

pub(super) fn updated_scan_cache(
    cache: Option<ScanCache>,
    files_scanned: usize,
    total_bytes: u64,
    full_scan: bool,
) -> Option<ScanCache> {
    cache.map(|mut cache| {
        if full_scan {
            cache.update(files_scanned, total_bytes);
        } else {
            cache.touch();
        }
        cache
    })
}

pub(super) struct RecoveredCheckpoint {
    pub state: CheckpointSession,
    pub pending_recovery: Option<PendingIngest>,
    pub empty_index_rebuild: bool,
    /// Sessions an earlier discovery pass already dropped from `state` before it had
    /// to restart; the restart cannot rediscover them, so their deletions carry over.
    pub carried_missing_paths: Vec<String>,
}

pub(super) fn recover_checkpoint(
    paths: &Paths,
    index: &SearchIndex,
    lease: &IngestLease,
    header: Option<CheckpointHeader>,
) -> Result<RecoveredCheckpoint> {
    let state_path = paths.state.join("ingest.json");
    let empty_index = index.doc_count()? == 0;
    let allow_initialize = if crate::state::checkpoint::has_authority(&state_path)? {
        false
    } else if empty_index {
        true
    } else {
        let pending = PendingIngest::load(&pending_ingest_path(paths))?
            .context("missing ingest checkpoint for a populated index")?;
        let source_paths = pending.source_paths.iter().collect::<HashSet<_>>();
        let scopes = pending.session_scopes.iter().collect::<HashSet<_>>();
        index.for_each_record(|record| {
            anyhow::ensure!(
                record.doc_id < pending.next_doc_id
                    && (source_paths.contains(&record.source_path)
                        || scopes.contains(&SessionScope {
                            source_path: record.source_path.clone(),
                            session_id: record.session_id.clone(),
                        })),
                "missing ingest checkpoint: pending intent does not cover indexed records"
            );
            Ok(())
        })?;
        true
    };
    let mut state = CheckpointSession::open(&state_path, lease, allow_initialize, header)?;
    // Apply additive analytics migrations even when the scan finds no changed files.
    drop(AnalyticsStore::open(analytics_path(&paths.state))?);
    // Replay hides affected paths from discovery, possibly every saved path.
    // Check for a lost index before that filtering changes the working view.
    let had_checkpoints =
        empty_index && (state.has_files()? || !state.opencode_databases.is_empty());
    let pending_recovery = prepare_pending_ingest_recovery(&mut state);
    // A deletion can publish the last lexical removal before the vector
    // pointer flips. Resume that transaction, preserving unrelated checkpoints
    // (e.g. progress-only files). A missing index or a vector-only marker does
    // not explain an empty corpus and must still take the guarded rebuild path.
    let finishing_deletion = empty_index
        && pending_recovery.as_ref().is_some_and(|pending| {
            pending.vector_publication
                && (!pending.vector_delete_paths.is_empty() || !pending.session_scopes.is_empty())
        })
        && SearchIndex::has_published_generation(&paths.index);
    let empty_index_rebuild = had_checkpoints && !finishing_deletion;
    let _embedding_lease = if empty_index_rebuild && paths.vectors.exists() {
        Some(IngestLease::acquire_embedding(
            paths,
            "recover-vectors",
            crate::lease::INGEST_LEASE_TIMEOUT,
        )?)
    } else {
        None
    };
    cleanup_opencode_spools(&paths.state)?;
    if empty_index_rebuild {
        anyhow::ensure!(
            !crate::vector::VectorIndex::exists(&paths.vectors)
                || crate::vector::VectorIndex::open(&paths.vectors)?.is_empty(),
            "empty lexical index has existing vectors; refusing to discard them: restore the lexical index or follow docs/vector-migration.md"
        );
        state.clear_files();
        state.opencode_databases.clear();
    }

    Ok(RecoveredCheckpoint {
        state,
        pending_recovery,
        empty_index_rebuild,
        carried_missing_paths: Vec::new(),
    })
}
