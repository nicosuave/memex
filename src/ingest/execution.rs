use super::*;

pub(super) fn parse_claude_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let emit = |record| {
        progress.add_produced(SourceKind::Claude, 1);
        tx_record.send(record)
    };
    let (parsed, background_session) = if task.claude_agent_copies.is_empty() {
        crate::sources::claude::parse_index_records_with_background(
            &task.path,
            crate::sources::IndexParseState {
                offset: task.offset,
                turn_id: task.turn_id,
                legacy_turn_id: task.legacy_turn_id,
                pending_tool_calls: task.pending_tool_calls.clone(),
            },
            include_reasoning,
            task.claude_background,
            task.size,
            next_doc_id,
            emit,
        )?
    } else {
        let (mut parsed, background) = crate::sources::claude::parse_agent_records(
            &task.path,
            &task.claude_agent_copies,
            include_reasoning,
            next_doc_id,
            emit,
        )?;
        // The dependency fingerprint tracks the whole union; the physical owner still owns
        // its checkpoint size/offset so normal metadata checks remain valid.
        parsed.offset = task.size;
        (parsed, background)
    };
    finish_parsed_source(
        task,
        tx_update,
        progress,
        SourceKind::Claude,
        source_path,
        parsed,
        None,
        Some(background_session),
    )
}

pub(super) fn parse_antigravity_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::antigravity::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Antigravity, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Antigravity,
        source_path,
        parsed,
    )
}

pub(super) fn parse_kiro_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::kiro::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Kiro, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Kiro,
        source_path,
        parsed,
    )
}

pub(super) fn parse_hermes_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::hermes::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Hermes, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Hermes,
        source_path,
        parsed,
    )
}

pub(super) fn parse_kimi_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::kimi::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Kimi, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Kimi,
        source_path,
        parsed,
    )
}

pub(super) fn parse_zcode_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::zcode::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Zcode, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Zcode,
        source_path,
        parsed,
    )
}

pub(super) fn parse_kilocode_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::kilocode::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Kilocode, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Kilocode,
        source_path,
        parsed,
    )
}

pub(super) fn parse_goose_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::goose::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Goose, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Goose,
        source_path,
        parsed,
    )
}

pub(super) fn parse_bob_task(
    task: &FileTask,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = match crate::sources::bob::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Bob, 1);
            tx_record.send(record)
        },
    ) {
        Ok(parsed) => parsed,
        // A changed task is scheduled for a delete-first replay. Skipping it now would
        // publish the deletion without its replacement, so the task fails instead: the
        // refresh isolates it without deleting anything, and the indexed records survive
        // until the database reads again. A brand-new task has nothing to lose and simply
        // waits for the next refresh.
        Err(error) if task.delete_first() && is_not_found(&error) => {
            return Err(anyhow!(
                "Bob task {} became unreadable during its replay; its indexed records are kept ({error:#})",
                task.path.display()
            ));
        }
        Err(error) => return Err(error),
    };
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Bob,
        source_path,
        parsed,
    )
}

pub(super) fn parse_codex_session(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let (mut parsed, metadata_offsets) =
        crate::sources::codex::parse_index_records_with_metadata_offsets(
            &task.path,
            crate::sources::IndexParseState {
                offset: task.offset,
                turn_id: task.turn_id,
                legacy_turn_id: task.legacy_turn_id,
                pending_tool_calls: task.pending_tool_calls.clone(),
            },
            include_reasoning,
            next_doc_id,
            task.codex_metadata_offsets.as_deref(),
            |record| {
                progress.add_produced(SourceKind::Codex, 1);
                tx_record.send(record)
            },
        )?;
    let metadata_offsets = if crate::sources::codex::is_compressed_rollout(&task.path) {
        // Offsets into the decoded text cannot be compared with the compressed file's size,
        // so the checkpoint keeps that size as its change marker and nothing to resume from.
        parsed.offset = task.size;
        None
    } else {
        Some(metadata_offsets)
    };
    finish_source_parse_with_codex_metadata(
        task,
        tx_update,
        progress,
        SourceKind::Codex,
        source_path,
        parsed,
        metadata_offsets,
    )
}

pub(super) fn parse_codex_history(
    task: &FileTask,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    session_ids: &HashSet<String>,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::codex::parse_history_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        session_ids,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Codex, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Codex,
        source_path,
        parsed,
    )
}

pub(super) fn finish_source_parse(
    task: &FileTask,
    tx_update: &Sender<FileUpdate>,
    progress: &Arc<Progress>,
    source: SourceKind,
    source_path: String,
    parsed: crate::sources::IndexParseOutput,
) -> Result<()> {
    finish_parsed_source(
        task,
        tx_update,
        progress,
        source,
        source_path,
        parsed,
        None,
        None,
    )
}

pub(super) fn finish_source_parse_with_codex_metadata(
    task: &FileTask,
    tx_update: &Sender<FileUpdate>,
    progress: &Arc<Progress>,
    source: SourceKind,
    source_path: String,
    parsed: crate::sources::IndexParseOutput,
    codex_metadata_offsets: Option<Vec<u64>>,
) -> Result<()> {
    finish_parsed_source(
        task,
        tx_update,
        progress,
        source,
        source_path,
        parsed,
        codex_metadata_offsets,
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "one checkpoint assembled from independent parser outputs"
)]
fn finish_parsed_source(
    task: &FileTask,
    tx_update: &Sender<FileUpdate>,
    progress: &Arc<Progress>,
    source: SourceKind,
    source_path: String,
    parsed: crate::sources::IndexParseOutput,
    codex_metadata_offsets: Option<Vec<u64>>,
    background_session: Option<bool>,
) -> Result<()> {
    progress.add_parsed_bytes(source, parsed.offset.saturating_sub(task.offset));
    progress.add_files_done(source, 1);
    let mut state = completed_file_state(
        task,
        parsed.offset,
        parsed.turn_id,
        parsed.legacy_turn_id,
        parsed.pending_tool_calls,
    );
    state.codex_metadata_offsets = codex_metadata_offsets;
    if source == SourceKind::Claude {
        state.claude_background = background_session;
    }
    tx_update.send(FileUpdate {
        source,
        session_cwd: parsed.session_cwd,
        path: source_path,
        state,
        session_id: parsed.session_id,
        diagnostics: parsed.diagnostics,
    })?;
    Ok(())
}
pub(super) fn parse_opencode_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
    opencode_session_links: &HashMap<PathBuf, crate::sources::opencode::SessionLinks>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::opencode::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        opencode_session_links,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Opencode, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Opencode,
        source_path,
        parsed,
    )
}

pub(super) fn parse_jcode_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::jcode::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Jcode, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Jcode,
        source_path,
        parsed,
    )
}

pub(super) fn parse_muse_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::muse::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Muse, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Muse,
        source_path,
        parsed,
    )
}

pub(super) fn parse_cursor_file(
    task: &FileTask,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::cursor::parse_index_records(
        &task.path,
        task.mtime,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Cursor, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Cursor,
        source_path,
        parsed,
    )
}
pub(super) fn parse_pi_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::pi::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Pi, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Pi,
        source_path,
        parsed,
    )
}
pub(super) fn parse_omp_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::omp::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Omp, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Omp,
        source_path,
        parsed,
    )
}
pub(super) fn parse_openclaw_file(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let mut parsed = crate::sources::openclaw::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::OpenClaw, 1);
            tx_record.send(record)
        },
    )?;
    // A window is replayed as a unit. Its physical event bytes can differ
    // from the JSONL projection (rewritten headers, whitespace, newlines).
    if crate::sources::openclaw::split_virtual_path(&task.path).is_some() {
        parsed.offset = task.size;
    }
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::OpenClaw,
        source_path,
        parsed,
    )
}
pub(super) fn parse_copilot_session(
    task: &FileTask,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::copilot::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Copilot, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Copilot,
        source_path,
        parsed,
    )
}

pub(super) fn parse_grok_session(
    task: &FileTask,
    include_reasoning: bool,
    tx_record: &RecordSender,
    tx_update: &Sender<FileUpdate>,
    next_doc_id: &AtomicU64,
    progress: &Arc<Progress>,
) -> Result<()> {
    let source_path = task.path.to_string_lossy().to_string();
    let parsed = crate::sources::grok::parse_index_records(
        &task.path,
        crate::sources::IndexParseState {
            offset: task.offset,
            turn_id: task.turn_id,
            legacy_turn_id: task.legacy_turn_id,
            pending_tool_calls: task.pending_tool_calls.clone(),
        },
        include_reasoning,
        next_doc_id,
        |record| {
            progress.add_produced(SourceKind::Grok, 1);
            tx_record.send(record)
        },
    )?;
    finish_source_parse(
        task,
        tx_update,
        progress,
        SourceKind::Grok,
        source_path,
        parsed,
    )
}
pub(super) fn flush_embeddings(
    buffer: &mut Vec<(u64, String, SourceKind)>,
    embedder: &mut EmbedderHandle,
    vindex: &mut crate::vector::VectorIndex,
    progress: &Arc<Progress>,
) -> Result<usize> {
    if buffer.is_empty() {
        return Ok(0);
    }

    // Prepare texts for batch embedding
    let items: Vec<(u64, String, SourceKind)> = buffer
        .drain(..)
        .map(|(doc_id, text, source)| (doc_id, truncate_for_embedding(text), source))
        .filter(|(_, text, _)| !text.trim().is_empty())
        .collect();

    if items.is_empty() {
        return Ok(0);
    }

    // Batch embed all texts at once (ONNX Runtime handles internal parallelism)
    let texts: Vec<&str> = items.iter().map(|(_, text, _)| text.as_str()).collect();
    let embeddings = embedder.embed_texts(&texts)?;

    // Add embeddings to index
    let mut count = 0;
    for ((doc_id, _, source), vec) in items.iter().zip(embeddings.iter()) {
        vindex.add(*doc_id, vec)?;
        progress.sub_embed_pending(*source, 1);
        progress.add_embedded(*source, 1);
        count += 1;
    }
    Ok(count)
}

pub(super) fn compute_totals(tasks: &[FileTask]) -> [u64; SOURCE_COUNT] {
    let mut totals = [0u64; SOURCE_COUNT];
    for task in tasks {
        let remaining = task.size.saturating_sub(task.offset);
        totals[task.source.idx()] += remaining;
    }
    totals
}

pub(super) fn compute_file_totals(tasks: &[FileTask]) -> [u64; SOURCE_COUNT] {
    let mut totals = [0u64; SOURCE_COUNT];
    for task in tasks {
        totals[task.source.idx()] += 1;
    }
    totals
}

pub(super) fn truncate_for_embedding(mut text: String) -> String {
    if text.len() <= EMBED_MAX_CHARS {
        return text;
    }
    let mut end = EMBED_MAX_CHARS.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text
}

pub(super) fn limit_record_tool_content(
    record: &mut Record,
    limits: IndexedToolContentLimits,
) -> (bool, bool) {
    let original_input_len = record.tool_input.as_ref().map(String::len);
    let original_output_len = record.tool_output.as_ref().map(String::len);
    let text_limit = match record.role.as_str() {
        "tool_use" => Some(limits.input_bytes),
        "tool_result" => Some(limits.output_bytes),
        _ if record.tool_output.is_some() => Some(limits.output_bytes),
        _ if record.tool_input.is_some() => Some(limits.input_bytes),
        _ => None,
    };
    if let Some(max_bytes) = text_limit {
        truncate_for_index(&mut record.text, max_bytes);
    }
    if let Some(tool_input) = record.tool_input.as_mut() {
        truncate_for_index(tool_input, limits.input_bytes);
    }
    if let Some(tool_output) = record.tool_output.as_mut() {
        truncate_for_index(tool_output, limits.output_bytes);
    }
    (
        original_input_len
            .zip(record.tool_input.as_ref().map(String::len))
            .is_some_and(|(before, after)| after < before),
        original_output_len
            .zip(record.tool_output.as_ref().map(String::len))
            .is_some_and(|(before, after)| after < before),
    )
}

pub(super) fn truncate_for_index(text: &mut String, max_bytes: usize) {
    if text.len() <= max_bytes {
        return;
    }

    let original_len = text.len();
    let mut marker = truncation_marker(original_len);
    let (head_end, tail_start) = loop {
        let retained_bytes = max_bytes.saturating_sub(marker.len());
        let head_target = retained_bytes.saturating_mul(RETAINED_HEAD_PERCENT) / 100;
        let head_end = char_boundary_at_or_before(text, head_target);
        let tail_target = retained_bytes.saturating_sub(head_end);
        let tail_start = char_boundary_at_or_after(text, original_len.saturating_sub(tail_target));
        let omitted_bytes = tail_start.saturating_sub(head_end);
        let updated_marker = truncation_marker(omitted_bytes);
        if updated_marker.len() == marker.len() {
            marker = updated_marker;
            break (head_end, tail_start);
        }
        marker = updated_marker;
    };

    let tail = text[tail_start..].to_string();
    text.truncate(head_end);
    text.push_str(&marker);
    text.push_str(&tail);
}

pub(super) fn char_boundary_at_or_before(text: &str, mut position: usize) -> usize {
    position = position.min(text.len());
    while position > 0 && !text.is_char_boundary(position) {
        position -= 1;
    }
    position
}

pub(super) fn char_boundary_at_or_after(text: &str, mut position: usize) -> usize {
    position = position.min(text.len());
    while position < text.len() && !text.is_char_boundary(position) {
        position += 1;
    }
    position
}

pub(super) fn truncation_marker(omitted_bytes: usize) -> String {
    format!("\n\n[... {omitted_bytes} bytes truncated ...]\n\n")
}

pub(super) fn is_embedding_role(role: &str) -> bool {
    role == "user" || role == "assistant"
}

pub(super) struct ParserContext<'a> {
    pub pool: &'a rayon::ThreadPool,
    pub options: &'a IngestOptions,
    pub records: &'a RecordSender,
    pub updates: &'a Sender<FileUpdate>,
    pub next_id: &'a AtomicU64,
    pub progress: &'a Arc<Progress>,
    pub session_ids: &'a HashSet<String>,
    pub opencode_links: &'a HashMap<PathBuf, crate::sources::opencode::SessionLinks>,
    pub pinned: &'a HashSet<PathBuf>,
    pub retires_records: bool,
}

impl ParserContext<'_> {
    /// Parse every task. A task that fails or panics is isolated and returned unless it is
    /// pinned, in which case its error fails the whole parse.
    pub fn parse(
        &self,
        tasks: &[FileTask],
        skipped: &AtomicUsize,
    ) -> Result<Vec<failures::ParseFailure>> {
        let isolated = Mutex::new(Vec::new());
        let parse = |task: &FileTask| {
            crate::profiling::span!("ingest.parse_file");
            let result = catch_parser_panic(|| match task.source {
                SourceKind::Claude => parse_claude_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Codex => {
                    if crate::sources::codex::is_history_path(&task.path) {
                        parse_codex_history(
                            task,
                            self.records,
                            self.updates,
                            self.next_id,
                            self.session_ids,
                            self.progress,
                        )
                    } else {
                        parse_codex_session(
                            task,
                            self.options.include_reasoning,
                            self.records,
                            self.updates,
                            self.next_id,
                            self.progress,
                        )
                    }
                }
                SourceKind::Opencode => parse_opencode_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                    self.opencode_links,
                ),
                SourceKind::Omp => parse_omp_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Cursor => parse_cursor_file(
                    task,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Pi => parse_pi_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::OpenClaw => parse_openclaw_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Copilot => parse_copilot_session(
                    task,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Grok => parse_grok_session(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Hermes => parse_hermes_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Jcode => parse_jcode_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Muse => parse_muse_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Antigravity => parse_antigravity_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Bob => parse_bob_task(
                    task,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Zcode => parse_zcode_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Kilocode => parse_kilocode_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Chatgpt | SourceKind::ClaudeAi => {
                    let parsed = crate::browser_history::parse_index_records(
                        &task.path,
                        self.options.include_reasoning,
                        self.next_id,
                        |record| {
                            self.progress.add_produced(task.source, 1);
                            self.records.send(record)
                        },
                    )?;
                    finish_source_parse(
                        task,
                        self.updates,
                        self.progress,
                        task.source,
                        task.path.to_string_lossy().into_owned(),
                        parsed,
                    )
                }
                SourceKind::Goose => parse_goose_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Kiro => parse_kiro_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
                SourceKind::Kimi => parse_kimi_file(
                    task,
                    self.options.include_reasoning,
                    self.records,
                    self.updates,
                    self.next_id,
                    self.progress,
                ),
            });
            let pinned = self.pinned.contains(&task.path);
            let allow_skip = !pinned && !self.retires_records;
            match finish_file_task(task, self.progress, skipped, allow_skip, result) {
                Err(error) if !pinned => {
                    self.progress.add_files_done(task.source, 1);
                    isolated
                        .lock()
                        .unwrap()
                        .push(failures::ParseFailure::new(task, &error));
                    Ok(())
                }
                result => result,
            }
        };
        if tasks.len() <= 1 {
            tasks.iter().try_for_each(parse)?;
        } else {
            self.pool
                .install(|| tasks.par_iter().with_max_len(1).try_for_each(parse))?;
        }
        Ok(isolated.into_inner().unwrap())
    }
}

/// Turn a parser panic into an error, so one malformed transcript cannot unwind through the
/// parser pool and abort the refresh.
pub(super) fn catch_parser_panic(parse: impl FnOnce() -> Result<()>) -> Result<()> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(parse)).unwrap_or_else(|panic| {
        let message = panic
            .downcast_ref::<&str>()
            .map(|message| message.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "non-string panic payload".to_string());
        Err(anyhow!("parser panicked: {message}"))
    })
}

pub(super) fn finish_file_task(
    task: &FileTask,
    progress: &Progress,
    skipped: &AtomicUsize,
    allow_skip: bool,
    result: Result<()>,
) -> Result<()> {
    match result {
        Ok(()) => Ok(()),
        // A standalone transcript can rotate after discovery. During recovery
        // or replacement, skipping its parse could publish just the deletion.
        Err(error)
            if allow_skip
                && is_not_found(&error)
                && task.claude_agent_copies.is_empty()
                && discovery::absent_from_readable_parent(&task.path) =>
        {
            progress.add_files_done(task.source, 1);
            skipped.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
        Err(error) => Err(error).with_context(|| {
            format!(
                "failed to parse {} transcript {}",
                task.source.label(),
                task.path.display()
            )
        }),
    }
}

pub(super) fn completed_file_state(
    task: &FileTask,
    offset: u64,
    turn_id: u32,
    legacy_turn_id: Option<u32>,
    pending_tool_calls: HashMap<String, PendingToolCall>,
) -> FileState {
    FileState {
        size: task.size,
        mtime: task.mtime,
        offset,
        turn_id,
        legacy_turn_id,
        parser_version: task.parser_version,
        pending_tool_calls,
        identity: task.identity.clone(),
        codex_metadata_offsets: None,
        claude_background: task.claude_background,
    }
}

#[derive(Clone)]
pub(super) struct RecordSender {
    sender: Sender<Record>,
    limits: IndexedToolContentLimits,
    diagnostics: Arc<Mutex<crate::sources::ParseDiagnostics>>,
    redactor: Arc<crate::redact::Redactor>,
    verdicts: Arc<crate::redact::ToolVerdicts>,
}

impl RecordSender {
    #[cfg(test)]
    pub(super) fn new(sender: Sender<Record>, limits: IndexedToolContentLimits) -> Self {
        Self::with_diagnostics(
            sender,
            limits,
            Arc::new(Mutex::new(crate::sources::ParseDiagnostics::default())),
            Arc::new(crate::redact::Redactor::disabled()),
        )
    }

    pub(super) fn with_diagnostics(
        sender: Sender<Record>,
        limits: IndexedToolContentLimits,
        diagnostics: Arc<Mutex<crate::sources::ParseDiagnostics>>,
        redactor: Arc<crate::redact::Redactor>,
    ) -> Self {
        Self {
            sender,
            limits,
            diagnostics,
            redactor,
            verdicts: Arc::default(),
        }
    }

    /// Withheld-output verdicts of tool calls whose results this ingest has not sent yet.
    pub(super) fn verdicts(&self) -> Arc<crate::redact::ToolVerdicts> {
        self.verdicts.clone()
    }

    pub(super) fn send(&self, mut record: Record) -> Result<()> {
        // Redact the whole field before clipping, so no secret survives split by the marker.
        let redaction = self.redactor.redact_record(&mut record, &self.verdicts);
        let (input_truncated, output_truncated) =
            limit_record_tool_content(&mut record, self.limits);
        if input_truncated || output_truncated || !redaction.is_empty() {
            let mut diagnostics = self.diagnostics.lock().unwrap();
            diagnostics.truncated_tool_inputs += u64::from(input_truncated);
            diagnostics.truncated_tool_outputs += u64::from(output_truncated);
            diagnostics.redacted_secrets += redaction.secrets;
            diagnostics.redaction_timeouts += redaction.timeouts;
            diagnostics.withheld_tool_inputs += redaction.withheld_inputs;
            diagnostics.withheld_tool_outputs += redaction.withheld_outputs;
        }
        self.sender.send(record)?;
        Ok(())
    }
}

pub(super) fn prehydrate_opencode_database(
    path: &Path,
    scan: &crate::sources::opencode::DatabaseScan,
    session_ids: &[String],
    next_doc_id: &AtomicU64,
    state_dir: &Path,
) -> Result<PreparedOpencodeDatabase> {
    crate::profiling::span!("opencode.hydrate");
    let mut spool = tempfile::Builder::new()
        .prefix(OPENCODE_SPOOL_PREFIX)
        .tempfile_in(state_dir)
        .with_context(|| format!("create OpenCode hydration spool in {}", state_dir.display()))?;
    let mut diagnostics = crate::sources::ParseDiagnostics::default();
    let connection = crate::sources::opencode::open_database_for_sessions(path)?;
    let mut writer = std::io::BufWriter::new(spool.as_file_mut());
    {
        let mut emit = |record: Record| -> Result<()> {
            serde_json::to_writer(&mut writer, &record)?;
            writer.write_all(b"\n")?;
            Ok(())
        };
        for session_id in session_ids {
            // Per-session dispatch: v2 sessions hydrate only from `session_message`, everything
            // else from the v1 projection.  The connection and schema are shared for the whole
            // database.
            let output = if scan.v2_session_ids.contains(session_id) {
                crate::sources::opencode::parse_session_records_v2(
                    &connection,
                    path,
                    session_id,
                    crate::sources::IndexParseState::default(),
                    next_doc_id,
                    &mut emit,
                )
            } else {
                crate::sources::opencode::parse_session_records(
                    &connection,
                    path,
                    session_id,
                    crate::sources::IndexParseState::default(),
                    next_doc_id,
                    &mut emit,
                )
            }
            .with_context(|| {
                format!(
                    "hydrate OpenCode session `{session_id}` from {}",
                    path.display()
                )
            })?;
            diagnostics.merge(output.diagnostics);
        }
    }
    writer.flush()?;
    drop(writer);
    Ok(PreparedOpencodeDatabase {
        path: path.to_path_buf(),
        scan: scan.clone(),
        spool,
        diagnostics,
    })
}

pub(super) fn cleanup_opencode_spools(state_dir: &Path) -> Result<()> {
    let entries = match std::fs::read_dir(state_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(OPENCODE_SPOOL_PREFIX)
            && entry.file_type()?.is_file()
        {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

pub(super) fn replay_opencode_spool(
    spool: &mut tempfile::NamedTempFile,
    tx_record: &RecordSender,
    database_path: &Path,
    owned_session_ids: &HashSet<String>,
    progress: &Progress,
) -> Result<()> {
    spool.as_file_mut().seek(SeekFrom::Start(0))?;
    let reader = BufReader::new(spool.as_file_mut());
    for line in reader.lines() {
        let line = line.with_context(|| {
            format!(
                "read OpenCode hydration spool for {}",
                database_path.display()
            )
        })?;
        let record = serde_json::from_str::<Record>(&line).with_context(|| {
            format!(
                "decode OpenCode hydration spool for {}",
                database_path.display()
            )
        })?;
        if owned_session_ids.contains(&record.session_id) {
            progress.add_produced(SourceKind::Opencode, 1);
            tx_record.send(record)?;
        }
    }
    Ok(())
}

pub(super) fn record_channel() -> (Sender<Record>, Receiver<Record>) {
    bounded(RECORD_CHANNEL_CAPACITY)
}

pub(super) fn parser_thread_pool() -> Result<rayon::ThreadPool> {
    build_parser_thread_pool(
        std::thread::available_parallelism().map_or(1, |count| count.get().min(8)),
    )
}

pub(super) fn build_parser_thread_pool(num_threads: usize) -> Result<rayon::ThreadPool> {
    rayon::ThreadPoolBuilder::new()
        .num_threads(num_threads.max(1))
        .thread_name(|index| format!("memex-parser-{index}"))
        .build()
        .context("build parser thread pool")
}

pub(super) fn refresh_memories(
    paths: &Paths,
    options: &IngestOptions,
    repositories: &crate::repository::RepositoryResolver,
) -> Result<()> {
    crate::profiling::span!("memory.refresh");
    let mut enabled_sources = HashSet::new();
    if !options.claude_sources.is_empty() {
        enabled_sources.insert(SourceKind::Claude);
    }
    if options.include_codex {
        enabled_sources.insert(SourceKind::Codex);
    }
    let discovery = crate::memory::MemoryDiscoveryOptions {
        claude_project_roots: options.claude_sources.clone(),
        codex_homes: if options.include_codex {
            options.extra_paths.roots(SourceKind::Codex)
        } else {
            Vec::new()
        },
        enabled_sources,
        exclude_patterns: options.exclude_patterns.clone(),
    };
    let store = crate::memory::MemoryStore::new(paths.root.join("memory/documents.json"));
    let report = store.refresh_with_repositories(&discovery, repositories)?;
    if report.changed && (report.document_count > 0 || report.deleted > 0) {
        eprintln!(
            "memory index: {} documents, {} sections ({} updated, {} deleted, {} stale)",
            report.document_count,
            report.section_count,
            report.parsed,
            report.deleted,
            report.stale_count,
        );
    }
    for failure in &report.failures {
        eprintln!(
            "memory index: {}: {}",
            failure.path.display(),
            failure.error
        );
    }
    if options.embeddings {
        // Never wait for another embedding writer: a search-triggered refresh would stall
        // behind a whole backfill. Skipped sections are embedded by the next refresh that
        // finds the lease free, or by `memex embed`, which the daemon's embedding worker
        // reruns whenever the memory snapshot changes.
        let _embedding_lease =
            match IngestLease::try_acquire_embedding(paths, "ingest-memory-vectors")? {
                crate::lease::LeaseAttempt::Acquired(lease) => lease,
                crate::lease::LeaseAttempt::Busy(_) => return Ok(()),
            };
        let count = crate::memory_search::embed_memory(
            paths,
            &options.model,
            &options.embed_runtime,
            None,
        )?;
        if count > 0 {
            eprintln!("memory index: embedded {count} sections");
        }
    }
    Ok(())
}

/// Exclude even a first backfill before checking for a vector store. A worker
/// starting during a replacement would otherwise embed the retired snapshot.
pub(super) fn vector_publication_lease(
    paths: &Paths,
    writes_vectors: bool,
    retires_records: bool,
) -> Result<(Option<IngestLease>, bool)> {
    if !writes_vectors && !retires_records {
        return Ok((None, false));
    }
    let lease = match IngestLease::try_acquire_embedding(paths, "ingest-vectors")? {
        crate::lease::LeaseAttempt::Acquired(lease) => lease,
        crate::lease::LeaseAttempt::Busy(_) => return Err(crate::lease::EmbeddingBusy.into()),
    };
    let publish = writes_vectors || crate::vector::VectorIndex::exists(&paths.vectors);
    Ok((Some(lease), publish))
}

pub(super) fn execute_refresh(
    prepared: discovery::PreparedRefresh,
    paths: &Paths,
    index: &SearchIndex,
    options: &IngestOptions,
    repositories: Arc<crate::repository::RepositoryResolver>,
    pool: &rayon::ThreadPool,
) -> Result<IngestReport> {
    let discovery::PreparedRefresh {
        full_scan,
        scan_cache,
        mut state,
        recovering_pending_ingest,
        empty_index_rebuild,
        next_doc_id,
        mut tasks,
        files_scanned,
        files_skipped,
        total_bytes,
        session_ids,
        deferred_pending_scopes,
        mut opencode_ready_databases,
        opencode_ready_owned_sessions,
        opencode_diagnostics,
        opencode_scope_targets,
        opencode_session_cwds,
        opencode_session_links,
        recover_embeddings,
        reconcile_pending_vector_ids,
        delete_paths,
        vector_delete_paths,
        installed_opencode_states,
        opencode_database_state_changed,
        identities_changed,
        selection: _,
        deferred_paths: _,
        settled_failures: _,
        pinned_paths,
    } = prepared;
    let totals = compute_totals(&tasks);
    let file_totals = compute_file_totals(&tasks);
    let analytics_db = analytics_path(&paths.state);
    // A replacement or empty index cannot inherit a complete catalog from its
    // predecessor: moved paths would survive as rows with no indexed records, and
    // reparsed messages would be added to the old counts.
    let analytics_needs_backfill = empty_index_rebuild
        || recovering_pending_ingest
        || if index.doc_count()? == 0 {
            AnalyticsStore::is_ready(&analytics_db)
        } else {
            !AnalyticsStore::is_complete(&analytics_db)
        };
    if analytics_needs_backfill {
        // Persist this before publishing any new index record, so recovery retries
        // reconciliation even when interrupted before the backfill starts.
        AnalyticsStore::open(&analytics_db)?.mark_incomplete()?;
    }
    let source_changes = !tasks.is_empty()
        || !delete_paths.is_empty()
        || !opencode_scope_targets.is_empty()
        || opencode_ready_databases
            .iter()
            .any(|database| !database.scan.dirty_session_ids.is_empty());
    let vector_work = recover_embeddings
        || reconcile_pending_vector_ids
        || (full_scan && !source_changes && !can_skip_noop_index(paths, index, options)?);
    let decision = plan::decide_refresh(plan::RefreshFacts {
        source_changes,
        vector_work,
        checkpoint_changes: recovering_pending_ingest
            || empty_index_rebuild
            || identities_changed
            || opencode_database_state_changed
            || analytics_needs_backfill,
    });
    if decision != plan::RefreshDecision::Publish {
        if analytics_needs_backfill {
            backfill_from_index_with_repositories(&analytics_db, index, repositories.clone())?;
        }
        crate::profiling::count!("ingest.noop_returns", 1);
        index.publish_generation_if_uninitialized()?;
        state.opencode_databases = installed_opencode_states;
        let cache = updated_scan_cache(scan_cache, files_scanned, total_bytes, full_scan);
        let pending = if recovering_pending_ingest {
            finalized_pending_ingest(&deferred_pending_scopes, state.next_doc_id)
        } else {
            PendingChange::Keep
        };
        state.commit_final(cache, pending)?;
        return Ok(IngestReport {
            records_added: 0,
            records_embedded: 0,
            files_scanned,
            files_skipped,
            // Discovery diagnostics (an unreadable database, say) matter most when
            // nothing else changed.
            diagnostics: opencode_diagnostics,
            ..IngestReport::default()
        });
    }

    let mut vector_migration = vector_migration(&paths.vectors, &tasks, &options.model);
    if recover_embeddings
        && !options.embeddings
        && crate::vector::VectorIndex::exists(&paths.vectors)
        && let Some(model) = crate::vector::VectorIndex::open(&paths.vectors)?
            .model()
            .and_then(|model| ModelChoice::parse(model).ok())
    {
        vector_migration.model = model;
    }
    let mut embedding_recovery = recover_embeddings;
    if vector_migration.model.is_remote() && options.embed_runtime.remote.is_none() {
        if options.embeddings {
            // The configured local model replaces the remote vectors.
            vector_migration.model = options.model.clone();
        } else {
            static REMOTE_VECTORS_WARNING: std::sync::Once = std::sync::Once::new();
            REMOTE_VECTORS_WARNING.call_once(|| {
                eprintln!(
                    "warning: vectors use remote embedding model {}, which cannot be maintained \
                     without a remote endpoint; skipping embedding",
                    vector_migration.model.identity()
                );
            });
            // Re-parsed and deleted files still lose their vectors through
            // `vector_delete_paths`, and their records get new doc IDs, so no stale
            // vector stays reachable; `memex embed` with an endpoint fills the gap.
            vector_migration.rebuild = false;
            embedding_recovery = false;
        }
    }
    let embeddings = options.embeddings || vector_migration.rebuild || embedding_recovery;
    let existing_records_change = !delete_paths.is_empty() || !opencode_scope_targets.is_empty();
    let (_embedding_lease, vector_publication) = vector_publication_lease(
        paths,
        embeddings || reconcile_pending_vector_ids,
        existing_records_change,
    )?;
    let progress = Arc::new(Progress::new(totals, file_totals, embeddings));

    let (raw_tx_record, rx_record) = record_channel();
    let shared_diagnostics = Arc::new(Mutex::new(crate::sources::ParseDiagnostics::default()));
    shared_diagnostics
        .lock()
        .unwrap()
        .merge(opencode_diagnostics);
    let tx_record = RecordSender::with_diagnostics(
        raw_tx_record,
        options.tool_content_limits,
        shared_diagnostics.clone(),
        options.redaction.clone(),
    );
    let verdicts = tx_record.verdicts();
    for task in &tasks {
        verdicts.seed(&task.path.to_string_lossy(), &task.pending_tool_calls);
    }
    let (tx_update, rx_update) = unbounded::<FileUpdate>();

    let mut affected_paths = delete_paths.clone();
    affected_paths.extend(
        tasks
            .iter()
            .map(|task| task.path.to_string_lossy().to_string()),
    );
    affected_paths.sort();
    affected_paths.dedup();
    let pending_scopes = pending_scope_union(&opencode_scope_targets, &deferred_pending_scopes);
    let mut pending_ingest = PendingIngest {
        next_doc_id: state.next_doc_id,
        source_paths: affected_paths,
        vector_delete_paths: vector_delete_paths.iter().cloned().collect(),
        session_scopes: pending_scopes,
        vector_publication,
        embedding_publication: Some(embeddings),
    };

    let input_bytes = if tasks.iter().any(|task| task.source == SourceKind::Opencode) {
        None
    } else {
        let mut bytes = totals
            .iter()
            .fold(0u64, |total, bytes| total.saturating_add(*bytes));
        for database in &opencode_ready_databases {
            bytes = bytes.saturating_add(database.spool.as_file().metadata()?.len());
        }
        Some(bytes)
    };
    let writer_index = index.clone();
    let writer_ctx = WriterContext {
        paths: paths.clone(),
        input_bytes,
        embedding_budget: options.embedding_budget,
        embeddings,
        do_backfill_embeddings: options.backfill_embeddings
            || vector_migration.rebuild
            || embedding_recovery
            || (embeddings && vector_work),
        reset_vector_store: vector_migration.rebuild,
        progress: progress.clone(),
        model: vector_migration.model,
        embed_runtime: options.embed_runtime.clone(),
        tool_content_limits: options.tool_content_limits,
        reconcile_vector_ids: reconcile_pending_vector_ids,
        scope_targets: opencode_scope_targets.clone(),
        opencode_session_cwds: opencode_session_cwds.clone(),
        repositories: repositories.clone(),
        codex_metadata_checkpoints: tasks
            .iter()
            .filter_map(|task| {
                task.codex_metadata_offsets.as_ref().map(|offsets| {
                    (
                        task.path.to_string_lossy().into_owned(),
                        (task.offset, offsets.clone()),
                    )
                })
            })
            .collect(),
        vector_delete_paths,
    };
    let (decision_tx, decision_rx) = bounded(1);
    let writer_handle = std::thread::spawn(move || {
        writer_loop(
            writer_index,
            rx_record,
            decision_rx,
            delete_paths,
            writer_ctx,
        )
    });

    let parse_skipped = AtomicUsize::new(0);
    let parser = execution::ParserContext {
        pool,
        options,
        records: &tx_record,
        updates: &tx_update,
        next_id: &next_doc_id,
        progress: &progress,
        session_ids: &session_ids,
        opencode_links: &opencode_session_links,
        pinned: &pinned_paths,
        retires_records: existing_records_change,
    };
    // Largest remaining inputs first: one big transcript must not become the parse tail.
    tasks.sort_by_key(|task| std::cmp::Reverse(task.size.saturating_sub(task.offset)));
    let (parser_result, isolated) = match parser.parse(&tasks, &parse_skipped) {
        Ok(isolated) => (Ok(()), isolated),
        Err(error) => (Err(error), Vec::new()),
    };
    // Isolated failures cancel this attempt before anything is published; the caller retries
    // without the failing files, so the remaining work here would be discarded anyway.
    let parser_result = parser_result.and_then(|_| {
        if !isolated.is_empty() {
            return Ok(());
        }
        for database in &mut opencode_ready_databases {
            let path = database.path.to_string_lossy().to_string();
            let owned_session_ids = opencode_ready_owned_sessions
                .get(&path)
                .cloned()
                .unwrap_or_default();
            replay_opencode_spool(
                &mut database.spool,
                &tx_record,
                &database.path,
                &owned_session_ids,
                &progress,
            )?;
        }
        Ok(())
    });

    drop(tx_record);
    drop(tx_update);

    // Parsers are done; what follows is commit/merge/publish plus analytics
    // and state writes, none of which is per-source work. Keep one spinner
    // visible so the tail doesn't read as hung.
    let tail = progress.tail_spinner("committing index…");
    pending_ingest.next_doc_id = next_doc_id.load(Ordering::SeqCst);
    let needs_publication = existing_records_change
        || embeddings
        || recover_embeddings
        || reconcile_pending_vector_ids
        || next_doc_id.load(Ordering::SeqCst) != state.next_doc_id;
    // A cancelled attempt mutates nothing, so it needs no publication intent; writing one would
    // force the next refresh to replay every affected path from scratch.
    let publish = parser_result.is_ok() && isolated.is_empty();
    let pending_update_error = if needs_publication && publish {
        state
            .commit_intent(&pending_ingest)
            .context("prepare ingest publication intent")
            .err()
    } else {
        None
    };
    // Parsers have finished and dropped their sender, so this drains completely.
    let updates = rx_update.iter().collect::<Vec<_>>();
    let decision = if publish && pending_update_error.is_none() {
        #[cfg(test)]
        if needs_publication {
            super::tests::protocol_replay::boundary("analytics");
        }
        WriterDecision::Commit {
            session_cwds: updates
                .iter()
                .filter_map(|update| {
                    Some(SessionCwd {
                        source: update.source,
                        source_path: update.path.clone(),
                        session_id: update.session_id.clone()?,
                        cwd: update.session_cwd.clone()?,
                    })
                })
                .collect(),
        }
    } else {
        WriterDecision::Cancel
    };
    // A failed writer may have already closed the channel. Joining below keeps that root cause.
    let _ = decision_tx.send(decision);
    #[cfg(feature = "profiling")]
    let writer_wait_profile = crate::profiling::Scope::enter("ingest.writer_wait");
    let writer_result = writer_handle.join().map_err(|_| {
        tail.finish_and_clear();
        anyhow!("writer thread panicked")
    })?;
    #[cfg(feature = "profiling")]
    drop(writer_wait_profile);
    progress.finish();
    tail.set_message("updating analytics…");
    let outcome = (|| -> Result<IngestReport> {
        let writer_outcome =
            writer_result.context("index writer stopped before ingestion completed")?;
        parser_result?;
        if !isolated.is_empty() {
            return Err(failures::ParseFailures(isolated).into());
        }
        if let Some(error) = pending_update_error {
            return Err(error);
        }
        let (records_added, records_embedded) = match writer_outcome {
            WriterOutcome::Published {
                records_added,
                records_embedded,
            } => (records_added, records_embedded),
            WriterOutcome::CheckpointsOnly => (0, 0),
            WriterOutcome::Cancelled => {
                return Err(anyhow!(
                    "index writer cancelled a successful ingest publication"
                ));
            }
        };
        if analytics_needs_backfill {
            let published_index = SearchIndex::open_or_create(&paths.index)?;
            backfill_from_index_with_repositories(
                &analytics_db,
                &published_index,
                repositories.clone(),
            )?;
        } else {
            AnalyticsStore::open(&analytics_db)?.mark_complete()?;
        }

        let mut diagnostics = shared_diagnostics.lock().unwrap().clone();
        let mut updated_files = HashMap::new();
        let mut claude_config_dirs = HashSet::new();
        for mut update in updates {
            if update.session_id.is_some()
                && let Some(dir) = crate::resume::claude_config_dir(
                    update.source,
                    &update.path,
                    &options.claude_sources,
                )
            {
                claude_config_dirs.insert(dir);
            }
            verdicts.persist(&update.path, &mut update.state.pending_tool_calls);
            updated_files.insert(update.path.clone(), update.state.clone());
            diagnostics.merge(update.diagnostics);
        }

        for (path, update) in updated_files {
            state.upsert_file(path, update);
        }
        state.opencode_databases = installed_opencode_states;
        state.next_doc_id = next_doc_id.load(Ordering::SeqCst);
        let cache = updated_scan_cache(scan_cache, files_scanned, total_bytes, full_scan);
        let pending = finalized_pending_ingest(&deferred_pending_scopes, state.next_doc_id);
        #[cfg(test)]
        super::tests::protocol_replay::boundary("checkpoint");
        state.commit_final(cache, pending)?;
        #[cfg(test)]
        super::tests::protocol_replay::boundary("idle");

        Ok(IngestReport {
            records_added,
            records_embedded,
            claude_config_dirs,
            files_scanned,
            files_skipped: files_skipped + parse_skipped.load(Ordering::Relaxed),
            diagnostics,
            ..IngestReport::default()
        })
    })();
    tail.finish_and_clear();
    outcome
}
