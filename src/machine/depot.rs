//! Answer federated reads from a depot, in this process and with the same readers and ranking
//! that local history uses.

use super::*;
use crate::sync::{Depot, DepotIndex, SyncTarget, with_depot};
use crate::transfer::{TransferOptions, TransferResult};

/// The machines that published each record of a search. Usually one, but machines can hold
/// copies of the same transcript.
pub(super) type Labels = HashMap<LabelKey, Vec<String>>;
type LabelKey = (crate::types::SourceKind, String, String, u64);

fn label_key(record: &Record) -> LabelKey {
    (
        record.source,
        record.session_id.clone(),
        record.source_path.clone(),
        record.doc_id,
    )
}

/// Identical copies get one machine each.
pub(super) fn take_label(labels: &mut Labels, record: &Record) -> Option<String> {
    labels.get_mut(&label_key(record))?.pop()
}

/// `sync/<name>` asks for one machine.
fn only(machine: &MachineConfig) -> Option<&str> {
    machine.id.split_once('/').map(|(_, name)| name)
}

pub(super) fn search(
    paths: &Paths,
    config: &UserConfig,
    machine: &MachineConfig,
    spec: &SearchSpec,
) -> Result<(Vec<(f32, Record)>, Labels)> {
    with_depot(paths, &config.sync, only(machine), |depot| {
        search_depot(depot, config, spec)
    })
}

pub(super) fn answer(
    paths: &Paths,
    machine: &MachineConfig,
    operation: RpcOperation,
) -> Result<RpcPayload> {
    let config = UserConfig::load(paths)?;
    if let RpcOperation::SessionAssignment { request } = &operation {
        let edits = request.action != crate::session_meta::AssignmentAction::Inspect;
        if edits && !crate::sync::is_trusted(&SyncTarget::resolve(&config.sync)?) {
            bail!(
                "only a machine with a `full` sync token can tag or move other machines' sessions"
            );
        }
    }
    with_depot(paths, &config.sync, only(machine), |depot| {
        answer_from(depot, paths, &config, operation.clone())
    })
}

/// Continue a synced machine's session here, rebuilt from its published records.
pub fn transfer_synced(
    paths: &Paths,
    id: &str,
    options: TransferOptions,
) -> Result<TransferResult> {
    let config = UserConfig::load(paths)?;
    let machine = config
        .machine(id)
        .ok_or_else(|| anyhow!("unknown machine '{id}'"))?;
    if !machine.is_depot() {
        bail!("only synced machines (sync/<name>) can be transferred from; run this on '{id}'");
    }
    let session = options.session_id.clone();
    // Importing must happen once, so only finding the session is retried.
    let conversation = with_depot(paths, &config.sync, only(&machine), |depot| {
        let mut owners = std::collections::BTreeSet::new();
        let mut found = None;
        for shared in depot.indexes()? {
            for address in shared.index.session_addresses(&session)? {
                owners.insert(shared.machine(address));
                found = Some(&shared.index);
            }
        }
        let index = match (found, owners.len()) {
            (Some(index), 1) => index,
            (None, _) => bail!("session '{session}' is not in the depot"),
            _ => bail!(
                "session '{session}' is on several machines ({}); pick one with --machine",
                owners
                    .iter()
                    .map(|name| crate::sync::machine_id(name))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        };
        // Its transcript is on the other machine, so never look for it at the same path here.
        let cwd = depot
            .session_directory(&session)?
            .filter(|directory| directory.is_dir())
            .map_or_else(std::env::current_dir, Ok)?;
        let options = TransferOptions {
            cwd: Some(cwd),
            ..options.clone()
        };
        crate::transfer::load_conversation(index, &options)
    })?;
    crate::transfer::write_conversation(conversation, &options)
}

fn answer_from(
    depot: &Depot,
    paths: &Paths,
    config: &UserConfig,
    operation: RpcOperation,
) -> Result<RpcPayload> {
    let resolve = |selector: &ContextSelector| {
        validate_context_selector(selector)?;
        first(depot, |index| resolve_record(index, selector))
    };
    match operation {
        RpcOperation::Ping => Ok(RpcPayload::Pong {
            version: env!("CARGO_PKG_VERSION").to_string(),
        }),
        RpcOperation::Search { spec } => Ok(RpcPayload::Records {
            records: search_depot(depot, config, &spec)?.0,
        }),
        RpcOperation::Recent {
            limit,
            project_grouping,
        } => {
            let mut records = Vec::new();
            for shared in depot.indexes()? {
                records.extend(shared.index.recent_records(limit)?);
            }
            records.sort_by_key(|record| std::cmp::Reverse(record.ts));
            records.truncate(limit);
            let mut records: Vec<_> = records.into_iter().map(|record| (0.0, record)).collect();
            if project_grouping.is_some() {
                apply_project_grouping(depot.catalog()?, &mut records, project_grouping);
            }
            Ok(RpcPayload::Records { records })
        }
        RpcOperation::Session {
            session_id,
            source_path,
        } => {
            let records = first(depot, |index| {
                let records = records_for_session(index, &session_id, &source_path)?;
                if records.is_empty() {
                    bail!("session '{session_id}' is not in the depot");
                }
                Ok(records)
            })?;
            Ok(RpcPayload::Session {
                context: SessionContext::new(records, &source_path, &session_id, config),
            })
        }
        // Numbers repeat across machines, so an ambiguous one is refused rather than guessed.
        RpcOperation::Show { doc_id } => Ok(RpcPayload::Record {
            record: Box::new(resolve(&ContextSelector::DocId {
                id: doc_id,
                session_id: None,
                source: None,
            })?),
        }),
        RpcOperation::ResolveRecord { selector } => Ok(RpcPayload::Record {
            record: Box::new(resolve(&selector)?),
        }),
        RpcOperation::ReadRecord {
            selector,
            field,
            offset_chars,
            max_chars,
        } => {
            let mut budget = ReadBudget::from_remaining(Some(max_chars));
            let record =
                apply_record_budget(resolve(&selector)?, &mut budget, field, offset_chars)?;
            Ok(RpcPayload::BoundedRecord {
                record: Box::new(record),
            })
        }
        RpcOperation::Context { selector, options } => Ok(RpcPayload::Context {
            context: first(depot, |index| context_records(index, &selector, options))?,
        }),
        RpcOperation::ReadContext {
            selector,
            options,
            offset,
            max_chars,
        } => {
            validate_context_selector(&selector)?;
            let context = first(depot, |index| context_records(index, &selector, options))?;
            Ok(RpcPayload::BoundedContext {
                context: apply_context_budget(context, offset, Some(max_chars))?,
            })
        }
        RpcOperation::SessionPage { request } => Ok(RpcPayload::SessionPage {
            context: session_page(depot, &request)?,
        }),
        RpcOperation::SessionBatch { requests } => Ok(RpcPayload::SessionBatch {
            contexts: session_pages(depot, &requests)?,
        }),
        RpcOperation::ReadSessionPages {
            requests,
            max_chars,
        } => Ok(RpcPayload::BoundedSessionPages {
            pages: apply_session_pages_budget(session_pages(depot, &requests)?, Some(max_chars))?,
        }),
        RpcOperation::Sessions { input } => {
            let operation = RpcOperation::Sessions { input };
            let mut payload = handle_rpc(depot.catalog()?, config, operation)?;
            if let RpcPayload::Sessions { sessions, .. } = &mut payload {
                name_machines(sessions);
            }
            Ok(payload)
        }
        RpcOperation::Projects { .. } | RpcOperation::SessionActivity { .. } => {
            handle_rpc(depot.catalog()?, config, operation)
        }
        RpcOperation::SessionCount { request, query } => {
            let indexes = query.is_some().then(|| search_indexes(depot)).transpose()?;
            Ok(RpcPayload::SessionCount {
                count: crate::cli::collect_session_count_over(
                    depot.catalog()?,
                    request,
                    query,
                    indexes.as_deref(),
                )?,
            })
        }
        RpcOperation::HomeActivity { request, now } => {
            let hourly = match request.metric {
                crate::web::ActivityMetric::Sessions => None,
                crate::web::ActivityMetric::Tokens => Some(depot.usage()?),
            };
            let indexes = (!request.query.is_empty())
                .then(|| search_indexes(depot))
                .transpose()?;
            Ok(RpcPayload::HomeActivity {
                activity: crate::web::raw_activity_payload_over(
                    depot.catalog()?,
                    &request,
                    now,
                    indexes.as_deref(),
                    hourly,
                )?,
            })
        }
        RpcOperation::Usage { spec } => {
            let mut report = usage_report(&hourly_query(depot, &spec)?)?;
            if spec.include_events {
                let note = "each event is the total of one session's hour, not a single request";
                report.warnings.push(note.into());
            }
            Ok(RpcPayload::Usage {
                report: Box::new(report),
            })
        }
        RpcOperation::UsageActivity { spec } => {
            let (points, partial) = usage_activity(&hourly_query(depot, &spec)?)?;
            Ok(RpcPayload::UsageActivity { points, partial })
        }
        RpcOperation::SessionAssignment { request } => Ok(RpcPayload::SessionAssignment {
            report: Box::new(crate::session_meta::apply_synced(
                paths,
                depot.catalog()?,
                &request,
            )?),
        }),
        RpcOperation::Index
        | RpcOperation::MemorySearch { .. }
        | RpcOperation::MemoryRead { .. } => {
            bail!("synced machines index themselves, and do not publish memories")
        }
    }
}

fn search_indexes(depot: &Depot) -> Result<Vec<&SearchIndex>> {
    let indexes = depot.indexes()?.iter();
    Ok(indexes.map(|shared| &shared.index).collect())
}

fn hourly_query(depot: &Depot, spec: &UsageSpec) -> Result<UsageQuery> {
    let mut query = usage_query(depot.catalog()?, spec)?;
    query.hourly = Some(depot.usage()?);
    Ok(query)
}

/// Name each listed session's machine the way `--machine` takes it. How to resume the session
/// there does not apply here.
fn name_machines(sessions: &mut [serde_json::Value]) {
    for session in sessions.iter_mut().filter_map(|row| row.as_object_mut()) {
        session.remove("resume_cmd");
        session.remove("resume_cwd");
        if let Some(serde_json::Value::String(machine)) = session.get_mut("machine") {
            *machine = crate::sync::machine_id(machine);
        }
    }
}

/// The first index that has what was asked for. A record lives in only one of them.
fn first<T>(depot: &Depot, read: impl Fn(&SearchIndex) -> Result<T>) -> Result<T> {
    let mut failure = anyhow!("no other machine has published history to the depot");
    for shared in depot.indexes()? {
        match read(&shared.index) {
            Ok(value) => return Ok(value),
            Err(error) => failure = error,
        }
    }
    Err(failure)
}

fn search_depot(
    depot: &Depot,
    config: &UserConfig,
    spec: &SearchSpec,
) -> Result<(Vec<(f32, Record)>, Labels)> {
    let mut options = spec.query_options();
    // Most searches need only the index, so the session catalog is fetched on demand.
    let regrouped = spec
        .project_grouping
        .is_some_and(|grouping| grouping != ProjectGrouping::Flat);
    let catalog = spec.cwd.is_some() || !spec.tags.is_empty() || regrouped;
    if catalog {
        let store = AnalyticsStore::open_read_only(analytics_path(&depot.catalog()?.state))?
            .with_tags(spec.tags.clone());
        resolve_scope(Some(&store), spec, &mut options)?;
    }
    let indexes = depot.indexes()?;
    let hits = match spec.mode {
        SearchMode::Semantic | SearchMode::Hybrid if !spec.query.trim().is_empty() => {
            meaning_hits(depot, indexes, config, spec, &options)?
        }
        _ => None,
    };
    let hits = match hits {
        Some(hits) => hits,
        // As on any machine without vectors, words still find something.
        None => word_hits(indexes, &options, spec.multi_query_origin)?,
    };
    let mut labels = Labels::new();
    let mut results = Vec::with_capacity(hits.len());
    for (score, machine, record) in hits {
        labels.entry(label_key(&record)).or_default().push(machine);
        results.push((score, record));
    }
    finish_ranking(&mut results, spec, &options);
    if catalog {
        apply_project_grouping(depot.catalog()?, &mut results, spec.project_grouping);
    }
    spec.abbreviate(&mut results);
    Ok((results, labels))
}

type Hit = (f32, String, Record);

fn word_hits(
    indexes: &[DepotIndex],
    options: &QueryOptions,
    multi_query_origin: Option<SessionKindFilter>,
) -> Result<Vec<Hit>> {
    let mut hits = Vec::new();
    for shared in indexes {
        for (score, address, record) in shared.index.search_located(options, multi_query_origin)? {
            hits.push((score, shared.machine(address).to_string(), record));
        }
    }
    hits.sort_by(|left, right| right.0.total_cmp(&left.0));
    hits.truncate(options.limit);
    Ok(hits)
}

/// Semantic or hybrid hits, or `None` when no machine published vectors.
fn meaning_hits(
    depot: &Depot,
    indexes: &[DepotIndex],
    config: &UserConfig,
    spec: &SearchSpec,
    options: &QueryOptions,
) -> Result<Option<Vec<Hit>>> {
    let published = depot.vectors()?;
    if published.is_empty() {
        return Ok(None);
    }
    let wanted = match spec.mode {
        SearchMode::Hybrid => (spec.limit * 5).clamp(50, 500),
        _ => spec.limit,
    };
    let runtime = config.resolve_embed_runtime()?;
    let mut nearest: Vec<Hit> = Vec::new();
    for vectors in &published {
        let model = match &vectors.model {
            Some(model) => crate::embed::ModelChoice::parse(model)?,
            None => config.resolve_model(None)?,
        };
        let mut embedder =
            EmbedderHandle::for_stored_vectors(&model, &runtime, vectors.dimensions)?;
        let embedding = embedder
            .embed_texts(&[spec.query.as_str()])?
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("embedding missing"))?;
        nearest.extend(nearest_records(
            vectors, indexes, &embedding, wanted, options,
        )?);
    }
    nearest.sort_by(|left, right| right.0.total_cmp(&left.0));
    nearest.truncate(wanted);
    if spec.mode == SearchMode::Semantic {
        return Ok(Some(nearest));
    }
    let deeper = QueryOptions {
        limit: wanted,
        ..options.clone()
    };
    let words = word_hits(indexes, &deeper, None)?;
    let mut fused: HashMap<(String, u64), Hit> = HashMap::new();
    for ranking in [words, nearest] {
        for (rank, (_, machine, record)) in ranking.into_iter().enumerate() {
            let entry = fused
                .entry((machine.clone(), record.doc_id))
                .or_insert((0.0, machine, record));
            entry.0 += 1.0 / (RRF_K + rank as f32 + 1.0);
        }
    }
    Ok(Some(fused.into_values().collect()))
}

/// Read the records of the nearest vectors, skipping deleted ones and those `options` filters out.
fn nearest_records(
    vectors: &crate::sync::PublishedVectors,
    indexes: &[DepotIndex],
    embedding: &[f32],
    limit: usize,
    options: &QueryOptions,
) -> Result<Vec<Hit>> {
    /// Selective filters stop here instead of reading every record over the network.
    const MAX_CANDIDATES: usize = 2_000;
    const BATCH: usize = 64;
    let candidates = vectors.nearest(embedding, MAX_CANDIDATES);
    let mut hits = Vec::new();
    for batch in candidates.chunks(BATCH) {
        let found = std::sync::Mutex::new(Vec::new());
        crate::index::in_parallel(32, batch, |(distance, machine, doc_id)| {
            for shared in indexes {
                for (address, record) in shared.index.located_by_doc_id(*doc_id)? {
                    if shared.machine(address) == *machine && matches_filters(&record, options) {
                        let hit = (1.0 / (1.0 + distance), machine.to_string(), record);
                        found.lock().unwrap_or_else(|e| e.into_inner()).push(hit);
                    }
                }
            }
            Ok(())
        })?;
        hits.extend(found.into_inner().unwrap_or_else(|e| e.into_inner()));
        if hits.len() >= limit {
            break;
        }
    }
    hits.sort_by(|left, right| right.0.total_cmp(&left.0));
    hits.truncate(limit);
    Ok(hits)
}

fn session_pages(
    depot: &Depot,
    requests: &[SessionPageRequest],
) -> Result<Vec<SessionPageContext>> {
    validate_session_batch(requests)?;
    requests
        .iter()
        .map(|request| session_page(depot, request))
        .collect()
}

fn session_page(depot: &Depot, request: &SessionPageRequest) -> Result<SessionPageContext> {
    validate_session_page_request(request)?;
    first(depot, |index| {
        let page = session_page_from(index, request)?;
        if page.total == 0 {
            bail!("session '{}' is not in the depot", request.session_id);
        }
        Ok(page)
    })
}
