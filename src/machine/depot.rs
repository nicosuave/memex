//! Answer federated reads from a depot, in this process and with the same readers and ranking
//! that local history uses.

use super::*;
use crate::analytics::SessionRow;
use crate::index::SessionScopeIdentity;
use crate::sync::{Depot, DepotIndex, MachineSessions, SyncTarget, with_depot};
use crate::transfer::{TransferOptions, TransferResult};
use crate::usage::HourlyUsage;

/// `sync/<name>` asks for one machine.
fn only(machine: &MachineConfig) -> Option<&str> {
    machine.id.split_once('/').map(|(_, name)| name)
}

pub(super) fn search(
    paths: &Paths,
    config: &UserConfig,
    machine: &MachineConfig,
    spec: &SearchSpec,
) -> Result<Vec<LocatedRecord>> {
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
        let index = index_of_session(depot, &session, "")?;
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
    let resolve = |selector: &ContextSelector| find_record(depot, selector).map(|found| found.1);
    match operation {
        RpcOperation::Ping => Ok(RpcPayload::Pong {
            version: env!("CARGO_PKG_VERSION").to_string(),
        }),
        RpcOperation::Search { spec } => Ok(RpcPayload::Records {
            records: search_depot(depot, config, &spec)?
                .into_iter()
                .map(|hit| (hit.score, hit.record))
                .collect(),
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
            let index = index_of_session(depot, &session_id, &source_path)?;
            let records = records_for_session(index, &session_id, &source_path)?;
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
            context: context_records(find_record(depot, &selector)?.0, &selector, options)?,
        }),
        RpcOperation::ReadContext {
            selector,
            options,
            offset,
            max_chars,
        } => {
            let index = find_record(depot, &selector)?.0;
            let context = context_records(index, &selector, options)?;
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
        RpcOperation::SessionCount { request, query } => Ok(RpcPayload::SessionCount {
            count: crate::cli::collect_session_count_over(
                depot.catalog()?,
                request,
                query,
                Some(depot),
            )?,
        }),
        RpcOperation::HomeActivity { request, now } => Ok(RpcPayload::HomeActivity {
            activity: crate::web::raw_activity_payload_over(
                depot.catalog()?,
                &request,
                now,
                Some(depot),
            )?,
        }),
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

/// A question about the published usage that `spec` selects.
pub(crate) fn hourly_query(depot: &Depot, spec: &UsageSpec) -> Result<UsageQuery> {
    let kind = spec.kind.unwrap_or_default();
    let project = match &spec.project {
        Some(project) if has_moved_sessions(depot)? => Some(project.as_str()),
        _ => None,
    };
    let any_kind = matches!(kind, SessionKindFilter::All | SessionKindFilter::Regular);
    let listed = (project.is_some() || !any_kind)
        .then(|| {
            catalog_store(depot)?
                .without_titles()
                .query_sessions_filtered(
                    spec.source,
                    None,
                    project,
                    spec.project_grouping,
                    Some(kind),
                    None,
                )
        })
        .transpose()?;
    let listed = listed.as_ref().map(|sessions| {
        let key = |session: &'_ SessionRow| {
            (
                session.machine.clone().unwrap_or_default(),
                session.source.label().to_string(),
                session.session_id.clone(),
            )
        };
        sessions.iter().map(key).collect::<HashSet<_>>()
    });
    // `UsageQuery` cannot tell machines apart, so everything about sessions is settled here.
    let mut query = usage_query(
        depot.catalog()?,
        &UsageSpec {
            project: spec.project.clone().filter(|_| project.is_none()),
            session_keys: None,
            kind: Some(kind).filter(|kind| *kind == SessionKindFilter::All),
            ..spec.clone()
        },
    )?;
    let wanted = wanted_usage(spec, listed.as_ref());
    query.hourly = Some(depot.usage(wanted)?);
    Ok(query)
}

/// Which hours of which machine belong to the sessions of `spec`, and to the `listed` ones, as
/// (machine, source, session id).
fn wanted_usage<'a>(
    spec: &'a UsageSpec,
    listed: Option<&'a HashSet<(String, String, String)>>,
) -> impl Fn(&str, &HourlyUsage) -> bool + 'a {
    let on_any_machine: Option<HashSet<_>> = spec
        .session_keys
        .as_ref()
        .map(|keys| keys.iter().cloned().collect());
    let on_their_machine: Option<HashSet<_>> = spec
        .machine_session_keys
        .as_ref()
        .map(|keys| keys.iter().cloned().collect());
    move |machine, hour| {
        if listed.is_none() && on_any_machine.is_none() && on_their_machine.is_none() {
            return true;
        }
        let Some(session_id) = &hour.session_id else {
            return false;
        };
        let session = (hour.source.clone(), session_id.clone());
        let on = |machine: String| (machine, hour.source.clone(), session_id.clone());
        listed.is_none_or(|keys| keys.contains(&on(machine.to_string())))
            && on_any_machine
                .as_ref()
                .is_none_or(|keys| keys.contains(&session))
            && on_their_machine
                .as_ref()
                .is_none_or(|keys| keys.contains(&on(crate::sync::machine_id(machine))))
    }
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

/// Why a session or record cannot be read: no machine has it, or several do.
#[derive(Debug)]
pub(super) struct ReadRefused(String);

impl std::fmt::Display for ReadRefused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ReadRefused {}

/// The index with a session, whose records it can then be read from by name. Machines can have
/// different sessions of one name, so one that several have is refused, not mixed or guessed.
/// An empty `source_path` stands for any.
fn index_of_session<'a>(
    depot: &'a Depot,
    session_id: &str,
    source_path: &str,
) -> Result<&'a SearchIndex> {
    let options = QueryOptions {
        query: String::new(),
        project: None,
        roles: Vec::new(),
        tool: None,
        session_id: Some(session_id.to_string()),
        session_scope: None,
        source: None,
        since: None,
        until: None,
        limit: 1,
    };
    let mut owners = std::collections::BTreeSet::new();
    let mut found = None;
    for shared in depot.indexes()? {
        let owner = |address| shared.machine(address);
        let sessions = shared
            .index
            .session_scopes_by_owner(&options, owner, true)?;
        for (machine, sessions) in sessions.unwrap_or_default() {
            let mut paths = sessions.iter().map(|(_, _, path)| path);
            if paths.any(|path| source_path.is_empty() || path == source_path) {
                owners.insert(crate::sync::machine_id(machine));
                found = Some(&shared.index);
            }
        }
    }
    let refusal = match (found, owners.len()) {
        (Some(index), 1) => return Ok(index),
        (None, _) => format!("session '{session_id}' is not in the depot"),
        _ => format!(
            "session '{session_id}' is on several machines ({}); pick one with --machine",
            owners.into_iter().collect::<Vec<_>>().join(", ")
        ),
    };
    Err(ReadRefused(refusal).into())
}

/// The record that `selector` names, and the index with its session. Neither a record's number
/// nor its id says which machine it is on, so its session has to be on one only.
fn find_record<'a>(
    depot: &'a Depot,
    selector: &ContextSelector,
) -> Result<(&'a SearchIndex, Record)> {
    validate_context_selector(selector)?;
    let mut failure = anyhow!("no other machine has published history to the depot");
    let mut found = None;
    for shared in depot.indexes()? {
        match resolve_record(&shared.index, selector) {
            Ok(record) => {
                let index = index_of_session(depot, &record.session_id, &record.source_path)?;
                if found.replace((index, record)).is_some() {
                    let several =
                        "several machines have a record like that; pick one with --machine";
                    return Err(ReadRefused(several.into()).into());
                }
            }
            Err(error) => failure = error,
        }
    }
    found.ok_or(failure)
}

/// Sessions that the catalog selects, by machine: two machines can have the same session in
/// different directories and projects.
struct CatalogScope(MachineSessions);

impl CatalogScope {
    fn contains(&self, machine: &str, key: &SessionScopeKey) -> bool {
        self.0.get(machine).is_some_and(|keys| keys.contains(key))
    }

    fn has_record(&self, machine: &str, record: &Record) -> bool {
        let key = SessionScopeKey {
            source: record.source,
            session_id: record.session_id.clone(),
            source_path: record.source_path.clone(),
        };
        self.contains(machine, &key)
    }

    /// The sessions of all machines together, for the index to search in.
    fn keys(&self) -> Vec<SessionScopeKey> {
        let keys: HashSet<_> = self.0.values().flatten().cloned().collect();
        keys.into_iter().collect()
    }
}

fn catalog_store(depot: &Depot) -> Result<AnalyticsStore> {
    AnalyticsStore::open_read_only(analytics_path(&depot.catalog()?.state))
}

/// Whether any session was moved to another project. The index still has the old one.
fn has_moved_sessions(depot: &Depot) -> Result<bool> {
    // The catalog is only fetched if someone changed something.
    Ok(depot.has_edits()? && catalog_store(depot)?.has_project_assignments()?)
}

fn search_depot(
    depot: &Depot,
    config: &UserConfig,
    spec: &SearchSpec,
) -> Result<Vec<LocatedRecord>> {
    let mut options = spec.query_options();
    // Most searches need only the index, so the session catalog is fetched on demand.
    let grouping = spec.project_grouping.unwrap_or(ProjectGrouping::Flat);
    let has_catalog_projects = || {
        if grouping == ProjectGrouping::Flat {
            return has_moved_sessions(depot);
        }
        depot.catalog()?;
        Ok(true)
    };
    let selects_sessions = spec.cwd.is_some() || !spec.tags.is_empty();
    if options.project.is_none() && !selects_sessions {
        // The catalog only names the projects of hits here, so it can come at the same time.
        let (hits, catalog_projects) = std::thread::scope(|threads| {
            let catalog_projects = threads.spawn(has_catalog_projects);
            let hits = ranked_hits(depot, config, spec, &options, None);
            let catalog_projects = catalog_projects
                .join()
                .map_err(|_| anyhow!("reading the session catalog panicked"));
            anyhow::Ok((hits?, catalog_projects??))
        })?;
        return finish_hits(depot, spec, hits, catalog_projects.then_some(grouping));
    }
    let catalog_projects = has_catalog_projects()?;
    let project = options.project.take_if(|_| catalog_projects);
    let scope = if project.is_some() || selects_sessions {
        let store = catalog_store(depot)?.with_tags(spec.tags.clone());
        let mut scope = MachineSessions::new();
        for (machine, key) in
            store.query_machine_search_scopes(project.as_deref(), grouping, spec.cwd.as_deref())?
        {
            scope.entry(machine).or_default().insert(key);
        }
        let scope = CatalogScope(scope);
        let mut keys = scope.keys();
        if let Some(existing) = &options.session_scope {
            keys.retain(|key| existing.contains(key));
        }
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        options.session_scope = Some(keys);
        Some(scope)
    } else {
        None
    };
    let hits = ranked_hits(depot, config, spec, &options, scope.as_ref())?;
    finish_hits(depot, spec, hits, catalog_projects.then_some(grouping))
}

fn ranked_hits(
    depot: &Depot,
    config: &UserConfig,
    spec: &SearchSpec,
    options: &QueryOptions,
    scope: Option<&CatalogScope>,
) -> Result<Vec<LocatedRecord>> {
    let indexes = depot.indexes()?;
    let hits = match spec.mode {
        SearchMode::Semantic | SearchMode::Hybrid if !spec.query.trim().is_empty() => {
            meaning_hits(depot, indexes, config, spec, options, scope)?
        }
        _ => None,
    };
    let mut hits = match hits {
        Some(hits) => hits,
        // As on any machine without vectors, words still find something.
        None => word_hits(indexes, options, spec.multi_query_origin, scope)?,
    };
    finish_ranking(&mut hits, spec, options);
    Ok(hits)
}

/// `catalog_projects` is set if the catalog knows better than the index what project a hit is in.
fn finish_hits(
    depot: &Depot,
    spec: &SearchSpec,
    mut hits: Vec<LocatedRecord>,
    catalog_projects: Option<ProjectGrouping>,
) -> Result<Vec<LocatedRecord>> {
    if let Some(grouping) = catalog_projects {
        let store = catalog_store(depot)?;
        for hit in &mut hits {
            if let Some(project) = store.project_on_machine(&hit.machine, &hit.record, grouping)? {
                hit.record.project = project;
            }
        }
    }
    spec.abbreviate(&mut hits);
    for hit in &mut hits {
        hit.machine = crate::sync::machine_id(&hit.machine);
    }
    Ok(hits)
}

fn hit(score: f32, machine: &str, record: Record) -> LocatedRecord {
    LocatedRecord {
        machine: machine.to_string(),
        score,
        record,
        rollup: None,
    }
}

fn word_hits(
    indexes: &[DepotIndex],
    options: &QueryOptions,
    multi_query_origin: Option<SessionKindFilter>,
    scope: Option<&CatalogScope>,
) -> Result<Vec<LocatedRecord>> {
    let mut hits = Vec::new();
    for shared in indexes {
        let mut asked = options.clone();
        loop {
            let found = shared.index.search_located(&asked, multi_query_origin)?;
            let complete = found.len() < asked.limit;
            let mut accepted: Vec<_> = found
                .into_iter()
                .map(|(score, address, record)| hit(score, shared.machine(address), record))
                .filter(|hit| scope.is_none_or(|scope| scope.has_record(&hit.machine, &hit.record)))
                .collect();
            if complete || accepted.len() >= options.limit {
                hits.append(&mut accepted);
                break;
            }
            // The same sessions on machines that were not asked about took some of the places.
            asked.limit *= 2;
        }
    }
    hits.sort_by(|left, right| right.score.total_cmp(&left.score));
    hits.truncate(options.limit);
    Ok(hits)
}

/// Each machine's sessions with records that `options` match, or `None` if finding them takes
/// reading records and `read_records` does not allow it.
pub(crate) fn matching_sessions(
    depot: &Depot,
    options: &QueryOptions,
    read_records: bool,
) -> Result<Option<HashMap<String, HashSet<SessionScopeIdentity>>>> {
    let mut options = options.clone();
    let project = match &options.project {
        Some(_) if has_moved_sessions(depot)? => options.project.take(),
        _ => None,
    };
    let in_project = project
        .map(|project| {
            catalog_store(depot)?.query_machine_search_scopes(
                Some(&project),
                ProjectGrouping::Flat,
                None,
            )
        })
        .transpose()?
        .map(|sessions| sessions.into_iter().collect::<HashSet<_>>());
    let mut found: HashMap<String, HashSet<SessionScopeIdentity>> = HashMap::new();
    for shared in depot.indexes()? {
        let owner = |address| shared.machine(address);
        let Some(matching) = shared
            .index
            .session_scopes_by_owner(&options, owner, read_records)?
        else {
            return Ok(None);
        };
        for (machine, sessions) in matching {
            let found = found.entry(machine.to_string()).or_default();
            found.extend(sessions);
        }
    }
    if let Some(in_project) = in_project {
        for (machine, sessions) in &mut found {
            sessions.retain(|(source, session_id, source_path)| {
                let key = SessionScopeKey {
                    source: *source,
                    session_id: session_id.clone(),
                    source_path: source_path.clone(),
                };
                in_project.contains(&(machine.clone(), key))
            });
        }
    }
    Ok(Some(found))
}

/// Semantic or hybrid hits, or `None` when no machine published vectors.
fn meaning_hits(
    depot: &Depot,
    indexes: &[DepotIndex],
    config: &UserConfig,
    spec: &SearchSpec,
    options: &QueryOptions,
    scope: Option<&CatalogScope>,
) -> Result<Option<Vec<LocatedRecord>>> {
    let published = depot.vectors()?;
    if published.is_empty() {
        return Ok(None);
    }
    let wanted = match spec.mode {
        SearchMode::Hybrid => (spec.limit * 5).clamp(50, 500),
        _ => spec.limit,
    };
    let runtime = config.resolve_embed_runtime()?;
    let sessions = scope.map(|scope| &scope.0);
    let matching = crate::sync::matching_records(indexes, options, sessions)?;
    let mut nearest: Vec<LocatedRecord> = Vec::new();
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
            vectors, indexes, &embedding, wanted, &matching,
        )?);
    }
    nearest.sort_by(|left, right| right.score.total_cmp(&left.score));
    nearest.truncate(wanted);
    if spec.mode == SearchMode::Semantic {
        return Ok(Some(nearest));
    }
    let deeper = QueryOptions {
        limit: wanted,
        ..options.clone()
    };
    let words = word_hits(indexes, &deeper, None, scope)?;
    let mut fused: HashMap<(String, u64), LocatedRecord> = HashMap::new();
    for ranking in [words, nearest] {
        for (rank, mut hit) in ranking.into_iter().enumerate() {
            hit.score = 0.0;
            let fused = fused
                .entry((hit.machine.clone(), hit.record.doc_id))
                .or_insert(hit);
            fused.score += 1.0 / (RRF_K + rank as f32 + 1.0);
        }
    }
    Ok(Some(fused.into_values().collect()))
}

/// Read the records of the nearest vectors among those `matching` the filters.
fn nearest_records(
    vectors: &crate::sync::PublishedVectors,
    indexes: &[DepotIndex],
    embedding: &[f32],
    limit: usize,
    matching: &crate::sync::MatchingRecords,
) -> Result<Vec<LocatedRecord>> {
    let nearest = vectors.nearest(embedding, limit, matching)?;
    let found = std::sync::Mutex::new(Vec::new());
    crate::index::in_parallel(32, &nearest, |(distance, machine, doc_id)| {
        for shared in indexes {
            for (address, record) in shared.index.located_by_doc_id(*doc_id)? {
                if shared.machine(address) == *machine {
                    let hit = hit(1.0 / (1.0 + distance), machine, record);
                    found.lock().unwrap_or_else(|e| e.into_inner()).push(hit);
                }
            }
        }
        Ok(())
    })?;
    let mut hits = found.into_inner().unwrap_or_else(|e| e.into_inner());
    hits.sort_by(|left, right| right.score.total_cmp(&left.score));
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
    let index = index_of_session(depot, &request.session_id, &request.source_path)?;
    session_page_from(index, request)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_is_picked_by_the_machine_of_a_session() {
        let spec: UsageSpec = serde_json::from_value(serde_json::json!({
            "project_grouping": "flat", "cost_mode": "source",
            "include_events": false, "memo_ttl_ms": 0,
        }))
        .unwrap();
        let picked = |spec: &UsageSpec, listed: Option<&HashSet<_>>| {
            let wanted = wanted_usage(spec, listed);
            let hour = |session_id: Option<&str>| HourlyUsage {
                source: "claude".into(),
                session_id: session_id.map(str::to_string),
                ..HourlyUsage::default()
            };
            [
                wanted("one", &hour(Some("shared"))),
                wanted("two", &hour(Some("shared"))),
                wanted("one", &hour(None)),
            ]
        };
        assert_eq!(picked(&spec, None), [true; 3]);
        let key = |machine: &str| (machine.into(), "claude".into(), "shared".into());
        // A session found on one machine does not stand for its namesake on another.
        let found = UsageSpec {
            machine_session_keys: Some(vec![key("sync/one"), key("local")]),
            ..spec.clone()
        };
        assert_eq!(picked(&found, None), [true, false, false]);
        let listed = HashSet::from([key("two")]);
        assert_eq!(picked(&spec, Some(&listed)), [false, true, false]);
        assert_eq!(picked(&found, Some(&listed)), [false; 3]);
    }
}
