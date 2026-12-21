use crate::analytics::{
    AnalyticsStore, ProjectGrouping, SessionDetailRow, SessionKindFilter, analytics_path,
};
use crate::config::{MachineConfig, Paths, UserConfig};
use crate::embed::{EmbedderHandle, ModelChoice};
use crate::index::{QueryOptions, SearchIndex, SessionScopeKey};
use crate::ingest::{
    Freshness, IngestOptions, IngestReport, ingest_all, ingest_if_stale, ingest_session_sources,
    session_refresh_targets,
};
use crate::lease::{INGEST_LEASE_TIMEOUT, IngestLease};
use crate::memory_search::{
    MemoryReadRequest, MemoryReadValue, MemorySearchHit, MemorySearchOptions,
};
use crate::read_budget::{ContentPage, ReadBudget, ReadField};
use crate::retrieval::{
    ContextOptions, ContextRelation, ContextResult, ContextSelector, canonical_record_id,
    context_records, resolve_record,
};
use crate::types::{Record, SourceFilter};
use crate::usage::{
    CacheWaste, CostMode, UsageQuery, UsageSummary, scan_usage, scan_usage_activity,
};
use crate::vector::VectorIndex;
use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const LOCAL_MACHINE_ID: &str = "local";
// Additive operations stay on protocol 1 so search/usage remain compatible with
// older peers. New hydration operations require a peer that understands them;
// callers surface an explicit RPC-response error when an older peer rejects one.
const RPC_PROTOCOL: u32 = 1;
const RRF_K: f32 = 60.0;
pub const MAX_SESSION_PAGE_SIZE: usize = 500;
pub const MAX_SESSION_BATCH_SIZE: usize = 32;
pub const MAX_RPC_REQUEST_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_HYDRATE_INPUT_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_HYDRATE_LINE_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SearchMode {
    Lexical,
    Semantic,
    Hybrid,
}

/// Must exceed every preview window callers render, so a capped record centres the same match.
pub const SEARCH_TEXT_BUDGET: usize = 2_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchSpec {
    pub query: String,
    pub project: Option<String>,
    /// Roles a record may carry to match; empty matches every role.
    #[serde(default)]
    pub roles: Vec<String>,
    /// A single role, the only role field peers older than `roles` read. Merged into `roles`.
    /// Federated search sends a lone requested role here so those peers still filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub tool: Option<String>,
    pub session_id: Option<String>,
    #[serde(default)]
    pub session_scope: Option<Vec<SessionScopeKey>>,
    /// Working-directory/repository scope resolved independently on each machine.
    #[serde(default)]
    pub cwd: Option<String>,
    pub source: Option<SourceFilter>,
    pub since: Option<u64>,
    pub until: Option<u64>,
    pub limit: usize,
    pub mode: SearchMode,
    /// Select the lexical scorer for one wording of a fused conversation search.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multi_query_origin: Option<crate::analytics::SessionKindFilter>,
    pub recency_weight: f32,
    pub recency_half_life_days: f32,
    pub min_score: Option<f32>,
    pub project_grouping: Option<ProjectGrouping>,
    /// Cap on the characters of each content field, including `links.source_content`.
    /// Callers that render excerpts avoid shipping whole tool transcripts; the kept window
    /// starts at the first query term when that lies beyond the cap.
    #[serde(default)]
    pub text_limit: Option<usize>,
    /// Only records from sessions carrying every one of these user tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

impl SearchSpec {
    /// Every role asked for, whether by `roles` or by a lone `role`.
    fn requested_roles(&self) -> Vec<String> {
        let mut roles = self.roles.clone();
        if let Some(role) = &self.role
            && !roles.contains(role)
        {
            roles.push(role.clone());
        }
        roles
    }

    /// The spec as a peer receives it. One distinct role travels in the legacy `role` field,
    /// which peers older than `roles` filter by and newer peers merge back into the set.
    /// Several roles travel only in `roles`: a lone `role` beside them would narrow an older
    /// peer to that one role, so those peers answer unfiltered and the client re-filters.
    fn for_peer(&self) -> SearchSpec {
        let mut roles = self.requested_roles();
        let mut seen = HashSet::new();
        roles.retain(|role| seen.insert(role.clone()));
        let role = if roles.len() == 1 { roles.pop() } else { None };
        SearchSpec {
            roles,
            role,
            ..self.clone()
        }
    }

    fn abbreviate(&self, records: &mut [(f32, Record)]) {
        let Some(limit) = self.text_limit else {
            return;
        };
        // Escaped literals always compile; without matchers each field keeps its start.
        let matchers = crate::cli::build_matchers(&self.query).unwrap_or_default();
        for (_, record) in records {
            abbreviate_field(&mut record.text, limit, &matchers);
            if let Some(input) = record.tool_input.as_mut() {
                abbreviate_field(input, limit, &matchers);
            }
            if let Some(output) = record.tool_output.as_mut() {
                abbreviate_field(output, limit, &matchers);
            }
            if let Some(content) = record.links.source_content.as_mut() {
                abbreviate_field(content, limit, &matchers);
            }
        }
    }
    fn query_options(&self) -> QueryOptions {
        QueryOptions {
            query: self.query.clone(),
            project: self.project.clone(),
            roles: self.requested_roles(),
            tool: self.tool.clone(),
            session_id: self.session_id.clone(),
            session_scope: self.session_scope.clone(),
            source: self.source,
            since: self.since,
            until: self.until,
            limit: self.limit,
        }
    }
}

/// Deepen past stale and filtered records until `limit` matches are found.
fn search_filtered_records(
    vector: &VectorIndex,
    index: &SearchIndex,
    embedding: &[f32],
    limit: usize,
    options: &QueryOptions,
) -> Result<Vec<(f32, Record)>> {
    let has_filters = options.project.is_some()
        || !options.roles.is_empty()
        || options.tool.is_some()
        || options.session_id.is_some()
        || options.session_scope.is_some()
        || options.source.is_some()
        || options.since.is_some()
        || options.until.is_some();
    let allowed_doc_ids = has_filters
        .then(|| index.doc_ids_matching_filters(options))
        .transpose()?;
    let mut accepted_records = HashMap::new();
    let candidates = vector.search_filtered(embedding, limit, |doc_id| {
        if let Some(allowed_doc_ids) = &allowed_doc_ids {
            return Ok(allowed_doc_ids.contains(&doc_id));
        }
        let Some(record) = index.get_by_doc_id(doc_id)? else {
            return Ok(false);
        };
        accepted_records.insert(doc_id, record);
        Ok(true)
    })?;

    candidates
        .into_iter()
        .map(|(doc_id, distance)| {
            let record = match accepted_records.remove(&doc_id) {
                Some(record) => record,
                None => index
                    .get_by_doc_id(doc_id)?
                    .ok_or_else(|| anyhow!("accepted vector record {doc_id} was not found"))?,
            };
            Ok((distance, record))
        })
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocatedRecord {
    pub machine: String,
    pub score: f32,
    pub record: Record,
    /// Set when search shows this child-session hit on its root session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollup: Option<crate::search::SessionRollup>,
}

/// Memory results keep document identity and provenance without acquiring a
/// synthetic conversation/session identity for federation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocatedMemoryHit {
    pub machine: String,
    #[serde(flatten)]
    pub hit: MemorySearchHit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionContext {
    pub records: Vec<Record>,
    pub cwd: Option<String>,
    /// Safe resume destination selected on the machine that owns the session.
    /// Absent in responses from older peers; never substitute a client path.
    #[serde(default)]
    pub resume_cwd: Option<String>,
    /// Profile policy is evaluated by the owner, even when the client has
    /// different profile paths or resume templates.
    #[serde(default)]
    pub resume_disabled: bool,
}

impl SessionContext {
    fn new(records: Vec<Record>, source_path: &str, session_id: &str, config: &UserConfig) -> Self {
        let path = std::path::Path::new(source_path);
        let source = records
            .first()
            .map(|record| record.source)
            .unwrap_or_else(|| crate::sources::classify_path(source_path));
        let cwd = crate::sources::session_cwd(source, path, session_id);
        let resume_disabled = !crate::resume::resume_enabled(config, source, source_path);
        // Withhold the destination too, so older clients cannot resume a disabled profile.
        let resume_cwd = (!resume_disabled).then(|| {
            let source_dir = path.parent().unwrap_or_else(|| std::path::Path::new(""));
            crate::resume::resume_cwd(
                cwd.as_deref(),
                &source_dir.to_string_lossy(),
                &crate::resume::ResumeRoots::new(config).stores,
            )
        });
        Self {
            records,
            cwd,
            resume_cwd,
            resume_disabled,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionPageRequest {
    pub session_id: String,
    pub source_path: String,
    pub offset: usize,
    pub limit: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionPageContext {
    pub session_id: String,
    pub source_path: String,
    pub records: Vec<Record>,
    pub cwd: Option<String>,
    pub offset: usize,
    pub total: usize,
    pub next_offset: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BoundedRecord {
    pub record_id: String,
    pub record: Record,
    pub content: ContentPage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BoundedContextRecord {
    pub record_id: String,
    pub relation: ContextRelation,
    pub distance: i64,
    pub record: Record,
    pub content: ContentPage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BoundedContext {
    pub anchor_record_id: String,
    pub order: String,
    pub offset: usize,
    pub total: usize,
    pub next_offset: Option<usize>,
    pub records: Vec<BoundedContextRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BoundedSessionPage {
    pub session_id: String,
    pub source_path: String,
    pub cwd: Option<String>,
    pub offset: usize,
    pub total: usize,
    pub next_offset: Option<usize>,
    pub records: Vec<BoundedRecord>,
}

#[derive(Debug)]
pub(crate) struct PeerSessionPageError {
    message: String,
}

impl std::fmt::Display for PeerSessionPageError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "session-page read failed: {}", self.message)
    }
}

impl std::error::Error for PeerSessionPageError {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageSpec {
    pub source: Option<SourceFilter>,
    pub project: Option<String>,
    pub project_grouping: crate::analytics::ProjectGrouping,
    pub session_keys: Option<Vec<(String, String)>>,
    #[serde(default)]
    pub machine_session_keys: Option<Vec<(String, String, String)>>,
    pub since_ms: Option<u64>,
    pub until_ms: Option<u64>,
    pub cost_mode: CostMode,
    pub include_events: bool,
    pub memo_ttl_ms: u64,
    /// Origin filter. None/Regular exclude permission reviews without requiring
    /// indexed sessions; All explicitly includes reviews. Optional for RPC
    /// requests from peers that predate the field.
    #[serde(default)]
    pub kind: Option<SessionKindFilter>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageReportWire {
    pub authority: String,
    pub events: u64,
    pub total_tokens: u64,
    #[serde(default)]
    pub credits: Option<f64>,
    #[serde(default)]
    pub unavailable_token_events: u64,
    pub unknown_model_events: u64,
    pub conservative_events: u64,
    pub cost_mode: CostMode,
    pub price_catalog: String,
    pub known_cost_usd: f64,
    pub priced_events: u64,
    pub unpriced_events: u64,
    pub cache_waste: CacheWaste,
    pub by_source: Vec<UsageSummary>,
    pub details: Vec<serde_json::Value>,
    pub warnings: Vec<String>,
    pub failures: Vec<(String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageActivityPointWire {
    pub machine: String,
    pub source: String,
    pub timestamp_ms: u64,
    pub total_tokens: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionActivitySpec {
    pub source: Option<SourceFilter>,
    pub project: Option<String>,
    pub project_grouping: ProjectGrouping,
    pub since_ms: Option<u64>,
    pub until_ms: Option<u64>,
    #[serde(default)]
    pub kind: Option<SessionKindFilter>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionActivityPointWire {
    pub machine: String,
    pub source: String,
    pub timestamp_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionListSpec {
    #[serde(default)]
    pub origin: Option<SessionKindFilter>,
    #[serde(default)]
    pub session_id: Option<String>,
    /// Further exact session IDs matched alongside `session_id`; older peers ignore them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub session_ids: Vec<String>,
    #[serde(default)]
    pub source_path: Option<String>,
    pub source: Option<SourceFilter>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    pub project: Option<String>,
    /// Grouping `project` is matched under; repository when absent. Older peers ignore it
    /// and match the repository project.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_grouping: Option<ProjectGrouping>,
    pub cwd: Option<String>,
    pub since_ms: Option<u64>,
    pub limit: usize,
    /// Only sessions carrying every one of these user tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

#[derive(Debug)]
pub struct LocatedSession {
    pub machine: String,
    pub session: SessionDetailRow,
    pub resume_cmd: Option<String>,
    pub resume_cwd: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct SessionListing {
    #[serde(flatten)]
    session: SessionDetailRow,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resume_cmd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resume_cwd: Option<String>,
}

#[derive(Debug)]
pub struct Federated<T> {
    pub items: Vec<T>,
    pub failures: Vec<(String, String)>,
    /// Number of candidates collected before the final result limit was applied.
    pub candidate_count: usize,
    /// Whether some machine returned as many candidates as it was asked for, so a larger
    /// request could find more. Only conversation search reports this; other federated
    /// reads leave it false.
    pub capped: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum SessionsInput {
    Request {
        request: crate::cli::SessionsRequest,
    },
    Spec {
        spec: SessionListSpec,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum RpcOperation {
    Ping,
    Projects {
        source: Option<SourceFilter>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        tags: Vec<String>,
    },
    Sessions {
        #[serde(flatten)]
        input: SessionsInput,
    },
    SessionCount {
        request: crate::cli::SessionsRequest,
        query: Option<String>,
    },
    MemorySearch {
        options: MemorySearchOptions,
    },
    MemoryRead {
        request: MemoryReadRequest,
    },
    Search {
        spec: SearchSpec,
    },
    Recent {
        limit: usize,
        project_grouping: Option<ProjectGrouping>,
    },
    Session {
        session_id: String,
        source_path: String,
    },
    Show {
        doc_id: u64,
    },
    ResolveRecord {
        selector: ContextSelector,
    },
    Context {
        selector: ContextSelector,
        options: ContextOptions,
    },
    ReadRecord {
        selector: ContextSelector,
        field: Option<ReadField>,
        offset_chars: usize,
        max_chars: usize,
    },
    ReadContext {
        selector: ContextSelector,
        options: ContextOptions,
        offset: usize,
        max_chars: usize,
    },
    ReadSessionPages {
        requests: Vec<SessionPageRequest>,
        max_chars: usize,
    },
    SessionPage {
        request: SessionPageRequest,
    },
    SessionBatch {
        requests: Vec<SessionPageRequest>,
    },
    Index,
    Usage {
        spec: UsageSpec,
    },
    UsageActivity {
        spec: UsageSpec,
    },
    SessionActivity {
        spec: SessionActivitySpec,
    },
    HomeActivity {
        request: crate::web::ActivityRequest,
        now: u64,
    },
    SessionAssignment {
        request: crate::session_meta::AssignmentRequest,
    },
}

#[derive(Debug, Serialize, Deserialize)]
struct RpcRequest {
    protocol: u32,
    request: RpcOperation,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    usage_progress: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RpcPayload {
    Projects {
        projects: Vec<serde_json::Value>,
    },
    Sessions {
        sessions: Vec<serde_json::Value>,
        /// Grouping the peer matched a spec's project filter under. Absent from peers that
        /// predate grouped project filters, which match the repository project.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project_grouping: Option<ProjectGrouping>,
    },
    SessionCount {
        count: crate::cli::SessionCount,
    },
    Pong {
        version: String,
    },
    MemoryHits {
        hits: Vec<MemorySearchHit>,
    },
    MemoryDocument {
        document: Box<MemoryReadValue>,
    },
    Records {
        records: Vec<(f32, Record)>,
    },
    Session {
        context: SessionContext,
    },
    Record {
        record: Box<Record>,
    },
    Context {
        context: ContextResult,
    },
    BoundedRecord {
        record: Box<BoundedRecord>,
    },
    BoundedContext {
        context: BoundedContext,
    },
    BoundedSessionPages {
        pages: Vec<BoundedSessionPage>,
    },
    SessionPage {
        context: SessionPageContext,
    },
    SessionBatch {
        contexts: Vec<SessionPageContext>,
    },
    Index {
        records_added: usize,
        records_embedded: usize,
        files_scanned: usize,
        files_skipped: usize,
    },
    Usage {
        report: Box<UsageReportWire>,
    },
    UsageActivity {
        points: Vec<UsageActivityPointWire>,
        partial: bool,
    },
    SessionActivity {
        points: Vec<SessionActivityPointWire>,
    },
    HomeActivity {
        activity: crate::web::RawActivityPayload,
    },
    SessionAssignment {
        report: Box<crate::session_meta::AssignmentReport>,
    },
    Error {
        message: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
struct RpcResponse {
    protocol: u32,
    response: RpcPayload,
}

pub fn selected_machine_ids(config: &UserConfig, requested: &[String]) -> Result<Vec<String>> {
    let mut ids = if !requested.is_empty() {
        requested.to_vec()
    } else if !config.multi_machine.default.is_empty() {
        config.multi_machine.default.clone()
    } else {
        let mut defaults = vec![LOCAL_MACHINE_ID.to_string()];
        defaults.extend(
            config
                .machines
                .iter()
                .filter(|machine| machine.enabled())
                .map(|machine| machine.id.clone()),
        );
        defaults
    };
    let mut seen = std::collections::HashSet::new();
    ids.retain(|id| seen.insert(id.clone()));
    if ids.is_empty() {
        ids.push(LOCAL_MACHINE_ID.to_string());
    }
    for id in &ids {
        if id == LOCAL_MACHINE_ID {
            continue;
        }
        let machine = config
            .machines
            .iter()
            .find(|machine| machine.id == *id)
            .ok_or_else(|| anyhow!("unknown machine '{id}'"))?;
        validate_machine(machine)?;
    }
    Ok(ids)
}

/// Search the requested machines concurrently. A selected machine listed in `known_failures`
/// is not asked again: it is reported as failing with its recorded error, exactly as if it
/// had failed once more.
pub fn federated_search(
    paths: &Paths,
    config: &UserConfig,
    requested: &[String],
    spec: &SearchSpec,
    auto_index_local: bool,
    known_failures: &[(String, String)],
) -> Result<Federated<LocatedRecord>> {
    let ids = selected_machine_ids(config, requested)?;
    let timeout = Duration::from_secs(config.multi_machine.timeout_seconds());
    let (tx, rx) = std::sync::mpsc::channel();

    std::thread::scope(|scope| {
        for id in &ids {
            let tx = tx.clone();
            if let Some((_, error)) = known_failures.iter().find(|(machine, _)| machine == id) {
                let _ = tx.send((id.clone(), Err(anyhow!("{error}"))));
                continue;
            }
            // Keep the pre-threshold count for deepening, but apply the threshold
            // to each peer's relevance scores before the machines are merged.
            let spec = SearchSpec {
                min_score: None,
                ..spec.clone()
            };
            if id == LOCAL_MACHINE_ID {
                let paths = paths.clone();
                let config = config.clone();
                scope.spawn(move || {
                    let result = search_local(&paths, &config, &spec, auto_index_local).map(
                        |mut records| {
                            spec.abbreviate(&mut records);
                            records
                        },
                    );
                    let _ = tx.send((LOCAL_MACHINE_ID.to_string(), result));
                });
            } else {
                let machine = config
                    .machines
                    .iter()
                    .find(|machine| machine.id == *id)
                    .expect("selected machines were validated")
                    .clone();
                let spec = spec.for_peer();
                scope.spawn(move || {
                    let result = rpc_records(
                        paths,
                        &machine,
                        RpcOperation::Search { spec },
                        timeout,
                        "search",
                    );
                    let _ = tx.send((machine.id.clone(), result));
                });
            }
        }
        drop(tx);
    });

    let mut successes = Vec::new();
    let mut failures = Vec::new();
    for (machine, result) in rx {
        match result {
            Ok(records) => successes.push((machine, records)),
            Err(err) => failures.push((machine, err.to_string())),
        }
    }
    if successes.is_empty() {
        let message = failures
            .iter()
            .map(|(machine, error)| format!("{machine}: {error}"))
            .collect::<Vec<_>>()
            .join("; ");
        bail!("all machine searches failed: {message}");
    }

    // Count each page as the machine returned it, before the merge applies `min_score` and
    // re-filters roles, so deepening follows how much each machine had.
    let candidate_count = successes.iter().map(|(_, records)| records.len()).sum();
    let capped = successes
        .iter()
        .any(|(_, records)| records.len() >= spec.limit);
    Ok(Federated {
        items: merge_machine_results(successes, spec),
        failures,
        candidate_count,
        capped,
    })
}

/// Merge each machine's scored hits into one ranked list of at most `spec.limit`.
///
/// Lexical scores come from the same scoring pipeline on every machine, so they
/// order the merged list directly; fusing per-machine ranks instead made every
/// machine's best hit tie however well it matched. Term statistics stay per
/// machine, so a very rare term cannot score as high in a small index as in a
/// large one. Semantic and hybrid searches keep rank fusion, because a peer
/// without vectors answers with lexical scores, which are on a different scale.
fn merge_machine_results(
    successes: Vec<(String, Vec<(f32, Record)>)>,
    spec: &SearchSpec,
) -> Vec<LocatedRecord> {
    let use_rrf = successes.len() > 1 && spec.mode != SearchMode::Lexical;
    let roles = spec.requested_roles();
    let mut items = Vec::new();
    for (machine, mut records) in successes {
        if let Some(min_score) = spec.min_score {
            records.retain(|(score, _)| *score >= min_score);
        }
        // A peer older than role sets ignores `roles` and answers every role, so drop the
        // roles not asked for. The caller took `capped` from the unfiltered page, so a full
        // page still deepens, but such a peer's kept page can be shorter than requested when
        // several roles were asked for. That shortfall is accepted.
        if !roles.is_empty() {
            records.retain(|(_, record)| roles.contains(&record.role));
        }
        records.sort_by(|left, right| {
            right
                .0
                .partial_cmp(&left.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| right.1.ts.cmp(&left.1.ts))
                .then_with(|| left.1.doc_id.cmp(&right.1.doc_id))
        });
        items.extend(
            records
                .into_iter()
                .enumerate()
                .map(|(rank, (score, record))| LocatedRecord {
                    machine: machine.clone(),
                    score: if use_rrf {
                        1.0 / (RRF_K + rank as f32 + 1.0)
                    } else {
                        score
                    },
                    record,
                    rollup: None,
                }),
        );
    }
    if spec.multi_query_origin.is_some() && spec.mode == SearchMode::Lexical {
        items.sort_by(crate::search::compare_proximity_hits);
    } else {
        items.sort_by(crate::search::compare_records);
    }
    items.truncate(spec.limit);
    items
}

/// Query each selected machine's memory snapshot using the same routing and
/// timeout policy as conversation search. Older peers report an explicit
/// unsupported-operation failure rather than silently omitting memories.
pub fn federated_memory_search(
    paths: &Paths,
    config: &UserConfig,
    requested: &[String],
    options: &MemorySearchOptions,
    auto_index_local: bool,
) -> Result<Federated<LocatedMemoryHit>> {
    options.validate()?;
    let ids = selected_machine_ids(config, requested)?;
    let timeout = Duration::from_secs(config.multi_machine.timeout_seconds());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        for id in &ids {
            let tx = tx.clone();
            let options = options.clone();
            if id == LOCAL_MACHINE_ID {
                scope.spawn(move || {
                    let result = (|| {
                        if auto_index_local {
                            ensure_local_index(paths, config)?;
                        }
                        crate::memory_search::search_memory(paths, &options)
                    })();
                    let _ = tx.send((LOCAL_MACHINE_ID.to_string(), result));
                });
            } else {
                let machine = machine_by_id(config, id).expect("selected machines validated");
                scope.spawn(move || {
                    let result = (|| match rpc(
                        paths,
                        machine,
                        RpcOperation::MemorySearch { options },
                        timeout,
                    )? {
                        RpcPayload::MemoryHits { hits } => Ok(hits),
                        RpcPayload::Error { message } => bail!("memory search failed: {message}"),
                        _ => bail!(
                            "unexpected memory search response; upgrade peer for memory retrieval"
                        ),
                    })()
                    .with_context(|| {
                        format!(
                            "memory retrieval on '{}'; upgrade peers that do not support memories",
                            machine.id
                        )
                    });
                    let _ = tx.send((machine.id.clone(), result));
                });
            }
        }
        drop(tx);
    });
    let mut successes = Vec::new();
    let mut failures = Vec::new();
    for (machine, result) in rx {
        match result {
            Ok(hits) if hits.len() <= options.limit => successes.push((machine, hits)),
            Ok(_) => failures.push((
                machine,
                "memory search exceeded requested result limit".into(),
            )),
            Err(error) => failures.push((machine, format!("{error:#}"))),
        }
    }
    let use_rrf = successes.len() > 1;
    let mut items = Vec::new();
    for (machine, hits) in successes {
        for (rank, mut hit) in hits.into_iter().enumerate() {
            if use_rrf {
                hit.score = 1.0 / (RRF_K + rank as f32 + 1.0);
            }
            items.push(LocatedMemoryHit {
                machine: machine.clone(),
                hit,
            });
        }
    }
    items.sort_by(|left, right| {
        let order = if options.sort_by_timestamp {
            right.hit.mtime_ms.cmp(&left.hit.mtime_ms)
        } else {
            right.hit.score.total_cmp(&left.hit.score)
        };
        order
            .then_with(|| right.hit.mtime_ms.cmp(&left.hit.mtime_ms))
            .then_with(|| left.machine.cmp(&right.machine))
            .then_with(|| left.hit.section_ref.cmp(&right.hit.section_ref))
    });
    let candidate_count = items.len();
    items.truncate(options.limit);
    failures.sort();
    Ok(Federated {
        items,
        failures,
        candidate_count,
        capped: false,
    })
}

pub fn read_memory(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    request: &MemoryReadRequest,
) -> Result<MemoryReadValue> {
    request.validate()?;
    let value = if machine_id == LOCAL_MACHINE_ID {
        crate::memory_search::read_memory(paths, request)?
    } else {
        let machine = machine_by_id(config, machine_id)
            .ok_or_else(|| anyhow!("unknown machine '{machine_id}'"))?;
        match rpc(
            paths,
            machine,
            RpcOperation::MemoryRead {
                request: request.clone(),
            },
            Duration::from_secs(config.multi_machine.timeout_seconds()),
        )
        .with_context(|| {
            format!("memory read on '{machine_id}'; upgrade peer for memory retrieval")
        })? {
            RpcPayload::MemoryDocument { document } => *document,
            RpcPayload::Error { message } => bail!("memory read failed: {message}"),
            _ => bail!("unexpected memory read response; upgrade peer for memory retrieval"),
        }
    };
    if value.memory_id != request.memory_id {
        bail!("memory read returned a different document");
    }
    if value.text.chars().count() > request.max_chars {
        bail!("memory read exceeded requested content budget");
    }
    if value.content.returned_chars != value.text.chars().count()
        || value.content.returned_chars > value.content.total_chars
    {
        bail!("memory read returned inconsistent content metadata");
    }
    Ok(value)
}

pub fn federated_sessions(
    paths: &Paths,
    config: &UserConfig,
    requested: &[String],
    spec: &SessionListSpec,
) -> Result<Federated<LocatedSession>> {
    let ids = selected_machine_ids(config, requested)?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        for id in &ids {
            let tx = tx.clone();
            let spec = spec.clone();
            if id == LOCAL_MACHINE_ID {
                let paths = paths.clone();
                scope.spawn(move || {
                    let _ = tx.send((LOCAL_MACHINE_ID.to_string(), sessions_local(&paths, &spec)));
                });
            } else {
                let machine = config
                    .machines
                    .iter()
                    .find(|machine| machine.id == *id)
                    .expect("selected machines were validated")
                    .clone();
                scope.spawn(move || {
                    let result = rpc_sessions(paths, config, &machine, spec);
                    let _ = tx.send((machine.id.clone(), result));
                });
            }
        }
        drop(tx);
    });

    let mut successes = Vec::new();
    let mut failures = Vec::new();
    for (machine, result) in rx {
        match result {
            Ok(sessions) => successes.push((machine, sessions)),
            Err(err) => failures.push((machine, err.to_string())),
        }
    }
    if successes.is_empty() {
        bail!(
            "all machine session queries failed: {}",
            failures
                .iter()
                .map(|(machine, error)| format!("{machine}: {error}"))
                .collect::<Vec<_>>()
                .join("; ")
        );
    }
    Ok(merge_sessions(
        successes,
        failures,
        spec.limit,
        spec.profile.as_deref(),
    ))
}

/// A federated session list in which peers too old for the sessions operation answered with
/// their newest records.
#[derive(Debug)]
pub struct FederatedSessionList {
    /// Rows of every machine that listed its sessions, merged as by [`federated_sessions`];
    /// `failures` covers every selected machine.
    pub sessions: Federated<LocatedSession>,
    /// Newest records of each peer that predates the sessions operation, newest first, for the
    /// caller to group into sessions and filter.
    pub recent: Vec<LocatedRecord>,
    /// The local machine was selected but has no session catalog yet; the caller lists its
    /// sessions from the local index instead of reporting it unavailable.
    pub local_without_catalog: bool,
}

enum MachineSessions {
    Listed(Vec<SessionListing>),
    Recent(Vec<(f32, Record)>),
    WithoutCatalog,
}

/// [`federated_sessions`], except that a peer which rejects the sessions operation as an
/// older Memex does answers with its `recent_limit` newest records instead of failing, and a
/// local machine without a session catalog is left to the caller.
pub fn federated_sessions_or_recent(
    paths: &Paths,
    config: &UserConfig,
    requested: &[String],
    spec: &SessionListSpec,
    recent_limit: usize,
) -> Result<FederatedSessionList> {
    let ids = selected_machine_ids(config, requested)?;
    let timeout = Duration::from_secs(config.multi_machine.timeout_seconds());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        for id in &ids {
            let tx = tx.clone();
            let spec = spec.clone();
            if id == LOCAL_MACHINE_ID {
                let paths = paths.clone();
                scope.spawn(move || {
                    let result = sessions_local(&paths, &spec);
                    let listed_any = matches!(&result, Ok(sessions) if !sessions.is_empty());
                    let result =
                        if !listed_any && !AnalyticsStore::is_ready(analytics_path(&paths.state)) {
                            Ok(MachineSessions::WithoutCatalog)
                        } else {
                            result.map(MachineSessions::Listed)
                        };
                    let _ = tx.send((LOCAL_MACHINE_ID.to_string(), result));
                });
            } else {
                let machine = config
                    .machines
                    .iter()
                    .find(|machine| machine.id == *id)
                    .expect("selected machines were validated")
                    .clone();
                scope.spawn(move || {
                    let project_grouping = spec.project_grouping;
                    let result = match rpc_sessions(paths, config, &machine, spec) {
                        Err(error) if peer_rejected_request(&error) => rpc_records(
                            paths,
                            &machine,
                            RpcOperation::Recent {
                                limit: recent_limit,
                                project_grouping,
                            },
                            timeout,
                            "recent sessions",
                        )
                        .map(MachineSessions::Recent),
                        result => result.map(MachineSessions::Listed),
                    };
                    let _ = tx.send((machine.id.clone(), result));
                });
            }
        }
        drop(tx);
    });

    let mut listed = Vec::new();
    let mut recent = Vec::new();
    let mut local_without_catalog = false;
    let mut failures = Vec::new();
    let mut successes = 0usize;
    for (machine, result) in rx {
        match result {
            Ok(MachineSessions::Listed(sessions)) => {
                successes += 1;
                listed.push((machine, sessions));
            }
            Ok(MachineSessions::Recent(records)) => {
                successes += 1;
                recent.extend(records.into_iter().map(|(score, record)| LocatedRecord {
                    machine: machine.clone(),
                    score,
                    record,
                    rollup: None,
                }));
            }
            Ok(MachineSessions::WithoutCatalog) => {
                successes += 1;
                local_without_catalog = true;
            }
            Err(err) => failures.push((machine, err.to_string())),
        }
    }
    if successes == 0 {
        bail!(
            "all machine session queries failed: {}",
            failures
                .iter()
                .map(|(machine, error)| format!("{machine}: {error}"))
                .collect::<Vec<_>>()
                .join("; ")
        );
    }
    recent.sort_by_key(|item| std::cmp::Reverse(item.record.ts));
    Ok(FederatedSessionList {
        sessions: merge_sessions(listed, failures, spec.limit, spec.profile.as_deref()),
        recent,
        local_without_catalog,
    })
}

/// True when a peer could not parse a request, as a Memex older than the operation cannot:
/// it exits with this message for an unknown operation or an older shape of a known one.
fn peer_rejected_request(error: &anyhow::Error) -> bool {
    format!("{error:#}").contains("invalid memex RPC request")
}

fn merge_sessions(
    successes: Vec<(String, Vec<SessionListing>)>,
    mut failures: Vec<(String, String)>,
    limit: usize,
    profile: Option<&str>,
) -> Federated<LocatedSession> {
    let mut items = successes
        .into_iter()
        .flat_map(|(machine, sessions)| {
            sessions.into_iter().map(move |mut listing| {
                // A machine running an older memex neither reports nor filters by profile.
                let session = &mut listing.session;
                session.profile = session.profile.take().or_else(|| {
                    crate::analytics::session_profile(session.source, &session.source_path)
                });
                LocatedSession {
                    machine: machine.clone(),
                    session: listing.session,
                    resume_cmd: listing.resume_cmd,
                    resume_cwd: listing.resume_cwd,
                }
            })
        })
        .filter(|item| profile.is_none() || item.session.profile.as_deref() == profile)
        .collect::<Vec<_>>();

    items.sort_by(|left, right| {
        right
            .session
            .last_at
            .cmp(&left.session.last_at)
            .then_with(|| right.session.started_at.cmp(&left.session.started_at))
            .then_with(|| left.machine.cmp(&right.machine))
            .then_with(|| {
                left.session
                    .source
                    .storage_label()
                    .cmp(right.session.source.storage_label())
            })
            .then_with(|| left.session.session_id.cmp(&right.session.session_id))
            .then_with(|| left.session.source_path.cmp(&right.session.source_path))
    });
    failures.sort_by(|left, right| left.0.cmp(&right.0));
    let candidate_count = items.len();
    items.truncate(limit);
    Federated {
        items,
        failures,
        candidate_count,
        capped: false,
    }
}

pub fn session_records(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    session_id: &str,
    source_path: &str,
) -> Result<Vec<Record>> {
    Ok(session_context(paths, config, machine_id, session_id, source_path)?.records)
}

pub fn session_context(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    session_id: &str,
    source_path: &str,
) -> Result<SessionContext> {
    if machine_id == LOCAL_MACHINE_ID {
        let index = SearchIndex::open_or_create(&paths.index)?;
        return Ok(SessionContext::new(
            records_for_session(&index, session_id, source_path)?,
            source_path,
            session_id,
            config,
        ));
    }
    let machine = config
        .machines
        .iter()
        .find(|machine| machine.id == machine_id)
        .ok_or_else(|| anyhow!("unknown machine '{machine_id}'"))?;
    match rpc(
        paths,
        machine,
        RpcOperation::Session {
            session_id: session_id.to_string(),
            source_path: source_path.to_string(),
        },
        Duration::from_secs(config.multi_machine.timeout_seconds()),
    )? {
        RpcPayload::Session { context } => Ok(context),
        RpcPayload::Error { message } => Err(anyhow!("session failed: {message}")),
        other => Err(anyhow!("session returned unexpected response: {other:?}")),
    }
}

pub fn record_by_doc_id(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    doc_id: u64,
) -> Result<Record> {
    if machine_id == LOCAL_MACHINE_ID {
        let index = SearchIndex::open_or_create(&paths.index)?;
        return index
            .get_by_doc_id(doc_id)?
            .ok_or_else(|| anyhow!("doc_id not found"));
    }
    let machine = config
        .machines
        .iter()
        .find(|machine| machine.id == machine_id)
        .ok_or_else(|| anyhow!("unknown machine '{machine_id}'"))?;
    match rpc(
        paths,
        machine,
        RpcOperation::Show { doc_id },
        Duration::from_secs(config.multi_machine.timeout_seconds()),
    )? {
        RpcPayload::Record { record } => Ok(*record),
        RpcPayload::Error { message } => Err(anyhow!("show failed: {message}")),
        other => Err(anyhow!("show returned unexpected response: {other:?}")),
    }
}

/// Resolve a record on exactly the machine that supplied its retrieval reference.
/// Legacy document-ID reads retain the existing RPC operation for older peers.
pub fn record_by_selector(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    selector: &ContextSelector,
) -> Result<Record> {
    if let ContextSelector::DocId {
        id,
        session_id: None,
        source: None,
    } = selector
    {
        return record_by_doc_id(paths, config, machine_id, *id);
    }
    if machine_id == LOCAL_MACHINE_ID {
        return resolve_record(&SearchIndex::open_or_create(&paths.index)?, selector);
    }
    let machine = machine_by_id(config, machine_id)
        .ok_or_else(|| anyhow!("unknown machine '{machine_id}'"))?;
    match rpc(
        paths,
        machine,
        RpcOperation::ResolveRecord {
            selector: selector.clone(),
        },
        Duration::from_secs(config.multi_machine.timeout_seconds()),
    )? {
        RpcPayload::Record { record } => Ok(*record),
        RpcPayload::Error { message } => Err(anyhow!("record resolution failed: {message}")),
        other => Err(anyhow!(
            "record resolution returned unexpected response: {other:?}"
        )),
    }
}

pub fn context_on_machine(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    selector: &ContextSelector,
    options: ContextOptions,
) -> Result<ContextResult> {
    options.validate()?;
    if machine_id == LOCAL_MACHINE_ID {
        return context_records(
            &SearchIndex::open_or_create(&paths.index)?,
            selector,
            options,
        );
    }
    let machine = machine_by_id(config, machine_id)
        .ok_or_else(|| anyhow!("unknown machine '{machine_id}'"))?;
    match rpc(
        paths,
        machine,
        RpcOperation::Context {
            selector: selector.clone(),
            options,
        },
        Duration::from_secs(config.multi_machine.timeout_seconds()),
    )? {
        RpcPayload::Context { context } => Ok(context),
        RpcPayload::Error { message } => Err(anyhow!("context failed: {message}")),
        other => Err(anyhow!("context returned unexpected response: {other:?}")),
    }
}

pub fn read_record(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    selector: &ContextSelector,
    field: Option<ReadField>,
    offset_chars: usize,
    max_chars: Option<usize>,
) -> Result<BoundedRecord> {
    validate_context_selector(selector)?;
    if max_chars == Some(0) {
        bail!("max_chars must be greater than zero for a record read");
    }
    if max_chars.is_none() {
        let record = record_by_selector(paths, config, machine_id, selector)?;
        let mut budget = ReadBudget::from_remaining(None);
        let bounded = apply_record_budget(record, &mut budget, field, offset_chars)?;
        validate_bounded_record(&bounded, selector, None)?;
        return Ok(bounded);
    }
    if machine_id == LOCAL_MACHINE_ID {
        let record = resolve_record(&SearchIndex::open_or_create(&paths.index)?, selector)?;
        let mut budget = ReadBudget::from_remaining(max_chars);
        return apply_record_budget(record, &mut budget, field, offset_chars);
    }
    let machine = machine_by_id(config, machine_id)
        .ok_or_else(|| anyhow!("unknown machine '{machine_id}'"))?;
    let response = rpc(
        paths,
        machine,
        RpcOperation::ReadRecord {
            selector: selector.clone(),
            field,
            offset_chars,
            max_chars: max_chars.expect("bounded branch"),
        },
        Duration::from_secs(config.multi_machine.timeout_seconds()),
    )
    .with_context(|| bounded_rpc_help(machine_id, "record read"))?;
    match response {
        RpcPayload::BoundedRecord { record } => {
            validate_bounded_record(&record, selector, max_chars)?;
            Ok(*record)
        }
        RpcPayload::Error { message } => Err(anyhow!("record read failed: {message}")),
        other => Err(anyhow!(
            "record read returned an unexpected response; upgrade peer for bounded reads: {other:?}"
        )),
    }
}

pub fn read_context(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    selector: &ContextSelector,
    options: ContextOptions,
    offset: usize,
    max_chars: Option<usize>,
) -> Result<BoundedContext> {
    validate_context_selector(selector)?;
    options.validate()?;
    if max_chars.is_none() {
        let context = context_on_machine(paths, config, machine_id, selector, options)?;
        let bounded = apply_context_budget(context, offset, None)?;
        validate_bounded_context(&bounded, selector, offset, None)?;
        return Ok(bounded);
    }
    if machine_id == LOCAL_MACHINE_ID {
        let context = context_records(
            &SearchIndex::open_or_create(&paths.index)?,
            selector,
            options,
        )?;
        return apply_context_budget(context, offset, max_chars);
    }
    let machine = machine_by_id(config, machine_id)
        .ok_or_else(|| anyhow!("unknown machine '{machine_id}'"))?;
    let response = rpc(
        paths,
        machine,
        RpcOperation::ReadContext {
            selector: selector.clone(),
            options,
            offset,
            max_chars: max_chars.expect("bounded branch"),
        },
        Duration::from_secs(config.multi_machine.timeout_seconds()),
    )
    .with_context(|| bounded_rpc_help(machine_id, "context read"))?;
    match response {
        RpcPayload::BoundedContext { context } => {
            validate_bounded_context(&context, selector, offset, max_chars)?;
            Ok(context)
        }
        RpcPayload::Error { message } => Err(anyhow!("context read failed: {message}")),
        other => Err(anyhow!(
            "context read returned an unexpected response; upgrade peer for bounded reads: {other:?}"
        )),
    }
}

pub fn read_session_pages(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    requests: &[SessionPageRequest],
    max_chars: Option<usize>,
) -> Result<Vec<BoundedSessionPage>> {
    validate_session_batch(requests)?;
    if max_chars.is_none() {
        let contexts = batch_session_contexts(paths, config, machine_id, requests)?;
        let pages = apply_session_pages_budget(contexts, None)?;
        validate_bounded_session_pages(&pages, requests, None)?;
        return Ok(pages);
    }
    if machine_id == LOCAL_MACHINE_ID {
        let contexts = session_pages_local(paths, requests)?;
        return apply_session_pages_budget(contexts, max_chars);
    }
    let machine = machine_by_id(config, machine_id)
        .ok_or_else(|| anyhow!("unknown machine '{machine_id}'"))?;
    let response = rpc(
        paths,
        machine,
        RpcOperation::ReadSessionPages {
            requests: requests.to_vec(),
            max_chars: max_chars.expect("bounded branch"),
        },
        Duration::from_secs(config.multi_machine.timeout_seconds()),
    )
    .with_context(|| bounded_rpc_help(machine_id, "session-page read"))?;
    match response {
        RpcPayload::BoundedSessionPages { pages } => {
            validate_bounded_session_pages(&pages, requests, max_chars)?;
            Ok(pages)
        }
        RpcPayload::Error { message } => Err(PeerSessionPageError { message }.into()),
        other => Err(anyhow!(
            "session-page read returned an unexpected response; upgrade peer for bounded reads: {other:?}"
        )),
    }
}

pub fn session_page_context(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    request: &SessionPageRequest,
) -> Result<SessionPageContext> {
    validate_session_page_request(request)?;
    if machine_id == LOCAL_MACHINE_ID {
        return session_pages_local(paths, std::slice::from_ref(request))
            .map(|mut contexts| contexts.remove(0));
    }
    let machine = config
        .machines
        .iter()
        .find(|machine| machine.id == machine_id)
        .ok_or_else(|| anyhow!("unknown machine '{machine_id}'"))?;
    match rpc(
        paths,
        machine,
        RpcOperation::SessionPage {
            request: request.clone(),
        },
        Duration::from_secs(config.multi_machine.timeout_seconds()),
    )? {
        RpcPayload::SessionPage { context } => {
            validate_session_page_context(&context, request)?;
            Ok(context)
        }
        RpcPayload::Error { message } => Err(anyhow!("session page failed: {message}")),
        other => Err(anyhow!(
            "session page returned unexpected response: {other:?}"
        )),
    }
}

pub fn batch_session_contexts(
    paths: &Paths,
    config: &UserConfig,
    machine_id: &str,
    requests: &[SessionPageRequest],
) -> Result<Vec<SessionPageContext>> {
    validate_session_batch(requests)?;
    if machine_id == LOCAL_MACHINE_ID {
        return session_pages_local(paths, requests);
    }
    let machine = config
        .machines
        .iter()
        .find(|machine| machine.id == machine_id)
        .ok_or_else(|| anyhow!("unknown machine '{machine_id}'"))?;
    match rpc(
        paths,
        machine,
        RpcOperation::SessionBatch {
            requests: requests.to_vec(),
        },
        Duration::from_secs(config.multi_machine.timeout_seconds()),
    )? {
        RpcPayload::SessionBatch { contexts } => {
            if contexts.len() != requests.len() {
                bail!(
                    "session batch returned {} contexts for {} requests",
                    contexts.len(),
                    requests.len()
                );
            }
            for (context, request) in contexts.iter().zip(requests) {
                validate_session_page_context(context, request)?;
            }
            Ok(contexts)
        }
        RpcPayload::Error { message } => Err(anyhow!("session batch failed: {message}")),
        other => Err(anyhow!(
            "session batch returned unexpected response: {other:?}"
        )),
    }
}

/// Reads local session pages from the index as it stands; entry points refresh it once per
/// operation with [`refresh_local_sessions`] first.
fn session_pages_local(
    paths: &Paths,
    requests: &[SessionPageRequest],
) -> Result<Vec<SessionPageContext>> {
    requests
        .iter()
        .map(|request| session_page_context_local(paths, request))
        .collect()
}

fn session_page_context_local(
    paths: &Paths,
    request: &SessionPageRequest,
) -> Result<SessionPageContext> {
    let index = SearchIndex::open_or_create(&paths.index)?;
    let (records, total) = records_for_session_page(&index, request)?;
    let source = records
        .first()
        .map(|r| r.source)
        .unwrap_or_else(|| crate::sources::classify_path(&request.source_path));
    let next_offset = (request.offset.saturating_add(records.len()) < total)
        .then_some(request.offset.saturating_add(records.len()));
    Ok(SessionPageContext {
        session_id: request.session_id.clone(),
        source_path: request.source_path.clone(),
        records,
        cwd: crate::sources::session_cwd(
            source,
            std::path::Path::new(&request.source_path),
            &request.session_id,
        ),
        offset: request.offset,
        total,
        next_offset,
    })
}

fn validate_session_page_request(request: &SessionPageRequest) -> Result<()> {
    if request.session_id.is_empty() {
        bail!("session page session_id must not be empty");
    }
    if request.limit == 0 {
        bail!("session page limit must be greater than zero");
    }
    if request.limit > MAX_SESSION_PAGE_SIZE {
        bail!(
            "session page limit {} exceeds maximum {}",
            request.limit,
            MAX_SESSION_PAGE_SIZE
        );
    }
    Ok(())
}

fn validate_session_batch(requests: &[SessionPageRequest]) -> Result<()> {
    if requests.len() > MAX_SESSION_BATCH_SIZE {
        bail!(
            "session batch size {} exceeds maximum {}",
            requests.len(),
            MAX_SESSION_BATCH_SIZE
        );
    }
    for request in requests {
        validate_session_page_request(request)?;
    }
    Ok(())
}

fn validate_session_page_context(
    context: &SessionPageContext,
    request: &SessionPageRequest,
) -> Result<()> {
    if context.session_id != request.session_id || context.source_path != request.source_path {
        bail!("session page response does not match its request");
    }
    if context.offset != request.offset {
        bail!("session page response has an unexpected offset");
    }
    if context.records.len() > request.limit {
        bail!("session page response exceeds its requested limit");
    }
    if context.offset > context.total {
        if !context.records.is_empty() || context.next_offset.is_some() {
            bail!("session page response has invalid out-of-range offset");
        }
        return Ok(());
    }
    let expected_next = context
        .offset
        .checked_add(context.records.len())
        .ok_or_else(|| anyhow!("session page response has overflowing pagination metadata"))?;
    if context.total < expected_next {
        bail!("session page response has invalid pagination total");
    }
    if expected_next < context.total {
        if context.records.is_empty() || context.next_offset != Some(expected_next) {
            bail!("session page response has inconsistent continuation metadata");
        }
    } else if context.next_offset.is_some() {
        bail!("session page response has invalid pagination metadata");
    }
    Ok(())
}

fn apply_record_budget(
    mut record: Record,
    budget: &mut ReadBudget,
    field: Option<ReadField>,
    offset_chars: usize,
) -> Result<BoundedRecord> {
    let record_id = canonical_record_id(&record);
    let content = budget.apply(&mut record, field, offset_chars)?;
    Ok(BoundedRecord {
        record_id,
        record,
        content,
    })
}

fn apply_context_budget(
    mut context: ContextResult,
    offset: usize,
    max_chars: Option<usize>,
) -> Result<BoundedContext> {
    let order = if max_chars.is_some() {
        context
            .records
            .sort_by_key(|item| item.relation != ContextRelation::Anchor);
        "anchor_first"
    } else {
        "chronological"
    };
    let total = context.records.len();
    let mut budget = ReadBudget::from_remaining(max_chars);
    let mut records = Vec::new();
    if max_chars != Some(0) {
        for item in context.records.into_iter().skip(offset) {
            if budget.remaining() == Some(0) {
                break;
            }
            let bounded = apply_record_budget(item.record, &mut budget, None, 0)?;
            records.push(BoundedContextRecord {
                record_id: bounded.record_id,
                relation: item.relation,
                distance: item.distance,
                record: bounded.record,
                content: bounded.content,
            });
        }
    }
    let next_offset = bounded_next_offset(offset, records.len(), total);
    Ok(BoundedContext {
        anchor_record_id: context.anchor_record_id,
        order: order.to_string(),
        offset,
        total,
        next_offset,
        records,
    })
}

fn apply_session_pages_budget(
    contexts: Vec<SessionPageContext>,
    max_chars: Option<usize>,
) -> Result<Vec<BoundedSessionPage>> {
    let mut budget = ReadBudget::from_remaining(max_chars);
    contexts
        .into_iter()
        .map(|context| {
            let mut records = Vec::new();
            if budget.remaining() != Some(0) {
                for record in context.records {
                    if budget.remaining() == Some(0) {
                        break;
                    }
                    records.push(apply_record_budget(record, &mut budget, None, 0)?);
                }
            }
            Ok(BoundedSessionPage {
                session_id: context.session_id,
                source_path: context.source_path,
                cwd: context.cwd,
                offset: context.offset,
                total: context.total,
                next_offset: bounded_next_offset(context.offset, records.len(), context.total),
                records,
            })
        })
        .collect()
}

fn bounded_next_offset(offset: usize, returned: usize, total: usize) -> Option<usize> {
    let end = offset.saturating_add(returned);
    (end < total).then_some(end)
}

fn validate_context_selector(selector: &ContextSelector) -> Result<()> {
    let (id, session_id) = match selector {
        ContextSelector::RecordId { id, session_id, .. }
        | ContextSelector::EventId { id, session_id, .. } => (Some(id.as_str()), session_id),
        ContextSelector::DocId { session_id, .. } => (None, session_id),
    };
    if id.is_some_and(str::is_empty) {
        bail!("record selector id must not be empty");
    }
    if session_id.as_deref().is_some_and(str::is_empty) {
        bail!("record selector session_id must not be empty");
    }
    Ok(())
}

fn record_matches_selector(record: &Record, selector: &ContextSelector) -> bool {
    let (session_id, source, identity_matches) = match selector {
        ContextSelector::RecordId {
            id,
            session_id,
            source,
        } => (session_id, source, canonical_record_id(record) == *id),
        ContextSelector::DocId {
            id,
            session_id,
            source,
        } => (session_id, source, record.doc_id == *id),
        ContextSelector::EventId {
            id,
            session_id,
            source,
        } => (
            session_id,
            source,
            record.links.event_id.as_deref() == Some(id.as_str()),
        ),
    };
    identity_matches
        && session_id
            .as_deref()
            .is_none_or(|session_id| record.session_id == session_id)
        && source.is_none_or(|source| record.source == source)
}

fn validate_content_page(record: &Record, content: &ContentPage) -> Result<usize> {
    let actual = record.text.chars().count()
        + record
            .tool_input
            .as_deref()
            .map_or(0, |value| value.chars().count())
        + record
            .tool_output
            .as_deref()
            .map_or(0, |value| value.chars().count());
    if actual != content.returned_chars {
        bail!("bounded response content length does not match returned_chars");
    }
    if content.returned_chars > content.total_chars {
        bail!("bounded response returned_chars exceeds total_chars");
    }
    if content.truncated == content.continuations.is_empty() {
        bail!("bounded response has inconsistent truncation metadata");
    }
    let mut fields = Vec::new();
    for continuation in &content.continuations {
        if continuation.offset_chars > continuation.total_chars {
            bail!("bounded response has invalid continuation metadata");
        }
        if fields.contains(&continuation.field) {
            bail!("bounded response repeats a continuation field");
        }
        fields.push(continuation.field);
    }
    Ok(actual)
}

fn validate_bounded_record(
    bounded: &BoundedRecord,
    selector: &ContextSelector,
    max_chars: Option<usize>,
) -> Result<()> {
    if bounded.record_id != canonical_record_id(&bounded.record) {
        bail!("record read returned a non-canonical record identity");
    }
    if !record_matches_selector(&bounded.record, selector) {
        bail!("record read response does not match its selector");
    }
    let returned = validate_content_page(&bounded.record, &bounded.content)?;
    if max_chars.is_some_and(|max_chars| returned > max_chars) {
        bail!("record read response exceeds its requested character budget");
    }
    Ok(())
}

fn validate_bounded_context(
    context: &BoundedContext,
    selector: &ContextSelector,
    offset: usize,
    max_chars: Option<usize>,
) -> Result<()> {
    if context.offset != offset {
        bail!("context read response has an unexpected offset");
    }
    let expected_order = if max_chars.is_some() {
        "anchor_first"
    } else {
        "chronological"
    };
    if context.order != expected_order {
        bail!("context read response has an unexpected order");
    }
    validate_bounded_pagination(
        context.offset,
        context.total,
        context.next_offset,
        context.records.len(),
        "context read",
    )?;
    let mut returned = 0usize;
    let mut anchor_count = 0usize;
    for item in &context.records {
        if item.record_id != canonical_record_id(&item.record) {
            bail!("context read returned a non-canonical record identity");
        }
        if item.relation == ContextRelation::Anchor {
            anchor_count += 1;
            if item.record_id != context.anchor_record_id
                || !record_matches_selector(&item.record, selector)
            {
                bail!("context read returned the wrong anchor record");
            }
        }
        returned = returned
            .checked_add(validate_content_page(&item.record, &item.content)?)
            .ok_or_else(|| anyhow!("context read character count overflowed"))?;
    }
    if max_chars.is_some_and(|max_chars| returned > max_chars) {
        bail!("context read response exceeds its requested character budget");
    }
    if max_chars.is_some_and(|max_chars| max_chars > 0) && offset == 0 {
        if context.records.first().is_none_or(|item| {
            item.relation != ContextRelation::Anchor
                || item.record_id != context.anchor_record_id
                || !record_matches_selector(&item.record, selector)
        }) || anchor_count != 1
        {
            bail!("bounded context response does not begin with exactly the selected anchor");
        }
    } else if anchor_count > 1 {
        bail!("context read response contains duplicate anchors");
    }
    Ok(())
}

fn validate_bounded_session_pages(
    pages: &[BoundedSessionPage],
    requests: &[SessionPageRequest],
    max_chars: Option<usize>,
) -> Result<()> {
    if pages.len() != requests.len() {
        bail!(
            "session-page read returned {} pages for {} requests",
            pages.len(),
            requests.len()
        );
    }
    let mut returned = 0usize;
    for (page, request) in pages.iter().zip(requests) {
        if page.session_id != request.session_id
            || page.source_path != request.source_path
            || page.offset != request.offset
        {
            bail!("session-page read response does not match its request");
        }
        if page.records.len() > request.limit {
            bail!("session-page read response exceeds its requested record limit");
        }
        validate_bounded_pagination(
            page.offset,
            page.total,
            page.next_offset,
            page.records.len(),
            "session-page read",
        )?;
        for bounded in &page.records {
            if bounded.record_id != canonical_record_id(&bounded.record) {
                bail!("session-page read returned a non-canonical record identity");
            }
            if bounded.record.session_id != request.session_id
                || (!request.source_path.is_empty()
                    && bounded.record.source_path != request.source_path)
            {
                bail!("session-page read returned a record outside its requested session");
            }
            returned = returned
                .checked_add(validate_content_page(&bounded.record, &bounded.content)?)
                .ok_or_else(|| anyhow!("session-page read character count overflowed"))?;
        }
    }
    if max_chars.is_some_and(|max_chars| returned > max_chars) {
        bail!("session-page read response exceeds its requested character budget");
    }
    Ok(())
}

fn validate_bounded_pagination(
    offset: usize,
    total: usize,
    next_offset: Option<usize>,
    returned: usize,
    context: &str,
) -> Result<()> {
    if offset > total {
        if returned != 0 || next_offset.is_some() {
            bail!("{context} response has invalid out-of-range pagination");
        }
        return Ok(());
    }
    let expected_end = offset
        .checked_add(returned)
        .ok_or_else(|| anyhow!("{context} response has overflowing pagination metadata"))?;
    if expected_end > total {
        bail!("{context} response has an invalid pagination total");
    }
    let expected_next = (expected_end < total).then_some(expected_end);
    if next_offset != expected_next {
        bail!("{context} response has inconsistent continuation metadata");
    }
    Ok(())
}

fn bounded_rpc_help(machine_id: &str, operation: &str) -> String {
    format!(
        "{operation} requires bounded-read RPC support on machine '{machine_id}'; upgrade peer for bounded reads"
    )
}

pub fn machine_by_id<'a>(config: &'a UserConfig, id: &str) -> Option<&'a MachineConfig> {
    config.machines.iter().find(|machine| machine.id == id)
}

fn usage_spec_for_machine(spec: &UsageSpec, machine: &str) -> UsageSpec {
    let mut machine_spec = spec.clone();
    if let Some(keys) = &spec.machine_session_keys {
        machine_spec.session_keys = Some(
            keys.iter()
                .filter(|(key_machine, _, _)| key_machine == machine)
                .map(|(_, source, session_id)| (source.clone(), session_id.clone()))
                .collect(),
        );
        machine_spec.machine_session_keys = None;
    }
    machine_spec
}

pub fn federated_usage(
    paths: &Paths,
    config: &UserConfig,
    requested: &[String],
    spec: &UsageSpec,
) -> Result<UsageReportWire> {
    let ids = selected_machine_ids(config, requested)?;
    let timeout = Duration::from_secs(config.multi_machine.timeout_seconds());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        for id in &ids {
            let tx = tx.clone();
            let spec = usage_spec_for_machine(spec, id);
            if id == LOCAL_MACHINE_ID {
                let paths = paths.clone();
                let config = config.clone();
                scope.spawn(move || {
                    let result = usage_local(&paths, &config, &spec);
                    let _ = tx.send((LOCAL_MACHINE_ID.to_string(), result));
                });
            } else {
                let machine = config
                    .machines
                    .iter()
                    .find(|machine| machine.id == *id)
                    .expect("selected machines were validated")
                    .clone();
                scope.spawn(move || {
                    let result = match rpc(paths, &machine, RpcOperation::Usage { spec }, timeout) {
                        Ok(RpcPayload::Usage { report }) => Ok(*report),
                        Ok(RpcPayload::Error { message }) => Err(anyhow!(message)),
                        Ok(other) => Err(anyhow!("unexpected usage response: {other:?}")),
                        Err(err) => Err(err),
                    };
                    let _ = tx.send((machine.id.clone(), result));
                });
            }
        }
        drop(tx);
    });

    let mut reports = Vec::new();
    let mut failures = Vec::new();
    for (machine, result) in rx {
        match result {
            Ok(report) => reports.push((machine, report)),
            Err(err) => failures.push((machine, err.to_string())),
        }
    }
    if reports.is_empty() {
        bail!(
            "all machine usage scans failed: {}",
            failures
                .iter()
                .map(|(machine, error)| format!("{machine}: {error}"))
                .collect::<Vec<_>>()
                .join("; ")
        );
    }
    Ok(merge_usage_reports(reports, failures, spec.cost_mode))
}

pub fn federated_usage_activity(
    paths: &Paths,
    config: &UserConfig,
    requested: &[String],
    spec: &UsageSpec,
) -> Result<(Vec<UsageActivityPointWire>, bool)> {
    let ids = selected_machine_ids(config, requested)?;
    let timeout = Duration::from_secs(config.multi_machine.timeout_seconds());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        for id in &ids {
            let tx = tx.clone();
            let spec = usage_spec_for_machine(spec, id);
            if id == LOCAL_MACHINE_ID {
                let paths = paths.clone();
                let config = config.clone();
                scope.spawn(move || {
                    let result = usage_activity_local(&paths, &config, &spec);
                    let _ = tx.send((LOCAL_MACHINE_ID.to_string(), result));
                });
            } else {
                let machine = config
                    .machines
                    .iter()
                    .find(|machine| machine.id == *id)
                    .expect("selected machines were validated")
                    .clone();
                scope.spawn(move || {
                    let result = match rpc(
                        paths,
                        &machine,
                        RpcOperation::UsageActivity { spec },
                        timeout,
                    ) {
                        Ok(RpcPayload::UsageActivity { points, partial }) => Ok((points, partial)),
                        Ok(RpcPayload::Error { message }) => Err(anyhow!(message)),
                        Ok(other) => Err(anyhow!("unexpected usage activity response: {other:?}")),
                        Err(err) => Err(err),
                    };
                    let _ = tx.send((machine.id.clone(), result));
                });
            }
        }
        drop(tx);
    });
    let mut points = Vec::new();
    let mut partial = false;
    let mut successes = 0usize;
    let mut errors = Vec::new();
    for (machine, result) in rx {
        match result {
            Ok((mut machine_points, machine_partial)) => {
                successes += 1;
                partial |= machine_partial;
                for point in &mut machine_points {
                    point.machine.clone_from(&machine);
                }
                points.extend(machine_points);
            }
            Err(err) => {
                partial = true;
                errors.push(format!("{machine}: {err}"));
            }
        }
    }
    if successes == 0 {
        bail!(
            "all machine usage activity scans failed: {}",
            errors.join("; ")
        );
    }
    points.sort_by_key(|point| point.timestamp_ms);
    Ok((points, partial))
}

pub fn federated_session_activity(
    paths: &Paths,
    config: &UserConfig,
    requested: &[String],
    spec: &SessionActivitySpec,
) -> Result<(Vec<SessionActivityPointWire>, bool)> {
    let ids = selected_machine_ids(config, requested)?;
    let timeout = Duration::from_secs(config.multi_machine.timeout_seconds());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        for id in &ids {
            let tx = tx.clone();
            let spec = spec.clone();
            if id == LOCAL_MACHINE_ID {
                let paths = paths.clone();
                scope.spawn(move || {
                    let result = session_activity_local(&paths, &spec);
                    let _ = tx.send((LOCAL_MACHINE_ID.to_string(), result));
                });
            } else {
                let machine = config
                    .machines
                    .iter()
                    .find(|machine| machine.id == *id)
                    .expect("selected machines were validated")
                    .clone();
                scope.spawn(move || {
                    let result = match rpc(
                        paths,
                        &machine,
                        RpcOperation::SessionActivity { spec },
                        timeout,
                    ) {
                        Ok(RpcPayload::SessionActivity { points }) => Ok(points),
                        Ok(RpcPayload::Error { message }) => Err(anyhow!(message)),
                        Ok(other) => {
                            Err(anyhow!("unexpected session activity response: {other:?}"))
                        }
                        Err(err) => Err(err),
                    };
                    let _ = tx.send((machine.id.clone(), result));
                });
            }
        }
        drop(tx);
    });
    let mut points = Vec::new();
    let mut successes = 0usize;
    let mut errors = Vec::new();
    for (machine, result) in rx {
        match result {
            Ok(mut machine_points) => {
                successes += 1;
                for point in &mut machine_points {
                    point.machine.clone_from(&machine);
                }
                points.extend(machine_points);
            }
            Err(err) => errors.push(format!("{machine}: {err}")),
        }
    }
    if successes == 0 {
        bail!(
            "all machine session activity queries failed: {}",
            errors.join("; ")
        );
    }
    points.sort_by_key(|point| point.timestamp_ms);
    Ok((points, !errors.is_empty()))
}

/// Discovery deliberately ignores the configured default search subset and never
/// exposes transport commands, hosts, credentials, or index configuration.
pub fn configured_machine_summaries(config: &UserConfig) -> Result<Vec<serde_json::Value>> {
    let mut items = vec![serde_json::json!({"id": LOCAL_MACHINE_ID, "label": "This Mac"})];
    let mut seen = HashSet::from([LOCAL_MACHINE_ID.to_string()]);
    for machine in config.machines.iter().filter(|machine| machine.enabled()) {
        validate_machine(machine)?;
        if !seen.insert(machine.id.clone()) {
            bail!("duplicate machine id '{}'", machine.id);
        }
        items.push(serde_json::json!({
            "id": machine.id,
            "label": machine.label.as_deref().filter(|label| !label.trim().is_empty()).unwrap_or(&machine.id),
        }));
    }
    Ok(items)
}

pub(crate) fn remote_project_summaries(
    paths: &Paths,
    config: &UserConfig,
    id: &str,
    source: Option<SourceFilter>,
    tags: Vec<String>,
) -> Result<Vec<serde_json::Value>> {
    match metadata_rpc(
        paths,
        config,
        id,
        RpcOperation::Projects { source, tags },
        "projects",
    )? {
        RpcPayload::Projects { projects } => Ok(projects),
        _ => bail!("machine '{id}' returned an unexpected projects metadata response"),
    }
}

#[cfg(unix)]
pub(crate) fn remote_sessions(
    paths: &Paths,
    config: &UserConfig,
    id: &str,
    request: crate::cli::SessionsRequest,
) -> Result<Vec<serde_json::Value>> {
    match metadata_rpc(
        paths,
        config,
        id,
        RpcOperation::Sessions {
            input: SessionsInput::Request { request },
        },
        "sessions",
    )? {
        RpcPayload::Sessions { sessions, .. } => Ok(sessions),
        _ => bail!("machine '{id}' returned an unexpected sessions metadata response"),
    }
}

/// Change or inspect a session's user assignments on the machine that indexes it, so
/// that machine's own project and tag filters see them.
pub fn session_assignment(
    paths: &Paths,
    config: &UserConfig,
    machine: &str,
    request: &crate::session_meta::AssignmentRequest,
) -> Result<crate::session_meta::AssignmentReport> {
    if machine == LOCAL_MACHINE_ID {
        return crate::session_meta::apply_local(paths, request);
    }
    match metadata_rpc(
        paths,
        config,
        machine,
        RpcOperation::SessionAssignment {
            request: request.clone(),
        },
        "session assignment",
    )? {
        RpcPayload::SessionAssignment { report } => {
            let mut report = *report;
            report.machine = machine.to_string();
            Ok(report)
        }
        _ => bail!("machine '{machine}' returned an unexpected session assignment response"),
    }
}

pub(crate) fn remote_session_count(
    paths: &Paths,
    config: &UserConfig,
    id: &str,
    request: crate::cli::SessionsRequest,
    query: Option<String>,
) -> Result<crate::cli::SessionCount> {
    match metadata_rpc(
        paths,
        config,
        id,
        RpcOperation::SessionCount { request, query },
        "session count",
    )? {
        RpcPayload::SessionCount { count } => Ok(count),
        _ => bail!("machine '{id}' returned an unexpected session count metadata response"),
    }
}

pub(crate) fn remote_activity(
    paths: &Paths,
    config: &UserConfig,
    id: &str,
    request: crate::web::ActivityRequest,
    now: u64,
) -> Result<crate::web::RawActivityPayload> {
    remote_activity_with(&request, now, |operation| {
        metadata_rpc(paths, config, id, operation, "activity")
    })
}

fn remote_activity_with(
    request: &crate::web::ActivityRequest,
    now: u64,
    mut call: impl FnMut(RpcOperation) -> Result<RpcPayload>,
) -> Result<crate::web::RawActivityPayload> {
    match call(RpcOperation::HomeActivity {
        request: request.clone(),
        now,
    }) {
        Ok(RpcPayload::HomeActivity { activity }) => return Ok(activity),
        Err(error)
            if error
                .to_string()
                .contains("unknown variant `home_activity`") => {}
        Err(error) => return Err(error),
        _ => bail!("unexpected activity response"),
    }
    if !request.query.is_empty() {
        bail!("This machine needs a newer Memex build for activity filtered by search.");
    }
    let since_ms = request
        .range
        .map(|range| range.since_ms(now))
        .unwrap_or_else(|| Some(now.saturating_sub(request.days as u64 * 86_400_000)));
    let operation = match request.metric {
        crate::web::ActivityMetric::Sessions => RpcOperation::SessionActivity {
            spec: SessionActivitySpec {
                source: request.source,
                project: request.project.clone(),
                project_grouping: ProjectGrouping::Flat,
                since_ms,
                until_ms: None,
                kind: Some(request.origin),
            },
        },
        crate::web::ActivityMetric::Tokens => RpcOperation::UsageActivity {
            spec: UsageSpec {
                source: request.source,
                project: request.project.clone(),
                project_grouping: ProjectGrouping::Flat,
                session_keys: None,
                machine_session_keys: None,
                since_ms,
                until_ms: None,
                cost_mode: CostMode::Source,
                include_events: false,
                memo_ttl_ms: 60_000,
                kind: Some(request.origin),
            },
        },
    };
    match call(operation)? {
        RpcPayload::SessionActivity { points }
            if matches!(request.metric, crate::web::ActivityMetric::Sessions) =>
        {
            Ok(crate::web::RawActivityPayload::from_remote_points(
                points
                    .into_iter()
                    .map(|point| (point.timestamp_ms, point.source, 1)),
                request,
                false,
            ))
        }
        RpcPayload::UsageActivity { points, partial }
            if matches!(request.metric, crate::web::ActivityMetric::Tokens) =>
        {
            Ok(crate::web::RawActivityPayload::from_remote_points(
                points
                    .into_iter()
                    .map(|point| (point.timestamp_ms, point.source, point.total_tokens)),
                request,
                partial,
            ))
        }
        _ => bail!("unexpected legacy activity response"),
    }
}

fn metadata_rpc(
    paths: &Paths,
    config: &UserConfig,
    id: &str,
    operation: RpcOperation,
    name: &str,
) -> Result<RpcPayload> {
    let machine = config
        .machines
        .iter()
        .find(|machine| machine.id == id)
        .ok_or_else(|| anyhow!("unknown machine '{id}'"))?;
    let response = rpc(
        paths,
        machine,
        operation,
        Duration::from_secs(config.multi_machine.timeout_seconds()),
    );
    let response = match response {
        Ok(RpcPayload::Error { message }) => Err(anyhow!(message)),
        value => value,
    };
    response.map_err(|error| {
        let message = error.to_string();
        if message.contains("unknown variant") || message.contains("unsupported RPC protocol") {
            anyhow!("machine '{id}' does not support {name} metadata; update Memex on that peer to use this view. {message}")
        } else { error }
    })
}

pub fn remote_shell_command(machine: &MachineConfig, command: &str) -> Result<String> {
    validate_machine(machine)?;
    let target = machine
        .ssh_target()
        .ok_or_else(|| anyhow!("machine '{}' has no SSH control transport", machine.id))?;
    Ok(format!(
        "ssh -t -- {} {}",
        shell_quote(target),
        shell_quote(command)
    ))
}

pub fn run_rpc_stdio(root: Option<std::path::PathBuf>) -> Result<()> {
    let paths = Paths::new(root)?;
    let config = UserConfig::load(&paths)?;
    let mut input = Vec::new();
    let mut stdin = std::io::stdin().take(MAX_RPC_REQUEST_BYTES as u64 + 1);
    stdin.read_to_end(&mut input)?;
    if input.len() > MAX_RPC_REQUEST_BYTES {
        bail!("RPC request exceeds maximum size of {MAX_RPC_REQUEST_BYTES} bytes");
    }
    let request: RpcRequest =
        serde_json::from_slice(&input).context("invalid memex RPC request")?;
    let response = if request.protocol != RPC_PROTOCOL {
        RpcPayload::Error {
            message: format!(
                "unsupported RPC protocol {}; expected {RPC_PROTOCOL}",
                request.protocol
            ),
        }
    } else {
        let report_progress = request.usage_progress
            && matches!(&request.request,
            RpcOperation::HomeActivity { request, .. } if request.metric == crate::web::ActivityMetric::Tokens);
        let action = || handle_rpc(&paths, &config, request.request, true);
        let result = if report_progress {
            crate::usage::with_usage_progress(action, |progress| {
                writeln!(
                    std::io::stderr(),
                    "MEMEX_PROGRESS {}",
                    serde_json::to_string(&progress)?
                )?;
                Ok(())
            })
            .and_then(|result| result)
        } else {
            action()
        };
        match result {
            Ok(response) => response,
            Err(err) => RpcPayload::Error {
                message: err.to_string(),
            },
        }
    };
    serde_json::to_writer(
        std::io::stdout(),
        &RpcResponse {
            protocol: RPC_PROTOCOL,
            response,
        },
    )?;
    Ok(())
}

/// Serve one native Memex federation RPC request (`RpcRequest` JSON) directly against a
/// `memex sync serve` hub's unified index and analytics store without scanning local disk
/// harness directories.
pub(crate) fn handle_hub_rpc(paths: &Paths, config: &UserConfig, input: &[u8]) -> Result<Vec<u8>> {
    if input.len() > MAX_RPC_REQUEST_BYTES {
        bail!("RPC request exceeds maximum size of {MAX_RPC_REQUEST_BYTES} bytes");
    }
    let request: RpcRequest = serde_json::from_slice(input).context("invalid memex RPC request")?;
    let response = if request.protocol != RPC_PROTOCOL {
        RpcPayload::Error {
            message: format!(
                "unsupported RPC protocol {}; expected {RPC_PROTOCOL}",
                request.protocol
            ),
        }
    } else if matches!(
        request.request,
        RpcOperation::SessionAssignment { .. } | RpcOperation::Index
    ) {
        // Sync hubs serve read-only federation over `/v1/rpc` so read tokens and RPC clients
        // can never mutate `session-metadata.sqlite` or run `Index` bypassing `write_lock`,
        // `hub.sqlite`, and `volume_dirty`.
        RpcPayload::Error {
            message:
                "mutating RPC operations are disabled on sync hubs; push metadata via /v1/push"
                    .to_string(),
        }
    } else {
        match handle_rpc(paths, config, request.request, false) {
            Ok(payload) => payload,
            Err(err) => RpcPayload::Error {
                message: err.to_string(),
            },
        }
    };
    Ok(serde_json::to_vec(&RpcResponse {
        protocol: RPC_PROTOCOL,
        response,
    })?)
}

fn handle_rpc(
    paths: &Paths,
    config: &UserConfig,
    request: RpcOperation,
    allow_local_refresh: bool,
) -> Result<RpcPayload> {
    match request {
        RpcOperation::Projects { source, tags } => Ok(RpcPayload::Projects {
            projects: crate::cli::collect_projects(paths, source, tags)?,
        }),
        RpcOperation::Sessions {
            input: SessionsInput::Request { request },
        } => Ok(RpcPayload::Sessions {
            sessions: crate::cli::collect_sessions(
                request.session_id.as_slice(),
                request.source_path,
                request.cwd.map(std::path::PathBuf::from),
                request.project,
                request.tags,
                crate::cli::parse_source_filter(request.source)?,
                request.profile,
                request.since,
                request.limit,
                request.origin,
                Some(paths.root.clone()),
            )?,
            project_grouping: None,
        }),
        RpcOperation::SessionCount { request, query } => Ok(RpcPayload::SessionCount {
            count: crate::cli::collect_session_count(paths, request, query)?,
        }),
        RpcOperation::SessionAssignment { request } => Ok(RpcPayload::SessionAssignment {
            report: Box::new(crate::session_meta::apply_local(paths, &request)?),
        }),
        RpcOperation::Ping => Ok(RpcPayload::Pong {
            version: env!("CARGO_PKG_VERSION").to_string(),
        }),
        RpcOperation::MemorySearch { options } => {
            options.validate()?;
            if allow_local_refresh {
                ensure_local_index(paths, config)?;
            }
            Ok(RpcPayload::MemoryHits {
                hits: crate::memory_search::search_memory(paths, &options)?,
            })
        }
        RpcOperation::MemoryRead { request } => Ok(RpcPayload::MemoryDocument {
            document: Box::new(read_memory(paths, config, LOCAL_MACHINE_ID, &request)?),
        }),
        RpcOperation::Search { spec } => {
            let mut records = search_local(paths, config, &spec, allow_local_refresh)?;
            spec.abbreviate(&mut records);
            Ok(RpcPayload::Records { records })
        }
        RpcOperation::Recent {
            limit,
            project_grouping,
        } => Ok(RpcPayload::Records {
            records: recent_local(paths, config, limit, project_grouping, allow_local_refresh)?,
        }),
        RpcOperation::Session {
            session_id,
            source_path,
        } => {
            if allow_local_refresh {
                refresh_local_sessions(
                    paths,
                    config,
                    [(session_id.as_str(), source_path.as_str())],
                )?;
            }
            let index = SearchIndex::open_or_create(&paths.index)?;
            let records = records_for_session(&index, &session_id, &source_path)?;
            Ok(RpcPayload::Session {
                context: SessionContext::new(records, &source_path, &session_id, config),
            })
        }
        RpcOperation::Show { doc_id } => {
            let index = SearchIndex::open_or_create(&paths.index)?;
            let record = index
                .get_by_doc_id(doc_id)?
                .ok_or_else(|| anyhow!("doc_id not found"))?;
            Ok(RpcPayload::Record {
                record: Box::new(record),
            })
        }
        RpcOperation::ResolveRecord { selector } => {
            let index = SearchIndex::open_or_create(&paths.index)?;
            Ok(RpcPayload::Record {
                record: Box::new(resolve_record(&index, &selector)?),
            })
        }
        RpcOperation::Context { selector, options } => {
            let index = SearchIndex::open_or_create(&paths.index)?;
            Ok(RpcPayload::Context {
                context: context_records(&index, &selector, options)?,
            })
        }
        RpcOperation::ReadRecord {
            selector,
            field,
            offset_chars,
            max_chars,
        } => {
            validate_context_selector(&selector)?;
            if max_chars == 0 {
                bail!("max_chars must be greater than zero for a record read");
            }
            let index = SearchIndex::open_or_create(&paths.index)?;
            let record = resolve_record(&index, &selector)?;
            let mut budget = ReadBudget::from_remaining(Some(max_chars));
            Ok(RpcPayload::BoundedRecord {
                record: Box::new(apply_record_budget(
                    record,
                    &mut budget,
                    field,
                    offset_chars,
                )?),
            })
        }
        RpcOperation::ReadContext {
            selector,
            options,
            offset,
            max_chars,
        } => {
            validate_context_selector(&selector)?;
            let index = SearchIndex::open_or_create(&paths.index)?;
            let context = context_records(&index, &selector, options)?;
            Ok(RpcPayload::BoundedContext {
                context: apply_context_budget(context, offset, Some(max_chars))?,
            })
        }
        RpcOperation::ReadSessionPages {
            requests,
            max_chars,
        } => {
            validate_session_batch(&requests)?;
            if allow_local_refresh {
                refresh_local_sessions(paths, config, session_keys(&requests))?;
            }
            let contexts = session_pages_local(paths, &requests)?;
            Ok(RpcPayload::BoundedSessionPages {
                pages: apply_session_pages_budget(contexts, Some(max_chars))?,
            })
        }
        RpcOperation::SessionPage { request } => {
            validate_session_page_request(&request)?;
            if allow_local_refresh {
                refresh_local_sessions(
                    paths,
                    config,
                    session_keys(std::slice::from_ref(&request)),
                )?;
            }
            Ok(RpcPayload::SessionPage {
                context: session_pages_local(paths, std::slice::from_ref(&request))?.remove(0),
            })
        }
        RpcOperation::SessionBatch { requests } => {
            validate_session_batch(&requests)?;
            if allow_local_refresh {
                refresh_local_sessions(paths, config, session_keys(&requests))?;
            }
            let contexts = session_pages_local(paths, &requests)?;
            Ok(RpcPayload::SessionBatch { contexts })
        }
        RpcOperation::Index => {
            let report = index_local(paths, config, false, INGEST_LEASE_TIMEOUT)?;
            Ok(RpcPayload::Index {
                records_added: report.records_added,
                records_embedded: report.records_embedded,
                files_scanned: report.files_scanned,
                files_skipped: report.files_skipped,
            })
        }
        RpcOperation::Usage { spec } => Ok(RpcPayload::Usage {
            report: Box::new(usage_local(paths, config, &spec)?),
        }),
        RpcOperation::UsageActivity { spec } => {
            let (points, partial) = usage_activity_local(paths, config, &spec)?;
            Ok(RpcPayload::UsageActivity { points, partial })
        }
        RpcOperation::SessionActivity { spec } => Ok(RpcPayload::SessionActivity {
            points: session_activity_local(paths, &spec)?,
        }),
        RpcOperation::Sessions {
            input: SessionsInput::Spec { spec },
        } => Ok(RpcPayload::Sessions {
            sessions: sessions_local(paths, &spec)?
                .into_iter()
                .map(serde_json::to_value)
                .collect::<std::result::Result<_, _>>()?,
            project_grouping: spec.project_grouping,
        }),
        RpcOperation::HomeActivity { request, now } => Ok(RpcPayload::HomeActivity {
            activity: crate::web::raw_activity_payload(paths, &request, now)?,
        }),
    }
}

fn sessions_local(paths: &Paths, spec: &SessionListSpec) -> Result<Vec<SessionListing>> {
    let store = AnalyticsStore::open_read_only(analytics_path(&paths.state))?
        .with_tags(spec.tags.clone())
        .with_selection_grouping(spec.project_grouping.unwrap_or(ProjectGrouping::Repository));
    let config = UserConfig::load(paths)?;
    let roots = crate::resume::ResumeRoots::new(&config);
    let cwd = crate::cli::canonical_cwd_filter(spec.cwd.as_ref().map(std::path::PathBuf::from));
    let rows = store.query_sessions_detailed_selected(
        spec.source,
        spec.project.as_deref(),
        cwd.as_deref(),
        spec.since_ms,
        spec.origin,
        &spec
            .session_id
            .iter()
            .chain(&spec.session_ids)
            .map(String::as_str)
            .collect::<Vec<_>>(),
        spec.source_path.as_deref(),
        spec.profile.as_deref(),
        Some(spec.limit),
    )?;
    Ok(rows
        .into_iter()
        .map(|session| {
            let (resume_cmd, resume_cwd) =
                crate::cli::session_resume_command(&config, &session, &roots).unzip();
            SessionListing {
                session,
                resume_cmd,
                resume_cwd,
            }
        })
        .collect())
}

fn usage_local(paths: &Paths, config: &UserConfig, spec: &UsageSpec) -> Result<UsageReportWire> {
    if !config.token_usage_enabled() {
        bail!("token usage tracking is disabled on this machine");
    }
    let report = scan_usage(&usage_query(paths, spec)?)?;
    let details = report
        .details
        .iter()
        .map(serde_json::to_value)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(UsageReportWire {
        authority: report.authority.to_string(),
        events: report.events,
        total_tokens: report.total_tokens,
        credits: report.credits,
        unavailable_token_events: report.unavailable_token_events,
        unknown_model_events: report.unknown_model_events,
        conservative_events: report.conservative_events,
        cost_mode: report.cost_mode,
        price_catalog: report.price_catalog.to_string(),
        known_cost_usd: report.known_cost_usd,
        priced_events: report.priced_events,
        unpriced_events: report.unpriced_events,
        cache_waste: report.cache_waste.clone(),
        by_source: report.by_source.clone(),
        details,
        warnings: report.warnings.clone(),
        failures: Vec::new(),
    })
}

fn usage_activity_local(
    paths: &Paths,
    config: &UserConfig,
    spec: &UsageSpec,
) -> Result<(Vec<UsageActivityPointWire>, bool)> {
    if !config.token_usage_enabled() {
        bail!("token usage tracking is disabled on this machine");
    }
    let (points, partial) = scan_usage_activity(&usage_query(paths, spec)?)?;
    Ok((
        points
            .into_iter()
            .map(|point| UsageActivityPointWire {
                machine: LOCAL_MACHINE_ID.to_string(),
                source: point.source.to_string(),
                timestamp_ms: point.timestamp_ms,
                total_tokens: point.total_tokens,
            })
            .collect(),
        partial,
    ))
}

fn session_activity_local(
    paths: &Paths,
    spec: &SessionActivitySpec,
) -> Result<Vec<SessionActivityPointWire>> {
    let store = AnalyticsStore::open_read_only(analytics_path(&paths.state))?;
    let rows = store.query_source_timestamps_filtered(
        spec.source,
        spec.since_ms,
        spec.until_ms,
        spec.project.as_deref(),
        spec.project_grouping,
        Some(spec.kind.unwrap_or_default()),
    )?;
    Ok(rows
        .into_iter()
        .filter(|(_, timestamp_ms)| *timestamp_ms > 0)
        .map(|(source, timestamp_ms)| SessionActivityPointWire {
            machine: LOCAL_MACHINE_ID.to_string(),
            source: source.storage_label().to_string(),
            timestamp_ms,
        })
        .collect())
}

/// Session keys allowed by an origin filter, resolved against the local
/// analytics store. Keys collapse to usage-event coordinates
/// `(source label, session id)`; codex storage variants collapse via
/// `label()`, matching `scan_usage_activity`'s
/// `(event.source, session_id)` check. Returns an error when the analytics
/// store cannot be opened so callers surface it instead of silently
/// showing unfiltered totals.
pub(crate) fn usage_session_keys_for_kind(
    paths: &Paths,
    kind: SessionKindFilter,
) -> Result<HashSet<(String, String)>> {
    let store = AnalyticsStore::open_read_only(analytics_path(&paths.state))?.without_titles();
    let rows =
        store.query_sessions_filtered(None, None, None, ProjectGrouping::Flat, Some(kind), None)?;
    Ok(rows
        .into_iter()
        .map(|row| (row.source.label().to_string(), row.session_id))
        .collect())
}

/// Intersects an explicit session-key filter (e.g. from a text search) with
/// the origin filter. Either side being unrestricted leaves the other side.
fn apply_kind_to_session_keys(
    session_keys: Option<HashSet<(String, String)>>,
    kind: Option<SessionKindFilter>,
    allowed: Option<HashSet<(String, String)>>,
) -> Option<HashSet<(String, String)>> {
    let kind = kind.unwrap_or(SessionKindFilter::Regular);
    if matches!(kind, SessionKindFilter::All | SessionKindFilter::Regular) {
        return session_keys;
    }
    let allowed = allowed?;
    Some(match session_keys {
        Some(keys) => keys.intersection(&allowed).cloned().collect(),
        None => allowed,
    })
}

fn usage_query(paths: &Paths, spec: &UsageSpec) -> Result<UsageQuery> {
    let session_keys: Option<HashSet<(String, String)>> = spec
        .session_keys
        .as_ref()
        .map(|keys| keys.iter().cloned().collect());
    let allowed = match spec.kind.unwrap_or(SessionKindFilter::Regular) {
        SessionKindFilter::All | SessionKindFilter::Regular => None,
        kind => Some(usage_session_keys_for_kind(paths, kind)?),
    };
    let config = UserConfig::load(paths)?;
    Ok(UsageQuery {
        source: spec.source,
        project: spec.project.clone(),
        project_grouping: spec.project_grouping,
        session_keys: apply_kind_to_session_keys(session_keys, spec.kind, allowed),
        since_ms: spec.since_ms,
        until_ms: spec.until_ms,
        cost_mode: spec.cost_mode,
        include_events: spec.include_events,
        include_reviews: spec.kind == Some(SessionKindFilter::All),
        cache_path: Some(paths.state.join("usage-cache.sqlite3")),
        memo_ttl_ms: spec.memo_ttl_ms,
        claude_sources: Some(config.claude_sources()),
        extra_paths: config.extra_paths,
    })
}

fn merge_usage_reports(
    reports: Vec<(String, UsageReportWire)>,
    failures: Vec<(String, String)>,
    cost_mode: CostMode,
) -> UsageReportWire {
    let multi = reports.len() + failures.len() > 1;
    let mut merged = UsageReportWire {
        authority: "multi-machine reconstructed usage (not subscription quota)".to_string(),
        events: 0,
        total_tokens: 0,
        credits: None,
        unavailable_token_events: 0,
        unknown_model_events: 0,
        conservative_events: 0,
        cost_mode,
        price_catalog: reports
            .first()
            .map(|(_, report)| report.price_catalog.clone())
            .unwrap_or_default(),
        known_cost_usd: 0.0,
        priced_events: 0,
        unpriced_events: 0,
        cache_waste: CacheWaste::default(),
        by_source: Vec::new(),
        details: Vec::new(),
        warnings: Vec::new(),
        failures,
    };
    for (machine, mut report) in reports {
        merged.events = merged.events.saturating_add(report.events);
        merged.unavailable_token_events += report.unavailable_token_events;
        if let Some(credits) = report.credits {
            *merged.credits.get_or_insert(0.0) += credits;
        }
        merged.total_tokens = merged.total_tokens.saturating_add(report.total_tokens);
        merged.unknown_model_events = merged
            .unknown_model_events
            .saturating_add(report.unknown_model_events);
        merged.conservative_events = merged
            .conservative_events
            .saturating_add(report.conservative_events);
        merged.known_cost_usd += report.known_cost_usd;
        merged.priced_events = merged.priced_events.saturating_add(report.priced_events);
        merged.unpriced_events = merged
            .unpriced_events
            .saturating_add(report.unpriced_events);
        absorb_cache_waste(&mut merged.cache_waste, &report.cache_waste);
        for row in &mut report.by_source {
            if multi || machine != LOCAL_MACHINE_ID {
                row.source = format!("{machine}/{}", row.source);
            }
        }
        merged.by_source.extend(report.by_source);
        for mut detail in report.details {
            if let Some(object) = detail.as_object_mut() {
                object.insert(
                    "machine".to_string(),
                    serde_json::Value::String(machine.clone()),
                );
            }
            merged.details.push(detail);
        }
        merged.warnings.extend(
            report
                .warnings
                .into_iter()
                .map(|warning| format!("{machine}: {warning}")),
        );
    }
    for (machine, error) in &merged.failures {
        merged
            .warnings
            .push(format!("{machine}: usage unavailable: {error}"));
    }
    merged
}

fn absorb_cache_waste(total: &mut CacheWaste, row: &CacheWaste) {
    total.missed_tokens = total.missed_tokens.saturating_add(row.missed_tokens);
    total.missed_cost_usd += row.missed_cost_usd;
    total.miss_count = total.miss_count.saturating_add(row.miss_count);
    total.idle_misses = total.idle_misses.saturating_add(row.idle_misses);
    total.model_switch_misses = total
        .model_switch_misses
        .saturating_add(row.model_switch_misses);
}

pub(crate) fn resolve_vector_query_model(
    vector: &VectorIndex,
    configured_model: impl FnOnce() -> Result<ModelChoice>,
) -> Result<Option<ModelChoice>> {
    if vector.is_empty() {
        return Ok(None);
    }
    match vector.model() {
        Some(model) => Ok(Some(ModelChoice::parse(model)?)),
        None => Ok(Some(configured_model()?)),
    }
}

fn search_local(
    paths: &Paths,
    config: &UserConfig,
    spec: &SearchSpec,
    auto_index: bool,
) -> Result<Vec<(f32, Record)>> {
    crate::profiling::span!("search.local");
    if auto_index {
        ensure_local_index(paths, config)?;
    }
    let index = SearchIndex::open_or_create(&paths.index)?;
    let mut options = spec.query_options();
    let db = analytics_path(&paths.state);
    let store = if db.exists() {
        Some(AnalyticsStore::open_read_only(db)?.with_tags(spec.tags.clone()))
    } else {
        None
    };
    let grouping = spec.project_grouping.unwrap_or(ProjectGrouping::Flat);
    // Project filters resolve through the analytics catalog whenever user assignments
    // can move a session between projects; otherwise flat names filter the index.
    let catalog_project = spec.project.as_deref().filter(|_| {
        grouping == ProjectGrouping::Repository
            || store
                .as_ref()
                .is_some_and(|store| store.has_project_assignments().unwrap_or(false))
    });
    if catalog_project.is_some() || spec.cwd.is_some() || !spec.tags.is_empty() {
        if let Some(store) = &store {
            let mut scope =
                store.query_search_scopes(catalog_project, grouping, spec.cwd.as_deref())?;
            if let Some(existing) = &options.session_scope {
                scope.retain(|key| existing.contains(key));
            }
            options.session_scope = Some(scope);
            if catalog_project.is_some() {
                options.project = None;
            }
        } else if spec.cwd.is_some() || !spec.tags.is_empty() {
            options.session_scope = Some(Vec::new());
        }
    }
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let mut results = match spec.mode {
        SearchMode::Lexical => index.search_ranked(&options, spec.multi_query_origin)?,
        // A blank query has no meaning to embed.
        SearchMode::Semantic | SearchMode::Hybrid if spec.query.trim().is_empty() => {
            return lexical_results(&index, &options, spec, now_ms);
        }
        SearchMode::Semantic => {
            let vector = match VectorIndex::open(&paths.vectors) {
                Ok(vector) => vector,
                Err(err) if err.to_string() == "vector index not found" => {
                    return lexical_results(&index, &options, spec, now_ms);
                }
                Err(err) => return Err(err),
            };
            let Some(model) = resolve_vector_query_model(&vector, || config.resolve_model(None))?
            else {
                return lexical_results(&index, &options, spec, now_ms);
            };
            let runtime = config.resolve_embed_runtime()?;
            let mut embedder =
                EmbedderHandle::for_stored_vectors(&model, &runtime, vector.dimensions())?;
            let embedding = embedder
                .embed_texts(&[spec.query.as_str()])?
                .into_iter()
                .next()
                .ok_or_else(|| anyhow!("embedding missing"))?;
            search_filtered_records(&vector, &index, &embedding, spec.limit, &options)?
                .into_iter()
                .map(|(distance, record)| (1.0 / (1.0 + distance), record))
                .collect()
        }
        SearchMode::Hybrid => {
            let vector = match VectorIndex::open(&paths.vectors) {
                Ok(vector) => vector,
                Err(err) if err.to_string() == "vector index not found" => {
                    return lexical_results(&index, &options, spec, now_ms);
                }
                Err(err) => return Err(err),
            };
            let Some(model) = resolve_vector_query_model(&vector, || config.resolve_model(None))?
            else {
                return lexical_results(&index, &options, spec, now_ms);
            };
            let candidate_limit = (spec.limit * 5).clamp(50, 500);
            let lexical = index.search(&QueryOptions {
                limit: candidate_limit,
                ..options.clone()
            })?;
            let runtime = config.resolve_embed_runtime()?;
            let mut embedder =
                EmbedderHandle::for_stored_vectors(&model, &runtime, vector.dimensions())?;
            let embedding = embedder
                .embed_texts(&[spec.query.as_str()])?
                .into_iter()
                .next()
                .ok_or_else(|| anyhow!("embedding missing"))?;
            let semantic =
                search_filtered_records(&vector, &index, &embedding, candidate_limit, &options)?;
            let mut records = HashMap::new();
            let mut scores = HashMap::<u64, f32>::new();
            for (rank, (_, record)) in lexical.into_iter().enumerate() {
                if matches_filters(&record, &options) {
                    *scores.entry(record.doc_id).or_default() += 1.0 / (RRF_K + rank as f32 + 1.0);
                    records.insert(record.doc_id, record);
                }
            }
            for (rank, (_, record)) in semantic.into_iter().enumerate() {
                let doc_id = record.doc_id;
                *scores.entry(doc_id).or_default() += 1.0 / (RRF_K + rank as f32 + 1.0);
                records.entry(doc_id).or_insert(record);
            }
            scores
                .into_iter()
                .filter_map(|(doc_id, score)| records.remove(&doc_id).map(|record| (score, record)))
                .collect()
        }
    };
    for (score, record) in &mut results {
        *score = apply_recency(
            *score,
            record.ts,
            now_ms,
            spec.recency_weight,
            spec.recency_half_life_days,
        );
    }
    results.retain(|(_, record)| matches_filters(record, &options));
    if let Some(min_score) = spec.min_score {
        results.retain(|(score, _)| *score >= min_score);
    }
    results.sort_by(|left, right| {
        right
            .0
            .partial_cmp(&left.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| right.1.ts.cmp(&left.1.ts))
    });
    results.truncate(spec.limit);
    apply_project_grouping(paths, &mut results, spec.project_grouping);
    Ok(results)
}

fn lexical_results(
    index: &SearchIndex,
    options: &QueryOptions,
    spec: &SearchSpec,
    now_ms: u64,
) -> Result<Vec<(f32, Record)>> {
    let mut results = index.search(options)?;
    for (score, record) in &mut results {
        *score = apply_recency(
            *score,
            record.ts,
            now_ms,
            spec.recency_weight,
            spec.recency_half_life_days,
        );
    }
    results.retain(|(_, record)| matches_filters(record, options));
    if let Some(min_score) = spec.min_score {
        results.retain(|(score, _)| *score >= min_score);
    }
    Ok(results)
}

fn recent_local(
    paths: &Paths,
    config: &UserConfig,
    limit: usize,
    project_grouping: Option<ProjectGrouping>,
    auto_index: bool,
) -> Result<Vec<(f32, Record)>> {
    if auto_index {
        ensure_local_index(paths, config)?;
    }
    let index = SearchIndex::open_or_create(&paths.index)?;
    let mut records: Vec<_> = index
        .recent_records(limit)?
        .into_iter()
        .map(|record| (0.0, record))
        .collect();
    apply_project_grouping(paths, &mut records, project_grouping);
    Ok(records)
}

fn apply_project_grouping(
    paths: &Paths,
    records: &mut [(f32, Record)],
    grouping: Option<ProjectGrouping>,
) {
    let Some(grouping) = grouping else {
        return;
    };
    let Ok(store) = AnalyticsStore::open_read_only(analytics_path(&paths.state)) else {
        return;
    };
    // Flat names come from the index unless a user assignment moves the session.
    if grouping == ProjectGrouping::Flat && !store.has_project_assignments().unwrap_or(false) {
        return;
    }
    let keys: Vec<_> = records
        .iter()
        .map(|(_, record)| {
            (
                record.source,
                record.session_id.clone(),
                record.source_path.clone(),
            )
        })
        .collect();
    let Ok(projects) = store.query_session_projects(&keys, grouping) else {
        return;
    };
    for (_, record) in records {
        let key = (
            record.source,
            record.session_id.clone(),
            record.source_path.clone(),
        );
        if let Some(project) = projects.get(&key) {
            record.project.clone_from(project);
        }
    }
}

/// Keep `limit` characters of `field`: from the start, or from a quarter of `limit` before
/// the window whose query hits are more specific than those of the start, such as an
/// identifier far past an early common word.
fn abbreviate_field(field: &mut String, limit: usize, matchers: &[regex::Regex]) {
    if field.chars().count() <= limit {
        return;
    }
    let lead = limit / 4;
    let start_byte = match crate::text_window::best_anchor(field, matchers, limit, lead) {
        Some(anchor) if !anchor.head_suffices => {
            let skip = anchor.chars.saturating_sub(lead);
            field.char_indices().nth(skip).map_or(0, |(index, _)| index)
        }
        _ => 0,
    };
    let kept = field[start_byte..]
        .char_indices()
        .nth(limit)
        .map_or(field.len(), |(index, _)| start_byte + index);
    let mut abbreviated = String::with_capacity(kept - start_byte + 2);
    if start_byte > 0 {
        abbreviated.push('…');
    }
    abbreviated.push_str(&field[start_byte..kept]);
    if kept < field.len() {
        abbreviated.push('…');
    }
    *field = abbreviated;
}

/// Refresh the index before a search. Under `strict` freshness the search waits up to
/// [`INGEST_LEASE_TIMEOUT`] for the lease and fails if the refresh does. Under `bounded` it
/// waits [`SESSION_READ_LEASE_WAIT`], and a refresh that fails or finds the lease held
/// leaves the search on the index as it stands with a warning, as session reads do.
fn ensure_local_index(paths: &Paths, config: &UserConfig) -> Result<()> {
    match config.index_freshness()? {
        Freshness::None => Ok(()),
        Freshness::Strict => ensure_local_index_within(paths, config, INGEST_LEASE_TIMEOUT),
        Freshness::Bounded { .. } => {
            if let Err(error) = ensure_local_index_within(paths, config, SESSION_READ_LEASE_WAIT) {
                eprintln!(
                    "warning: searching the index as it stands; refreshing it first failed: {error:#}"
                );
            }
            Ok(())
        }
    }
}

fn ensure_local_index_within(
    paths: &Paths,
    config: &UserConfig,
    lease_timeout: Duration,
) -> Result<()> {
    if config.index_freshness()? != Freshness::None {
        index_local(paths, config, true, lease_timeout)?;
    }
    Ok(())
}

/// Record work before starting a detached child so even a crash is retried.
/// Schedulers treat a present marker like fragmentation so the work is retried
/// even when later refreshes add no records.
fn compaction_pending_path(paths: &Paths) -> std::path::PathBuf {
    paths.state.join("compaction.pending")
}

pub(crate) fn compaction_pending(paths: &Paths) -> bool {
    compaction_pending_path(paths).exists()
}

pub(crate) fn note_compaction_pending(paths: &Paths) -> Result<()> {
    let path = compaction_pending_path(paths);
    if !path.try_exists()? {
        crate::state::atomic_write(&path, b"").context("record pending index compaction")?;
    }
    Ok(())
}

pub(crate) fn clear_compaction_pending(paths: &Paths) -> Result<()> {
    match std::fs::remove_file(compaction_pending_path(paths)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).context("clear pending index compaction"),
    }
}

/// Bring the index up to date for reads of local sessions, given as `(session_id,
/// source_path)` pairs, so a live session reads back its newest messages. Each entry point
/// calls this once per operation before reading. The sources a read names, or the ones the
/// index holds for a session named without one, are stat'ed against their checkpoints and the
/// ones that moved are ingested whatever the journal or the scan cache say. A read that cannot
/// be narrowed to its sources refreshes as searches do. Under `bounded` freshness a refresh
/// that fails, for instance because an ingest holds the lease past [`SESSION_READ_LEASE_WAIT`],
/// leaves the read on the index as it stands; under `strict` it fails the read.
pub fn refresh_local_sessions<'a>(
    paths: &Paths,
    config: &UserConfig,
    sessions: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<()> {
    let freshness = config.index_freshness()?;
    let sessions: Vec<_> = sessions.into_iter().collect();
    if freshness == Freshness::None || sessions.is_empty() {
        return Ok(());
    }
    match refresh_sessions(paths, config, freshness, &sessions) {
        Ok(()) => Ok(()),
        Err(error) if freshness != Freshness::Strict => {
            eprintln!(
                "warning: reading the index as it stands; refreshing it for a session read failed: {error:#}"
            );
            Ok(())
        }
        Err(error) => Err(error.context("refresh the index before a session read")),
    }
}

/// The `(session_id, source_path)` pairs of session page requests.
pub fn session_keys(requests: &[SessionPageRequest]) -> impl Iterator<Item = (&str, &str)> {
    requests
        .iter()
        .map(|request| (request.session_id.as_str(), request.source_path.as_str()))
}

/// How long a `bounded` session read waits for an ingest that holds the lease before it reads
/// the index as it stands.
const SESSION_READ_LEASE_WAIT: Duration = Duration::from_secs(1);

fn refresh_sessions(
    paths: &Paths,
    config: &UserConfig,
    freshness: Freshness,
    sessions: &[(&str, &str)],
) -> Result<()> {
    let lease_timeout = if freshness == Freshness::Strict {
        INGEST_LEASE_TIMEOUT
    } else {
        SESSION_READ_LEASE_WAIT
    };
    let mut sources = HashSet::new();
    let mut index = None;
    for &(session_id, source_path) in sessions {
        if !source_path.is_empty() {
            sources.insert(source_path.to_owned());
            continue;
        }
        let index = match &mut index {
            Some(index) => index,
            None => index.insert(SearchIndex::open_or_create(&paths.index)?),
        };
        let indexed = index.session_source_paths(session_id)?;
        if indexed.is_empty() {
            return ensure_local_index_within(paths, config, lease_timeout);
        }
        sources.extend(indexed);
    }
    drop(index);
    let Some(targets) = session_refresh_targets(paths, sources.iter().map(String::as_str))? else {
        return ensure_local_index_within(paths, config, lease_timeout);
    };
    if targets.is_empty() {
        schedule_after_refresh(paths, false);
        return Ok(());
    }
    let mut options = local_ingest_options(config)?;
    options.embedding_budget = Some(crate::ingest::READ_REFRESH_EMBEDDING_BUDGET);
    paths.ensure_dirs()?;
    let lease = IngestLease::acquire(paths, "session read", lease_timeout)?;
    let report = ingest_session_sources(
        paths,
        &refresh_index(paths)?,
        &options,
        freshness,
        &lease,
        &targets,
    );
    drop(lease);
    schedule_after_refresh(paths, report.is_err());
    report?;
    Ok(())
}

fn refresh_index(paths: &Paths) -> Result<SearchIndex> {
    match SearchIndex::open_or_create(&paths.index) {
        Ok(index) if !index.is_writable() => Ok(index),
        _ => SearchIndex::open_or_create_for_continuous_ingest(&paths.index),
    }
}

/// Publication already marked eligible tiers. Also probe after failures,
/// including appends refused at the segment ceiling.
pub(crate) fn schedule_after_refresh(paths: &Paths, failed: bool) {
    if (failed || compaction_pending(paths))
        && let Err(error) = schedule_compaction_if_fragmented(paths)
    {
        eprintln!("warning: failed to schedule background index compaction: {error:#}");
    }
}

fn schedule_compaction_if_fragmented(paths: &Paths) -> Result<()> {
    if !SearchIndex::exists(&paths.index) {
        return Ok(());
    }
    if !compaction_pending(paths)
        && !SearchIndex::open_existing(&paths.index)?.needs_compaction()?
    {
        return Ok(());
    }
    note_compaction_pending(paths)?;
    if !matches!(
        IngestLease::try_acquire(paths, "compaction-check")?,
        crate::lease::LeaseAttempt::Acquired(_)
    ) || crate::lease::CompactionLock::try_acquire(paths)?.is_none()
    {
        return Ok(());
    }
    let mut command = std::process::Command::new(std::env::current_exe()?);
    command
        .args([
            "--no-update-check",
            "--non-interactive",
            "index",
            "compact",
            "--root",
        ])
        .arg(&paths.root)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    match command.spawn() {
        Ok(mut child) => {
            // The child is fully detached; reap it on exit so long-lived
            // hosts do not accumulate zombies.
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        }
        Err(error) => {
            eprintln!("warning: failed to spawn background index compaction: {error:#}");
        }
    }
    Ok(())
}

fn index_local(
    paths: &Paths,
    config: &UserConfig,
    stale_only: bool,
    lease_timeout: Duration,
) -> Result<IngestReport> {
    crate::profiling::span!("index.local");
    let mut options = local_ingest_options(config)?;
    if stale_only {
        options.embedding_budget = Some(crate::ingest::READ_REFRESH_EMBEDDING_BUDGET);
    }
    // The journal stream must be registered before this process writes anything: a write in
    // the milliseconds before registration makes fseventsd hold the replay for ~160 ms.
    let journal = stale_only.then(|| {
        let journal = crate::ingest::discovery::start_journal_replay(paths, &options);
        journal.wait_until_streaming(crate::ingest::journal::REPLAY_BUDGET);
        journal
    });
    paths.ensure_dirs()?;
    let lease = IngestLease::acquire(paths, "RPC index", lease_timeout)?;
    let index = refresh_index(paths)?;
    let result = if stale_only {
        ingest_if_stale(
            paths,
            &index,
            &options,
            config.index_freshness()?,
            &lease,
            journal,
        )
        .map(Option::unwrap_or_default)
    } else {
        ingest_all(paths, &index, &options, &lease)
    };
    drop(lease);
    schedule_after_refresh(paths, result.is_err());
    result
}

fn local_ingest_options(config: &UserConfig) -> Result<IngestOptions> {
    Ok(IngestOptions {
        claude_sources: config.claude_sources(),
        include_agents: false,
        include_reasoning: config.include_reasoning_default(),
        include_codex: true,
        include_opencode: true,
        include_cursor: true,
        include_pi: true,
        include_omp: true,
        include_openclaw: true,
        include_copilot: true,
        include_grok: true,
        include_hermes: true,
        include_jcode: true,
        include_muse: true,
        include_antigravity: true,
        antigravity_paths: config.antigravity_paths.clone(),
        extra_paths: config.extra_paths.clone(),
        include_bob: true,
        include_zcode: true,
        include_kilocode: true,
        include_kimi: true,
        include_goose: true,
        include_chatgpt: true,
        include_claude_ai: true,
        include_kiro: true,
        exclude_patterns: config.exclude_path_patterns(),
        embeddings: config.embeddings_default(),
        backfill_embeddings: false,
        model: config.resolve_model(None)?,
        embed_runtime: config.resolve_embed_runtime()?,
        tool_content_limits: config.indexed_tool_content_limits()?,
        embedding_budget: None,
        redaction: config.redactor()?,
    })
}

fn records_for_session(
    index: &SearchIndex,
    session_id: &str,
    source_path: &str,
) -> Result<Vec<Record>> {
    let mut records = index.records_by_session_id(session_id)?;
    if !source_path.is_empty() {
        records.retain(|record| record.source_path == source_path);
    }
    records.sort_by(|left, right| {
        left.turn_id
            .cmp(&right.turn_id)
            .then_with(|| left.ts.cmp(&right.ts))
            .then_with(|| left.doc_id.cmp(&right.doc_id))
    });
    Ok(records)
}

fn records_for_session_page(
    index: &SearchIndex,
    request: &SessionPageRequest,
) -> Result<(Vec<Record>, usize)> {
    index.records_by_session_path_page(
        &request.session_id,
        (!request.source_path.is_empty()).then_some(request.source_path.as_str()),
        request.offset,
        request.limit,
    )
}

fn rpc_records(
    paths: &Paths,
    machine: &MachineConfig,
    operation: RpcOperation,
    timeout: Duration,
    context: &str,
) -> Result<Vec<(f32, Record)>> {
    match rpc(paths, machine, operation, timeout)? {
        RpcPayload::Records { records } => Ok(records),
        RpcPayload::Error { message } => Err(anyhow!("{context} failed: {message}")),
        other => Err(anyhow!("{context} returned unexpected response: {other:?}")),
    }
}

fn rpc_sessions(
    paths: &Paths,
    config: &UserConfig,
    machine: &MachineConfig,
    spec: SessionListSpec,
) -> Result<Vec<SessionListing>> {
    let flat_project = spec
        .project
        .clone()
        .filter(|_| spec.project_grouping == Some(ProjectGrouping::Flat));
    let (listings, applied_grouping) = rpc_sessions_once(paths, config, machine, spec.clone())?;
    let Some(project) = flat_project.filter(|_| applied_grouping != Some(ProjectGrouping::Flat))
    else {
        return Ok(listings);
    };
    // A peer older than grouped project filters compared the flat name against repository
    // projects, so its answer can miss sessions. Ask it for its unfiltered list and match
    // the flat project here.
    let unfiltered = SessionListSpec {
        project: None,
        ..spec
    };
    let (mut listings, _) = rpc_sessions_once(paths, config, machine, unfiltered)?;
    listings.retain(|listing| listing.session.grouped_project(ProjectGrouping::Flat) == project);
    Ok(listings)
}

/// One sessions request: the peer's rows and the grouping it reports having applied.
fn rpc_sessions_once(
    paths: &Paths,
    config: &UserConfig,
    machine: &MachineConfig,
    spec: SessionListSpec,
) -> Result<(Vec<SessionListing>, Option<ProjectGrouping>)> {
    let tags = spec.tags.clone();
    match metadata_rpc(
        paths,
        config,
        &machine.id,
        RpcOperation::Sessions {
            input: SessionsInput::Spec { spec },
        },
        "sessions",
    )? {
        RpcPayload::Sessions {
            sessions,
            project_grouping,
        } => {
            let mut listings = sessions
                .into_iter()
                .map(serde_json::from_value)
                .collect::<std::result::Result<Vec<SessionListing>, _>>()?;
            // A peer too old to filter by tag reports none; never show its unfiltered rows.
            listings.retain(|listing| tags.iter().all(|tag| listing.session.tags.contains(tag)));
            Ok((listings, project_grouping))
        }
        RpcPayload::Error { message } => Err(anyhow!("sessions failed: {message}")),
        other => Err(anyhow!("sessions returned unexpected response: {other:?}")),
    }
}

/// Upper bound for SSH's TCP connect and handshake phase, independent of the request timeout.
const SSH_MAX_CONNECT_TIMEOUT_SECONDS: u64 = 5;
/// Seconds an idle shared SSH connection stays open for later peer requests.
#[cfg(unix)]
const SSH_CONTROL_PERSIST_SECONDS: u64 = 300;
/// A shared connection probes a silent peer this often and closes after this many unanswered
/// probes, so requests stop queueing on a connection to a peer that went to sleep.
#[cfg(unix)]
const SSH_SERVER_ALIVE_INTERVAL_SECONDS: u64 = 5;
#[cfg(unix)]
const SSH_SERVER_ALIVE_COUNT_MAX: u64 = 2;
/// Capacity of `sockaddr_un.sun_path`, including its terminating NUL.
#[cfg(target_os = "linux")]
const UNIX_SOCKET_PATH_CAPACITY: usize = 108;
#[cfg(all(unix, not(target_os = "linux")))]
const UNIX_SOCKET_PATH_CAPACITY: usize = 104;
/// What ssh appends to the control directory when it binds a master socket: `/`, the
/// 40-hex-digit `%C` connection hash, then `.` and 16 random characters of the temporary
/// name it binds before linking the socket into place.
#[cfg(unix)]
const SSH_CONTROL_SOCKET_SUFFIX_BYTES: usize = 1 + 40 + 1 + 16;

/// SSH options for every connection memex opens to a peer: one authenticated connection per
/// host is shared through a private control socket under `state/ssh`, and the connect phase
/// is bounded. Sharing is best effort; when the socket directory cannot be used, only the
/// connect timeout applies.
pub(crate) fn ssh_connection_options(state: &std::path::Path, timeout: Duration) -> Vec<String> {
    let mut options = ssh_shared_connection_options(state);
    let connect_timeout = timeout.as_secs().clamp(1, SSH_MAX_CONNECT_TIMEOUT_SECONDS);
    options.extend([
        "-o".to_string(),
        format!("ConnectTimeout={connect_timeout}"),
    ]);
    options
}

/// Connection-sharing options, or none when the private control directory is unusable.
/// A shared connection only hits `ConnectTimeout` when it is first opened, so it carries its
/// own liveness probe; once it closes, the next request reconnects under the connect timeout.
#[cfg(unix)]
fn ssh_shared_connection_options(state: &std::path::Path) -> Vec<String> {
    let control_dir = state.join("ssh");
    let Some(control_path) = ssh_control_path(&control_dir) else {
        return Vec::new();
    };
    if !ensure_private_dir(&control_dir) {
        return Vec::new();
    }
    [
        "ControlMaster=auto".to_string(),
        format!("ControlPath={control_path}"),
        format!("ControlPersist={SSH_CONTROL_PERSIST_SECONDS}"),
        format!("ServerAliveInterval={SSH_SERVER_ALIVE_INTERVAL_SECONDS}"),
        format!("ServerAliveCountMax={SSH_SERVER_ALIVE_COUNT_MAX}"),
    ]
    .into_iter()
    .flat_map(|option| ["-o".to_string(), option])
    .collect()
}

/// SSH connection sharing needs Unix-domain control sockets.
#[cfg(not(unix))]
fn ssh_shared_connection_options(_state: &std::path::Path) -> Vec<String> {
    Vec::new()
}

/// The `ControlPath` for sockets in `dir`, or `None` when ssh could not use it: the bound
/// socket name must fit `sun_path`, and the value must pass through ssh's option tokenizing
/// and `%`/`${}` expansion unchanged.
#[cfg(unix)]
fn ssh_control_path(dir: &std::path::Path) -> Option<String> {
    let dir = dir.to_str()?;
    let plain = dir.starts_with('/')
        && dir
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'_' | b'-'));
    (plain && dir.len() + SSH_CONTROL_SOCKET_SUFFIX_BYTES < UNIX_SOCKET_PATH_CAPACITY)
        .then(|| format!("{dir}/%C"))
}

/// Create `dir` with mode 0700 if needed; true only for a real directory that this user owns
/// and nobody else can access.
#[cfg(unix)]
fn ensure_private_dir(dir: &std::path::Path) -> bool {
    use std::os::unix::fs::DirBuilderExt;
    if let Some(parent) = dir.parent()
        && std::fs::create_dir_all(parent).is_err()
    {
        return false;
    }
    match std::fs::DirBuilder::new().mode(0o700).create(dir) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(_) => return false,
    }
    std::fs::symlink_metadata(dir)
        .is_ok_and(|metadata| metadata.is_dir() && crate::native::owned_private(&metadata))
}

pub(crate) fn spawn_rpc(
    paths: &Paths,
    machine: &MachineConfig,
    timeout: Duration,
    sql_stream: bool,
) -> Result<std::process::Child> {
    validate_machine(machine)?;
    if !machine.uses_remote_index() {
        bail!(
            "machine '{}' uses unsupported index backend '{}'",
            machine.id,
            machine
                .index
                .as_ref()
                .map(|index| index.kind.as_str())
                .unwrap_or("unknown")
        );
    }
    let target = machine
        .ssh_target()
        .ok_or_else(|| anyhow!("machine '{}' has no SSH control transport", machine.id))?;
    let suffix = if sql_stream { " --sql-stream" } else { "" };
    let command = format!("{} rpc{suffix}", machine.command());
    Command::new("ssh")
        .args(["-T", "-o", "BatchMode=yes"])
        .args(ssh_connection_options(&paths.state, timeout))
        .args(["--", target, &command])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(if sql_stream {
            Stdio::inherit()
        } else {
            Stdio::piped()
        })
        .spawn()
        .with_context(|| format!("failed to start SSH for '{}'", machine.id))
}

fn parse_cloud_source_kind(label: &str) -> crate::types::SourceKind {
    crate::types::SourceKind::ALL
        .iter()
        .copied()
        .find(|s| s.storage_label() == label || s.label() == label)
        .unwrap_or(crate::types::SourceKind::Claude)
}

fn cloud_session_listing(entry: crate::sync::hub::RemoteSessionEntry) -> SessionListing {
    let source = parse_cloud_source_kind(&entry.source);
    let project = entry
        .project
        .clone()
        .unwrap_or_else(|| crate::analytics::UNFILED_PROJECT.to_string());
    let source_path = crate::sync::hub::encode_hub_path(
        &entry.machine_id,
        entry.cwd.as_deref().unwrap_or(&entry.session_id),
    );
    SessionListing {
        session: SessionDetailRow {
            source,
            session_id: entry.session_id,
            source_path,
            project,
            repo_project: entry.project,
            cwd: entry.cwd,
            git_root: None,
            started_at: entry.started_at,
            last_at: entry.last_at,
            message_count: entry.message_count,
            label: entry.title,
            conversation_kind: None,
            profile: None,
            parent_session_id: None,
            assigned_project: None,
            tags: Vec::new(),
        },
        resume_cmd: None,
        resume_cwd: None,
    }
}

fn cloud_record_is_live(
    manifest: &crate::sync::cas::CasIndexManifest,
    seg_gen_map: &HashMap<String, u64>,
    record: &Record,
    seg_id: Option<&str>,
) -> bool {
    let (machine_id, _) = crate::sync::hub::decode_hub_path(&record.source_path);
    let seg_gen = seg_id
        .and_then(|id| seg_gen_map.get(id).copied())
        .unwrap_or(0);
    !manifest.is_tombstoned(
        &machine_id,
        record.source.storage_label(),
        &record.session_id,
        seg_gen,
    )
}

fn cloud_seg_gen_map(manifest: &crate::sync::cas::CasIndexManifest) -> HashMap<String, u64> {
    manifest
        .segments
        .iter()
        .map(|s| (s.segment_id.clone(), s.added_gen))
        .collect()
}

fn cloud_live_session_records(
    index: &SearchIndex,
    manifest: &crate::sync::cas::CasIndexManifest,
    seg_gen_map: &HashMap<String, u64>,
    session_id: &str,
    source_path: &str,
) -> Result<Vec<Record>> {
    let mut records: Vec<Record> = index
        .records_by_session_id_with_segments(session_id)?
        .into_iter()
        .filter(|(seg_id, rec)| {
            (source_path.is_empty() || rec.source_path == source_path)
                && cloud_record_is_live(manifest, seg_gen_map, rec, Some(seg_id))
        })
        .map(|(_, rec)| rec)
        .collect();
    records.sort_by(|left, right| {
        left.turn_id
            .cmp(&right.turn_id)
            .then_with(|| left.ts.cmp(&right.ts))
            .then_with(|| left.doc_id.cmp(&right.doc_id))
    });
    Ok(records)
}

fn cloud_live_session_page(
    index: &SearchIndex,
    manifest: &crate::sync::cas::CasIndexManifest,
    seg_gen_map: &HashMap<String, u64>,
    request: &SessionPageRequest,
) -> Result<(Vec<Record>, usize, Option<usize>)> {
    let all = cloud_live_session_records(
        index,
        manifest,
        seg_gen_map,
        &request.session_id,
        &request.source_path,
    )?;
    let total = all.len();
    let page: Vec<Record> = all
        .into_iter()
        .skip(request.offset)
        .take(request.limit)
        .collect();
    let next_offset = (request.offset + page.len() < total).then_some(request.offset + page.len());
    Ok((page, total, next_offset))
}

fn cloud_selector_matches(record: &Record, selector: &ContextSelector) -> bool {
    let (session_id, source, matched) = match selector {
        ContextSelector::RecordId {
            id,
            session_id,
            source,
        } => (
            session_id,
            source,
            crate::retrieval::canonical_record_id(record) == *id,
        ),
        ContextSelector::DocId {
            id,
            session_id,
            source,
        } => (session_id, source, record.doc_id == *id),
        ContextSelector::EventId {
            id,
            session_id,
            source,
        } => (
            session_id,
            source,
            record.links.event_id.as_deref() == Some(id.as_str()),
        ),
    };
    matched
        && session_id
            .as_deref()
            .is_none_or(|sid| record.session_id == sid)
        && source.is_none_or(|src| record.source == src)
}

fn cloud_dedup_records(records: Vec<Record>) -> Vec<Record> {
    let mut unique: HashMap<String, Record> = HashMap::new();
    for rec in records {
        let key = crate::retrieval::canonical_record_id(&rec);
        match unique.get(&key) {
            Some(prev)
                if (prev.ts, prev.turn_id, prev.doc_id) >= (rec.ts, rec.turn_id, rec.doc_id) => {}
            _ => {
                unique.insert(key, rec);
            }
        }
    }
    let mut out: Vec<Record> = unique.into_values().collect();
    out.sort_by(|left, right| {
        left.turn_id
            .cmp(&right.turn_id)
            .then_with(|| left.ts.cmp(&right.ts))
            .then_with(|| left.doc_id.cmp(&right.doc_id))
            .then_with(|| {
                crate::retrieval::canonical_record_id(left)
                    .cmp(&crate::retrieval::canonical_record_id(right))
            })
    });
    out
}

fn cloud_resolve_record(
    index: &SearchIndex,
    manifest: &crate::sync::cas::CasIndexManifest,
    seg_gen_map: &HashMap<String, u64>,
    selector: &ContextSelector,
) -> Result<Record> {
    let raw = match selector {
        ContextSelector::RecordId {
            id,
            session_id,
            source,
        } => match index.records_by_canonical_id_with_segments(id)? {
            Some(records) => records,
            None => index.records_by_context_scope_with_segments(session_id.as_deref(), *source)?,
        },
        ContextSelector::DocId { id, .. } => index.records_by_doc_id_with_segments(*id)?,
        ContextSelector::EventId { id, .. } => index.records_by_event_id_with_segments(id)?,
    };
    let live: Vec<Record> = raw
        .into_iter()
        .filter(|(seg_id, rec)| {
            cloud_record_is_live(manifest, seg_gen_map, rec, Some(seg_id))
                && cloud_selector_matches(rec, selector)
        })
        .map(|(_, rec)| rec)
        .collect();
    let candidates = cloud_dedup_records(live);
    match candidates.as_slice() {
        [] => bail!("context anchor not found"),
        [anchor] => Ok(anchor.clone()),
        _ => Err(anyhow!(
            "context selector is ambiguous; matching record IDs: {}",
            candidates
                .iter()
                .map(crate::retrieval::canonical_record_id)
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

fn cloud_context_records(
    index: &SearchIndex,
    manifest: &crate::sync::cas::CasIndexManifest,
    seg_gen_map: &HashMap<String, u64>,
    selector: &ContextSelector,
    options: ContextOptions,
) -> Result<ContextResult> {
    options.validate()?;
    let anchor = cloud_resolve_record(index, manifest, seg_gen_map, selector)?;
    let anchor_id = crate::retrieval::canonical_record_id(&anchor);
    let session_live: Vec<Record> = cloud_live_session_records(
        index,
        manifest,
        seg_gen_map,
        &anchor.session_id,
        &anchor.source_path,
    )?
    .into_iter()
    .filter(|r| r.source == anchor.source)
    .collect();
    let session_records = cloud_dedup_records(session_live);
    let anchor_pos = session_records
        .iter()
        .position(|r| crate::retrieval::canonical_record_id(r) == anchor_id)
        .ok_or_else(|| anyhow!("resolved context anchor is not in its session"))?;

    let first = anchor_pos.saturating_sub(options.before);
    let last = (anchor_pos + options.after + 1).min(session_records.len());
    fn interaction_id_of(rec: &Record) -> Option<&str> {
        match rec.role.as_str() {
            "tool_use" => rec.links.event_id.as_deref(),
            "tool_result" | "tool" => rec.links.parent_tool_use_id.as_deref(),
            _ => None,
        }
    }
    let interaction_ids: std::collections::HashSet<String> = if options.expand_interactions {
        session_records[first..last]
            .iter()
            .filter_map(|r| interaction_id_of(r).map(str::to_owned))
            .collect()
    } else {
        std::collections::HashSet::new()
    };

    let mut records = Vec::with_capacity(last - first);
    for (pos, rec) in session_records.into_iter().enumerate() {
        let (relation, distance) = if (first..last).contains(&pos) {
            let dist = pos as i64 - anchor_pos as i64;
            let rel = match dist.cmp(&0) {
                std::cmp::Ordering::Less => crate::retrieval::ContextRelation::Before,
                std::cmp::Ordering::Equal => crate::retrieval::ContextRelation::Anchor,
                std::cmp::Ordering::Greater => crate::retrieval::ContextRelation::After,
            };
            (rel, dist)
        } else if interaction_id_of(&rec).is_some_and(|id| interaction_ids.contains(id)) {
            (crate::retrieval::ContextRelation::Interaction, 0)
        } else {
            continue;
        };
        records.push(crate::retrieval::ContextRecord {
            record_id: crate::retrieval::canonical_record_id(&rec),
            relation,
            distance,
            record: rec,
        });
    }
    Ok(ContextResult {
        anchor_record_id: anchor_id,
        records,
    })
}

/// Serve native federation (`memex search`, `sessions`, `session`, `show`, `context`, etc.)
/// directly against a Cloudflare DO + R2 control plane by Range-reading the unified Tantivy
/// index via `/v1/cloud/index` + `/v1/r2/*` (no `POST /v1/rpc` needed on the Worker!).
/// Every operation filters tombstoned docs by their exact Tantivy segment ID (`added_gen`).
fn handle_cloud_rpc(
    paths: &Paths,
    client: &crate::sync::client::HubClient,
    operation: RpcOperation,
) -> Result<RpcPayload> {
    let default_cfg = UserConfig::default();
    match operation {
        RpcOperation::Ping => {
            let _ = client.health()?;
            Ok(RpcPayload::Pong {
                version: env!("CARGO_PKG_VERSION").to_string(),
            })
        }
        RpcOperation::Search { spec } => {
            let Some((index, manifest)) = crate::sync::cas::open_cloud_index(paths, client)? else {
                return Ok(RpcPayload::Records {
                    records: Vec::new(),
                });
            };
            let seg_gen_map = cloud_seg_gen_map(&manifest);
            let want = spec.limit.max(1);
            let mut fetch_limit = if manifest.tombstones.is_empty() {
                want
            } else {
                want.saturating_mul(4).max(40)
            };
            let max_fetch = want.saturating_mul(16).max(200);
            let mut records: Vec<(f32, Record)> = Vec::new();
            loop {
                let mut opts = spec.query_options();
                opts.limit = fetch_limit;
                let raw = index.search_with_segment_ids(&opts)?;
                let raw_len = raw.len();
                records.clear();
                for (score, seg_id, record) in raw {
                    if !cloud_record_is_live(&manifest, &seg_gen_map, &record, Some(&seg_id)) {
                        continue;
                    }
                    records.push((score, record));
                    if records.len() >= want {
                        break;
                    }
                }
                if records.len() >= want || raw_len < fetch_limit || fetch_limit >= max_fetch {
                    break;
                }
                fetch_limit = fetch_limit.saturating_mul(2).min(max_fetch);
            }
            spec.abbreviate(&mut records);
            Ok(RpcPayload::Records { records })
        }
        RpcOperation::Recent { limit, .. } => {
            let Some((index, manifest)) = crate::sync::cas::open_cloud_index(paths, client)? else {
                return Ok(RpcPayload::Records {
                    records: Vec::new(),
                });
            };
            let seg_gen_map = cloud_seg_gen_map(&manifest);
            let want = limit.max(1);
            let mut fetch = if manifest.tombstones.is_empty() {
                want
            } else {
                want.saturating_mul(4).max(40)
            };
            let max_fetch = want.saturating_mul(16).max(200);
            let mut records = Vec::new();
            loop {
                let raw = index.recent_records_with_segments(fetch)?;
                let raw_len = raw.len();
                records.clear();
                for (seg_id, rec) in raw {
                    if !cloud_record_is_live(&manifest, &seg_gen_map, &rec, Some(&seg_id)) {
                        continue;
                    }
                    records.push((0.0, rec));
                    if records.len() >= want {
                        break;
                    }
                }
                if records.len() >= want || raw_len < fetch || fetch >= max_fetch {
                    break;
                }
                fetch = fetch.saturating_mul(2).min(max_fetch);
            }
            Ok(RpcPayload::Records { records })
        }
        RpcOperation::Sessions { input } => {
            let (project, source, limit, grouping) = match input {
                SessionsInput::Request { request } => {
                    let src = request.source.clone();
                    (request.project, src, request.limit, None)
                }
                SessionsInput::Spec { spec } => (
                    spec.project,
                    spec.source.map(|s| s.as_str().to_string()),
                    spec.limit,
                    spec.project_grouping,
                ),
            };
            // NOTE: `client.sessions(machine, group, source, project, limit)` — source before project!
            let rows = client.sessions(None, None, source.as_deref(), project.as_deref(), limit)?;
            let sessions = rows
                .into_iter()
                .map(|r| serde_json::to_value(cloud_session_listing(r)))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(RpcPayload::Sessions {
                sessions,
                project_grouping: grouping,
            })
        }
        RpcOperation::SessionCount { request, .. } => {
            let rows = client.sessions(
                None,
                None,
                request.source.as_deref(),
                request.project.as_deref(),
                500,
            )?;
            let count: crate::cli::SessionCount =
                serde_json::from_value(serde_json::json!({ "total": rows.len() as u64 }))?;
            Ok(RpcPayload::SessionCount { count })
        }
        RpcOperation::Projects { source, .. } => {
            let src_str = source.map(|s| s.as_str().to_string());
            let rows = client.sessions(None, None, src_str.as_deref(), None, 500)?;
            let mut counts: std::collections::BTreeMap<String, (u64, u64)> =
                std::collections::BTreeMap::new();
            for row in rows {
                let name = row
                    .project
                    .unwrap_or_else(|| crate::analytics::UNFILED_PROJECT.to_string());
                let entry = counts.entry(name).or_insert((0, 0));
                entry.0 += 1;
                entry.1 = entry.1.max(row.last_at);
            }
            let projects = counts
                .into_iter()
                .map(|(project, (sessions, last_at))| {
                    serde_json::json!({
                        "project": project,
                        "sessions": sessions,
                        "last_at": last_at,
                    })
                })
                .collect();
            Ok(RpcPayload::Projects { projects })
        }
        RpcOperation::Session {
            session_id,
            source_path,
        } => {
            let Some((index, manifest)) = crate::sync::cas::open_cloud_index(paths, client)? else {
                return Ok(RpcPayload::Session {
                    context: SessionContext::new(
                        Vec::new(),
                        &source_path,
                        &session_id,
                        &default_cfg,
                    ),
                });
            };
            let seg_gen_map = cloud_seg_gen_map(&manifest);
            let records = cloud_live_session_records(
                &index,
                &manifest,
                &seg_gen_map,
                &session_id,
                &source_path,
            )?;
            Ok(RpcPayload::Session {
                context: SessionContext::new(records, &source_path, &session_id, &default_cfg),
            })
        }
        RpcOperation::Show { doc_id } => {
            let Some((index, manifest)) = crate::sync::cas::open_cloud_index(paths, client)? else {
                bail!("doc_id not found");
            };
            let seg_gen_map = cloud_seg_gen_map(&manifest);
            let record = index
                .records_by_doc_id_with_segments(doc_id)?
                .into_iter()
                .find(|(seg_id, rec)| {
                    cloud_record_is_live(&manifest, &seg_gen_map, rec, Some(seg_id))
                })
                .map(|(_, rec)| rec)
                .ok_or_else(|| anyhow!("doc_id not found"))?;
            Ok(RpcPayload::Record {
                record: Box::new(record),
            })
        }
        RpcOperation::ResolveRecord { selector } => {
            let Some((index, manifest)) = crate::sync::cas::open_cloud_index(paths, client)? else {
                bail!("record not found");
            };
            let seg_gen_map = cloud_seg_gen_map(&manifest);
            let rec = cloud_resolve_record(&index, &manifest, &seg_gen_map, &selector)?;
            Ok(RpcPayload::Record {
                record: Box::new(rec),
            })
        }
        RpcOperation::Context { selector, options } => {
            let Some((index, manifest)) = crate::sync::cas::open_cloud_index(paths, client)? else {
                bail!("record not found");
            };
            let seg_gen_map = cloud_seg_gen_map(&manifest);
            let ctx = cloud_context_records(&index, &manifest, &seg_gen_map, &selector, options)?;
            Ok(RpcPayload::Context { context: ctx })
        }
        RpcOperation::ReadRecord {
            selector,
            field,
            offset_chars,
            max_chars,
        } => {
            validate_context_selector(&selector)?;
            if max_chars == 0 {
                bail!("max_chars must be greater than zero for a record read");
            }
            let Some((index, manifest)) = crate::sync::cas::open_cloud_index(paths, client)? else {
                bail!("record not found");
            };
            let seg_gen_map = cloud_seg_gen_map(&manifest);
            let record = cloud_resolve_record(&index, &manifest, &seg_gen_map, &selector)?;
            let mut budget = ReadBudget::from_remaining(Some(max_chars));
            Ok(RpcPayload::BoundedRecord {
                record: Box::new(apply_record_budget(
                    record,
                    &mut budget,
                    field,
                    offset_chars,
                )?),
            })
        }
        RpcOperation::ReadContext {
            selector,
            options,
            offset,
            max_chars,
        } => {
            validate_context_selector(&selector)?;
            let Some((index, manifest)) = crate::sync::cas::open_cloud_index(paths, client)? else {
                bail!("record not found");
            };
            let seg_gen_map = cloud_seg_gen_map(&manifest);
            let context =
                cloud_context_records(&index, &manifest, &seg_gen_map, &selector, options)?;
            Ok(RpcPayload::BoundedContext {
                context: apply_context_budget(context, offset, Some(max_chars))?,
            })
        }
        RpcOperation::SessionPage { request } => {
            validate_session_page_request(&request)?;
            let Some((index, manifest)) = crate::sync::cas::open_cloud_index(paths, client)? else {
                return Ok(RpcPayload::SessionPage {
                    context: SessionPageContext {
                        session_id: request.session_id,
                        source_path: request.source_path,
                        records: Vec::new(),
                        cwd: None,
                        offset: request.offset,
                        total: 0,
                        next_offset: None,
                    },
                });
            };
            let seg_gen_map = cloud_seg_gen_map(&manifest);
            let (records, total, next_offset) =
                cloud_live_session_page(&index, &manifest, &seg_gen_map, &request)?;
            Ok(RpcPayload::SessionPage {
                context: SessionPageContext {
                    session_id: request.session_id,
                    source_path: request.source_path,
                    records,
                    cwd: None,
                    offset: request.offset,
                    total,
                    next_offset,
                },
            })
        }
        RpcOperation::SessionBatch { requests } => {
            validate_session_batch(&requests)?;
            let opened = crate::sync::cas::open_cloud_index(paths, client)?;
            let seg_gen_map = opened.as_ref().map(|(_, m)| cloud_seg_gen_map(m));
            let mut contexts = Vec::with_capacity(requests.len());
            for req in requests {
                let (records, total, next_offset) = match (&opened, &seg_gen_map) {
                    (Some((idx, manifest)), Some(map)) => {
                        cloud_live_session_page(idx, manifest, map, &req)?
                    }
                    _ => (Vec::new(), 0, None),
                };
                contexts.push(SessionPageContext {
                    session_id: req.session_id,
                    source_path: req.source_path,
                    records,
                    cwd: None,
                    offset: req.offset,
                    total,
                    next_offset,
                });
            }
            Ok(RpcPayload::SessionBatch { contexts })
        }
        RpcOperation::ReadSessionPages {
            requests,
            max_chars,
        } => {
            validate_session_batch(&requests)?;
            let opened = crate::sync::cas::open_cloud_index(paths, client)?;
            let seg_gen_map = opened.as_ref().map(|(_, m)| cloud_seg_gen_map(m));
            let mut contexts = Vec::with_capacity(requests.len());
            for req in requests {
                let (records, total, next_offset) = match (&opened, &seg_gen_map) {
                    (Some((idx, manifest)), Some(map)) => {
                        cloud_live_session_page(idx, manifest, map, &req)?
                    }
                    _ => (Vec::new(), 0, None),
                };
                contexts.push(SessionPageContext {
                    session_id: req.session_id,
                    source_path: req.source_path,
                    records,
                    cwd: None,
                    offset: req.offset,
                    total,
                    next_offset,
                });
            }
            Ok(RpcPayload::BoundedSessionPages {
                pages: apply_session_pages_budget(contexts, Some(max_chars))?,
            })
        }
        _ => Ok(RpcPayload::Error {
            message: "operation is not supported on a Cloudflare DO+R2 backend".to_string(),
        }),
    }
}

fn rpc(
    paths: &Paths,
    machine: &MachineConfig,
    operation: RpcOperation,
    timeout: Duration,
) -> Result<RpcPayload> {
    if let Some(hub_url) = machine.hub_url() {
        validate_machine(machine)?;
        let client = crate::sync::client::HubClient::new(hub_url, machine.hub_token())?;
        if client
            .is_cloud_backend()
            .with_context(|| format!("detect backend for machine '{}'", machine.id))?
        {
            return handle_cloud_rpc(paths, &client, operation);
        }
        let request = serde_json::to_vec(&RpcRequest {
            protocol: RPC_PROTOCOL,
            request: operation,
            usage_progress: false,
        })?;
        let raw = client.rpc_raw(&request, timeout)?;
        let response: RpcResponse = serde_json::from_slice(&raw)
            .with_context(|| format!("invalid hub RPC response from '{}'", machine.id))?;
        if response.protocol != RPC_PROTOCOL {
            bail!(
                "machine '{}' uses RPC protocol {}; expected {RPC_PROTOCOL}",
                machine.id,
                response.protocol
            );
        }
        return Ok(response.response);
    }
    let mut child = spawn_rpc(paths, machine, timeout, false)?;
    let usage_progress = matches!(&operation,
        RpcOperation::HomeActivity { request, .. } if request.metric == crate::web::ActivityMetric::Tokens);
    let request = serde_json::to_vec(&RpcRequest {
        protocol: RPC_PROTOCOL,
        request: operation,
        usage_progress,
    })?;
    child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("missing SSH stdin"))?
        .write_all(&request)?;

    let (status, stdout, stderr) = wait_rpc_child(
        &mut child,
        &machine.id,
        timeout,
        usage_progress,
        crate::usage::publish_remote_scan_progress,
    )?;
    if !status.success() {
        let message = String::from_utf8_lossy(&stderr).trim().to_string();
        bail!(
            "SSH request to '{}' exited with {status}: {}",
            machine.id,
            if message.is_empty() {
                "no error output"
            } else {
                &message
            }
        );
    }
    let response: RpcResponse = serde_json::from_slice(&stdout)
        .with_context(|| format!("invalid RPC response from '{}'", machine.id))?;
    if response.protocol != RPC_PROTOCOL {
        bail!(
            "machine '{}' uses RPC protocol {}; expected {RPC_PROTOCOL}",
            machine.id,
            response.protocol
        );
    }
    Ok(response.response)
}

#[derive(Debug, Deserialize)]
struct RpcUsageProgress {
    source: String,
    done: usize,
    total: usize,
}

fn wait_rpc_child(
    child: &mut std::process::Child,
    machine_id: &str,
    timeout: Duration,
    usage_progress: bool,
    mut publish: impl FnMut(crate::usage::UsageScanProgress),
) -> Result<(std::process::ExitStatus, Vec<u8>, Vec<u8>)> {
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("missing SSH stdout"))?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| anyhow!("missing SSH stderr"))?;
    let stdout_thread = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).map(|_| bytes)
    });
    let (progress_sender, progress_receiver) = std::sync::mpsc::sync_channel(64);
    let stderr_thread = std::thread::spawn(move || -> std::io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let mut line = Vec::new();
        let mut discard_line = false;
        let mut buffer = [0; 8192];
        loop {
            let count = stderr.read(&mut buffer)?;
            if count == 0 {
                return Ok(bytes);
            }
            if !usage_progress {
                bytes.extend_from_slice(&buffer[..count]);
                continue;
            }
            // Keep the final diagnostic even after a long stream of progress.
            let excess = (bytes.len() + count).saturating_sub(65_536);
            bytes.drain(..excess);
            bytes.extend_from_slice(&buffer[..count]);
            for &byte in &buffer[..count] {
                if byte == b'\n' {
                    if !discard_line
                        && let Some(json) = line.strip_prefix(b"MEMEX_PROGRESS ")
                        && let Ok(progress) = serde_json::from_slice::<RpcUsageProgress>(json)
                    {
                        let _ = progress_sender.try_send((Instant::now(), progress));
                    }
                    line.clear();
                    discard_line = false;
                } else if !discard_line {
                    if line.len() == 65_536 {
                        line.clear();
                        discard_line = true;
                    } else {
                        line.push(byte);
                    }
                }
            }
        }
    });

    let mut deadline = Instant::now() + timeout;
    let mut completed = HashMap::new();
    let status = loop {
        for (received_at, progress) in progress_receiver.try_iter() {
            let Some(source) = crate::types::SourceKind::from_label(&progress.source) else {
                continue;
            };
            if progress.total == 0 || progress.done == 0 || progress.done > progress.total {
                continue;
            }
            let previous = completed.entry(source.label()).or_insert(0);
            if progress.done <= *previous {
                continue;
            }
            *previous = progress.done;
            deadline = received_at + timeout;
            publish(crate::usage::UsageScanProgress {
                source: source.label(),
                done: progress.done,
                total: progress.total,
            });
        }
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            bail!(
                "SSH request to '{}' timed out after {}s",
                machine_id,
                timeout.as_secs()
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let stdout = stdout_thread
        .join()
        .map_err(|_| anyhow!("SSH stdout reader panicked"))??;
    let stderr = stderr_thread
        .join()
        .map_err(|_| anyhow!("SSH stderr reader panicked"))??;
    Ok((status, stdout, stderr))
}

fn validate_machine(machine: &MachineConfig) -> Result<()> {
    if machine.id.is_empty()
        || machine.id == LOCAL_MACHINE_ID
        || !machine
            .id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        bail!("invalid machine id '{}'", machine.id);
    }
    if let Some(url) = machine.hub_url() {
        if !crate::sync::client::is_hub_url(url) {
            bail!(
                "machine '{}' has invalid hub URL {:?}; expected http:// or https://",
                machine.id,
                url
            );
        }
        return Ok(());
    }
    let target = machine
        .ssh_target()
        .ok_or_else(|| anyhow!("machine '{}' has no SSH or hub transport", machine.id))?;
    if target.starts_with('-') || target.is_empty() || target.chars().any(char::is_whitespace) {
        bail!("machine '{}' has an unsafe SSH target", machine.id);
    }
    let command = machine.command();
    if command.starts_with('-')
        || command.is_empty()
        || !command.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'_' | b'-' | b'~')
        })
    {
        bail!("machine '{}' has an unsafe command", machine.id);
    }
    Ok(())
}

fn matches_filters(record: &Record, options: &QueryOptions) -> bool {
    options
        .project
        .as_ref()
        .is_none_or(|project| record.project == *project)
        && (options.roles.is_empty() || options.roles.contains(&record.role))
        && options
            .tool
            .as_ref()
            .is_none_or(|tool| record.tool_name.as_deref() == Some(tool.as_str()))
        && options
            .session_id
            .as_ref()
            .is_none_or(|session| record.session_id == *session)
        && options.session_scope.as_ref().is_none_or(|scope| {
            scope.iter().any(|key| {
                key.source == record.source
                    && key.session_id == record.session_id
                    && key.source_path == record.source_path
            })
        })
        && options
            .source
            .is_none_or(|source| source.matches(record.source))
        && options.since.is_none_or(|since| record.ts >= since)
        && options.until.is_none_or(|until| record.ts <= until)
}

fn apply_recency(score: f32, ts: u64, now_ms: u64, weight: f32, half_life_days: f32) -> f32 {
    if score <= 0.0 || weight <= 0.0 || half_life_days <= 0.0 || ts == 0 {
        return score;
    }
    let age_ms = now_ms.saturating_sub(ts);
    let age_days = age_ms as f32 / (1000.0 * 60.0 * 60.0 * 24.0);
    let decay = (-std::f32::consts::LN_2 * age_days / half_life_days).exp();
    score * (1.0 + weight * decay)
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(test)]
mod abbreviate_tests {
    use super::{SEARCH_TEXT_BUDGET, abbreviate_field};
    use crate::cli::build_matchers;

    #[test]
    fn query_syntax_keeps_the_positive_text_window() {
        for query in ["\"needle\"", "text:needle AND NOT text:padding"] {
            let mut field = format!("padding {} needle evidence", "x".repeat(200));
            abbreviate_field(&mut field, 40, &build_matchers(query).unwrap());
            assert!(field.contains("needle"));
            assert!(!field.contains("padding"));
        }
    }

    #[test]
    fn an_identifier_past_an_early_common_word_stays_in_the_window() {
        let mut field = format!(
            "error: the build failed {} then parse_retry_budget_v2 rejected the request",
            "while compiling the workspace ".repeat(200)
        );
        let matchers = build_matchers("error parse_retry_budget_v2").unwrap();
        abbreviate_field(&mut field, SEARCH_TEXT_BUDGET, &matchers);
        assert!(field.contains("parse_retry_budget_v2"), "{field}");
        assert!(field.starts_with('…'));
        assert!(field.chars().count() <= SEARCH_TEXT_BUDGET + 2);

        // When the start already shows the identifier, the field keeps its start.
        let mut early = format!(
            "error in parse_retry_budget_v2 {}error again",
            "while compiling the workspace ".repeat(200)
        );
        abbreviate_field(&mut early, SEARCH_TEXT_BUDGET, &matchers);
        assert!(early.starts_with("error in parse_retry_budget_v2"));
    }

    #[test]
    fn short_fields_are_untouched_and_long_ones_keep_the_query_window() {
        let terms = build_matchers("needle").unwrap();
        let mut short = "a needle in here".to_string();
        abbreviate_field(&mut short, 100, &terms);
        assert_eq!(short, "a needle in here");
        let mut long = format!("{}needle tail", "x".repeat(500));
        abbreviate_field(&mut long, 40, &terms);
        assert!(long.starts_with('…') && long.contains("needle"), "{long}");
        assert!(long.chars().count() <= 42);
        let mut early = format!("needle {}", "y".repeat(500));
        abbreviate_field(&mut early, 40, &terms);
        assert!(early.starts_with("needle") && early.ends_with('…'));
        let mut unicode = "é".repeat(50);
        abbreviate_field(&mut unicode, 10, &[]);
        assert_eq!(unicode, format!("{}…", "é".repeat(10)));
    }

    #[test]
    fn a_prefix_that_grows_when_lowercased_still_keeps_the_query_window() {
        let terms = build_matchers("needle").unwrap();

        // `İ` lowercases to two characters, so an offset taken from a lowercased copy
        // would overshoot the original; hits must be located in the original text.
        let mut turkish = format!("{}needle tail", "İ".repeat(100));
        abbreviate_field(&mut turkish, 40, &terms);
        assert!(turkish.contains("needle"), "{turkish}");
        assert!(turkish.starts_with('…'));
        assert!(turkish.chars().count() <= 42, "{}", turkish.chars().count());

        // Final sigma lowercases to a different character of the same width.
        let mut greek = format!("{}needle tail", "Σ".repeat(100));
        abbreviate_field(&mut greek, 40, &terms);
        assert!(greek.contains("needle"), "{greek}");

        let mut mixed = format!("{}needle", "İa".repeat(60));
        abbreviate_field(&mut mixed, 30, &terms);
        assert!(mixed.contains("needle"), "{mixed}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analytics::AnalyticsWriter;
    use crate::config::{ControlConfig, IndexBackendConfig, MultiMachineConfig};
    use crate::types::{RecordLinks, SourceKind};
    use tempfile::TempDir;

    #[test]
    fn session_context_selects_resume_directory_on_owning_machine() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = crate::test_support::env_lock();
        let server = temp.path().join("server");
        let client = temp.path().join("client");
        let wire_responses = {
            let _env = crate::test_support::pin_source_roots(&server);
            let store = server.join("CODEX_HOME/sessions/2026/09");
            std::fs::create_dir_all(&store).unwrap();
            let path = store.join("session.jsonl");
            let worktree = server.join("CODEX_HOME/worktrees/24d4/memex");
            std::fs::create_dir_all(&worktree).unwrap();
            let cases = [
                (None, server.join("HOME")),
                (Some(store.clone()), server.join("HOME")),
                (Some(server.join("deleted")), server.join("HOME")),
                (Some(worktree.clone()), worktree),
            ];
            cases
                .into_iter()
                .map(|(cwd, expected)| {
                    std::fs::write(
                        &path,
                        serde_json::json!({"type": "session_meta", "payload": {"cwd": cwd}})
                            .to_string(),
                    )
                    .unwrap();
                    let context = SessionContext::new(
                        Vec::new(),
                        path.to_str().unwrap(),
                        "s1",
                        &UserConfig::default(),
                    );
                    // Factual cwd stays distinct from the safe fallback.
                    assert_eq!(
                        context.cwd,
                        cwd.map(|dir| dir.to_string_lossy().into_owned())
                    );
                    (serde_json::to_string(&context).unwrap(), expected)
                })
                .collect::<Vec<_>>()
        };
        let _env = crate::test_support::pin_source_roots(&client);
        for (wire, expected) in wire_responses {
            let context: SessionContext = serde_json::from_str(&wire).unwrap();
            assert_eq!(context.resume_cwd.as_deref(), expected.to_str());
        }
    }

    #[test]
    fn session_context_enforces_antigravity_resume_policy_on_the_owner() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("accounts/one/store");
        let path = root.join("brain/s1/.system_generated/logs/transcript.jsonl");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let path = path.to_str().unwrap();
        let mut record = test_record(1, "s1", path, 0);
        record.source = SourceKind::Antigravity;
        let config = UserConfig {
            antigravity_paths: Some(vec![crate::config::AntigravityPath {
                path: temp
                    .path()
                    .join("accounts/*/store")
                    .to_string_lossy()
                    .into_owned(),
                resume: false,
            }]),
            ..Default::default()
        };
        let context = SessionContext::new(vec![record], path, "s1", &config);
        let wire = serde_json::to_string(&context).unwrap();
        let received: SessionContext = serde_json::from_str(&wire).unwrap();
        assert!(received.resume_disabled);
        assert!(received.resume_cwd.is_none());
        assert_eq!(received.records.len(), 1);
    }

    #[test]
    fn legacy_session_context_does_not_claim_a_safe_resume_directory() {
        let context: SessionContext =
            serde_json::from_str(r#"{"records":[],"cwd":"/remote/.codex/sessions"}"#).unwrap();
        assert!(context.resume_cwd.is_none());
        assert!(!context.resume_disabled);
        assert_eq!(context.cwd.as_deref(), Some("/remote/.codex/sessions"));
    }
    fn activity_progress_child(script: &str) -> std::process::Child {
        Command::new("sh")
            .args(["-c", script])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    #[test]
    fn activity_rpc_progress_extends_idle_deadline_and_preserves_output() {
        let mut child = activity_progress_child(
            r#"
            for done in 1 2 3 4 5; do
                printf 'MEMEX_PROGRESS {"source":"codex","done":%s,"total":5}\n' "$done" >&2
                sleep 0.1
            done
            printf 'complete'
            printf 'diagnostic\n' >&2
        "#,
        );
        let started = Instant::now();
        let mut updates = Vec::new();
        let (status, output, stderr) = wait_rpc_child(
            &mut child,
            "fixture",
            Duration::from_millis(250),
            true,
            |progress| updates.push(progress.done),
        )
        .unwrap();
        assert!(status.success());
        assert!(started.elapsed() > Duration::from_millis(250));
        assert_eq!(output, b"complete");
        assert!(String::from_utf8(stderr).unwrap().contains("diagnostic"));
        assert_eq!(updates, [1, 2, 3, 4, 5]);
    }

    #[test]
    fn activity_rpc_nonadvancing_or_unrequested_progress_times_out_and_reaps_child() {
        for (progress, enabled) in [
            (r#"{"source":"codex","done":0,"total":5}"#, true),
            (r#"{"source":"codex","done":1,"total":5}"#, true),
            (r#"{"source":"codex","done":4,"total":3}"#, true),
            (r#"{"source":"codex","done":-1,"total":3}"#, true),
            (r#"{"source":"codex","done":1,"total":0}"#, true),
            (r#"{"source":"unknown","done":1,"total":3}"#, true),
            ("invalid JSON", true),
            (r#"{"source":"codex","done":2,"total":5}"#, false),
        ] {
            let script = format!(
                "while :; do printf '%s\\n' 'MEMEX_PROGRESS {progress}' >&2; sleep 0.05; done"
            );
            let mut child = activity_progress_child(&script);
            let started = Instant::now();
            let result = wait_rpc_child(
                &mut child,
                "fixture",
                Duration::from_millis(200),
                enabled,
                |_| {},
            );
            assert!(result.unwrap_err().to_string().contains("timed out"));
            assert!(started.elapsed() < Duration::from_secs(2));
            assert!(child.try_wait().unwrap().is_some());
        }
        let mut child = activity_progress_child(
            r#"
            printf 'MEMEX_PROGRESS {"source":"codex","done":3,"total":5}\n' >&2
            sleep 0.1
            while :; do printf 'MEMEX_PROGRESS {"source":"codex","done":2,"total":5}\n' >&2; sleep 0.05; done
        "#,
        );
        assert!(
            wait_rpc_child(
                &mut child,
                "fixture",
                Duration::from_millis(200),
                true,
                |_| {}
            )
            .is_err()
        );
        assert!(child.try_wait().unwrap().is_some());
    }

    #[test]
    fn activity_rpc_progress_discards_overlong_lines_and_bounds_diagnostics() {
        let mut child = activity_progress_child(
            r#"
            awk 'BEGIN { for (i=0; i<70000; i++) printf "x"; print "" }' >&2
            printf 'MEMEX_PROGRESS {"source":"codex","done":1,"total":1}\n' >&2
            sleep 0.1
            printf 'complete'
            printf 'final SSH failure detail\n' >&2
        "#,
        );
        let mut updates = Vec::new();
        let (_, output, stderr) = wait_rpc_child(
            &mut child,
            "fixture",
            Duration::from_secs(2),
            true,
            |progress| updates.push(progress.done),
        )
        .unwrap();
        assert_eq!(output, b"complete");
        assert_eq!(stderr.len(), 65_536);
        assert!(
            String::from_utf8(stderr)
                .unwrap()
                .ends_with("final SSH failure detail\n")
        );
        assert_eq!(updates, [1]);
    }

    #[test]
    fn activity_rpc_progress_is_optional_for_existing_requests() {
        let request: RpcRequest =
            serde_json::from_value(serde_json::json!({"protocol": 1, "request": {"op": "ping"}}))
                .unwrap();
        assert!(!request.usage_progress);
        assert!(
            serde_json::to_value(request)
                .unwrap()
                .get("usage_progress")
                .is_none()
        );
    }

    #[test]
    fn legacy_home_activity_preserves_every_nonquery_filter() {
        use crate::web::{ActivityMetric, ActivityRequest, TimeRange};
        let now = 200 * 86_400_000;
        for metric in [ActivityMetric::Sessions, ActivityMetric::Tokens] {
            for origin in [
                SessionKindFilter::All,
                SessionKindFilter::Regular,
                SessionKindFilter::Primary,
                SessionKindFilter::Subagent,
            ] {
                for range in [
                    None,
                    Some(TimeRange::Day),
                    Some(TimeRange::Week),
                    Some(TimeRange::Month),
                    Some(TimeRange::All),
                ] {
                    for filtered in [false, true] {
                        let request = ActivityRequest {
                            metric,
                            query: String::new(),
                            source: filtered.then_some(SourceFilter::Codex),
                            project: filtered.then(|| "memex".to_string()),
                            days: 10,
                            range,
                            origin,
                        };
                        let mut calls = 0;
                        let payload = remote_activity_with(&request, now, |operation| {
                            calls += 1;
                            match operation {
                                RpcOperation::HomeActivity { .. } => {
                                    Err(anyhow!("unknown variant `home_activity`"))
                                }
                                RpcOperation::SessionActivity { spec } => {
                                    assert!(matches!(metric, ActivityMetric::Sessions));
                                    assert_eq!(spec.source, request.source);
                                    assert_eq!(spec.project, request.project);
                                    assert_eq!(spec.kind, Some(origin));
                                    assert_eq!(spec.project_grouping, ProjectGrouping::Flat);
                                    assert_eq!(spec.until_ms, None);
                                    assert_eq!(
                                        spec.since_ms,
                                        range
                                            .map(|value| value.since_ms(now))
                                            .unwrap_or(Some(now - 10 * 86_400_000))
                                    );
                                    Ok(RpcPayload::SessionActivity {
                                        points: vec![SessionActivityPointWire {
                                            machine: "peer".into(),
                                            source: "codex".into(),
                                            timestamp_ms: now,
                                        }],
                                    })
                                }
                                RpcOperation::UsageActivity { spec } => {
                                    assert!(matches!(metric, ActivityMetric::Tokens));
                                    assert_eq!(spec.source, request.source);
                                    assert_eq!(spec.project, request.project);
                                    assert_eq!(spec.kind, Some(origin));
                                    assert_eq!(spec.project_grouping, ProjectGrouping::Flat);
                                    assert_eq!(spec.until_ms, None);
                                    assert_eq!(
                                        spec.since_ms,
                                        range
                                            .map(|value| value.since_ms(now))
                                            .unwrap_or(Some(now - 10 * 86_400_000))
                                    );
                                    assert!(spec.session_keys.is_none());
                                    assert!(!spec.include_events);
                                    Ok(RpcPayload::UsageActivity {
                                        points: vec![UsageActivityPointWire {
                                            machine: "peer".into(),
                                            source: "codex".into(),
                                            timestamp_ms: now,
                                            total_tokens: 42,
                                        }],
                                        partial: true,
                                    })
                                }
                                _ => panic!("unexpected legacy operation"),
                            }
                        })
                        .unwrap();
                        assert_eq!(calls, 2);
                        let json = serde_json::to_value(payload).unwrap();
                        assert_eq!(
                            json["points"][0]["value"],
                            if matches!(metric, ActivityMetric::Tokens) {
                                42
                            } else {
                                1
                            }
                        );
                        assert_eq!(json["partial"], matches!(metric, ActivityMetric::Tokens));
                    }
                }
            }
        }
    }

    #[test]
    fn legacy_home_activity_never_ignores_query_or_other_errors() {
        use crate::web::{ActivityMetric, ActivityRequest, TimeRange};
        for metric in [ActivityMetric::Sessions, ActivityMetric::Tokens] {
            let mut request = ActivityRequest {
                metric,
                query: "exact search".into(),
                source: None,
                project: None,
                days: 30,
                range: Some(TimeRange::All),
                origin: SessionKindFilter::All,
            };
            let mut calls = 0;
            let error = remote_activity_with(&request, 100, |_| {
                calls += 1;
                Err(anyhow!("unknown variant `home_activity`"))
            })
            .unwrap_err();
            assert_eq!(calls, 1);
            assert!(error.to_string().contains("activity filtered by search"));
            request.query.clear();
            for message in [
                "connection timed out",
                "invalid activity data",
                "unknown variant `another_operation`",
                "unsupported RPC protocol",
            ] {
                let mut calls = 0;
                let error = remote_activity_with(&request, 100, |_| {
                    calls += 1;
                    Err(anyhow!(message.to_string()))
                })
                .unwrap_err();
                assert_eq!(calls, 1);
                assert_eq!(error.to_string(), message);
            }
        }
    }

    fn machine(id: &str) -> MachineConfig {
        MachineConfig {
            id: id.to_string(),
            label: None,
            ssh: None,
            url: None,
            token: None,
            command: None,
            enabled: None,
            control: Some(ControlConfig {
                kind: "ssh".to_string(),
                host: "mini".to_string(),
            }),
            index: Some(IndexBackendConfig {
                kind: "remote".to_string(),
                bucket: None,
                prefix: None,
                cache: None,
            }),
        }
    }

    #[test]
    fn a_spec_asks_for_the_roles_it_lists_and_the_one_it_carries() {
        let listed: SearchSpec = serde_json::from_str(
            r#"{"query":"q","limit":5,"mode":"lexical","recency_weight":1.0,
                "recency_half_life_days":30.0,"roles":["user","assistant"]}"#,
        )
        .expect("roles");
        assert_eq!(
            listed.requested_roles(),
            vec!["user".to_string(), "assistant".to_string()]
        );

        let lone: SearchSpec = serde_json::from_str(
            r#"{"query":"q","limit":5,"mode":"lexical","recency_weight":1.0,
                "recency_half_life_days":30.0,"role":"tool_use"}"#,
        )
        .expect("role");
        assert_eq!(lone.requested_roles(), vec!["tool_use".to_string()]);

        let neither: SearchSpec = serde_json::from_str(
            r#"{"query":"q","limit":5,"mode":"lexical","recency_weight":1.0,
                "recency_half_life_days":30.0}"#,
        )
        .expect("neither");
        assert!(neither.requested_roles().is_empty());
    }

    fn search_spec(mode: SearchMode) -> SearchSpec {
        SearchSpec {
            query: "query readiness".to_string(),
            project: None,
            roles: Vec::new(),
            role: None,
            tool: None,
            session_id: None,
            session_scope: None,
            cwd: None,
            source: None,
            since: None,
            until: None,
            limit: 10,
            multi_query_origin: None,
            mode,
            recency_weight: 0.0,
            recency_half_life_days: 30.0,
            min_score: None,
            project_grouping: None,
            text_limit: None,
            tags: Vec::new(),
        }
    }

    #[test]
    fn search_preview_bounds_source_content_but_preserves_unlimited_reads() {
        let mut record = test_record(1, "session", "session.jsonl", 0);
        record.links.source_content = Some("content".repeat(1000));
        let mut records = vec![(1.0, record)];
        let mut spec = search_spec(SearchMode::Lexical);
        spec.abbreviate(&mut records);
        assert_eq!(
            records[0].1.links.source_content.as_ref().unwrap().len(),
            7000
        );
        spec.text_limit = Some(64);
        spec.abbreviate(&mut records);
        let preview = records[0].1.links.source_content.as_ref().unwrap();
        assert!(preview.chars().count() <= 66);
        assert!(preview.ends_with('…'));
        records[0].1.links.source_content = Some("short original".into());
        spec.abbreviate(&mut records);
        assert_eq!(
            records[0].1.links.source_content.as_deref(),
            Some("short original")
        );
    }

    fn test_record(doc_id: u64, session_id: &str, source_path: &str, turn_id: u32) -> Record {
        Record {
            source: SourceKind::Codex,
            doc_id,
            ts: doc_id,
            project: "memex".to_string(),
            session_id: session_id.to_string(),
            turn_id,
            role: "assistant".to_string(),
            text: format!("record {doc_id}"),
            tool_name: None,
            tool_input: None,
            tool_output: None,
            links: RecordLinks::default(),
            source_path: source_path.to_string(),
        }
    }

    /// One machine's scored hits; each record's `doc_id` names it in assertions.
    fn machine_hits(machine: &str, hits: &[(f32, u64)]) -> (String, Vec<(f32, Record)>) {
        let records = hits
            .iter()
            .map(|&(score, doc_id)| (score, test_record(doc_id, machine, "session.jsonl", 1)))
            .collect();
        (machine.to_string(), records)
    }

    fn merged_order(results: &[LocatedRecord]) -> Vec<(&str, u64)> {
        results
            .iter()
            .map(|result| (result.machine.as_str(), result.record.doc_id))
            .collect()
    }

    #[test]
    fn lexical_machines_merge_by_score_instead_of_interleaving_ranks() {
        // The laptop's best hit is weaker than every hit on the devbox.
        let successes = vec![
            machine_hits("laptop", &[(4.0, 1), (1.0, 2)]),
            machine_hits("devbox", &[(42.0, 3), (39.0, 4)]),
        ];
        let merged = merge_machine_results(successes, &search_spec(SearchMode::Lexical));

        assert_eq!(
            merged_order(&merged),
            vec![("devbox", 3), ("devbox", 4), ("laptop", 1), ("laptop", 2)]
        );
        let scores: Vec<f32> = merged.iter().map(|result| result.score).collect();
        assert_eq!(scores, vec![42.0, 39.0, 4.0, 1.0]);
    }

    #[test]
    fn lexical_merge_applies_min_score_and_limit_across_machines() {
        let successes = vec![
            machine_hits("laptop", &[(4.0, 1), (1.0, 2)]),
            machine_hits("devbox", &[(42.0, 3), (3.0, 4)]),
        ];
        let spec = SearchSpec {
            min_score: Some(2.0),
            limit: 2,
            ..search_spec(SearchMode::Lexical)
        };

        let merged = merge_machine_results(successes, &spec);

        assert_eq!(merged_order(&merged), vec![("devbox", 3), ("laptop", 1)]);
    }

    #[test]
    fn semantic_and_hybrid_machines_keep_rank_fusion() {
        // A peer without vectors falls back to lexical scores on a much larger
        // scale than the other peer's similarities, so ranks order the merge.
        for mode in [SearchMode::Semantic, SearchMode::Hybrid] {
            let successes = vec![
                machine_hits("laptop", &[(0.9, 1), (0.8, 2)]),
                machine_hits("devbox", &[(42.0, 3), (39.0, 4)]),
            ];
            let merged = merge_machine_results(successes, &search_spec(mode));

            // Equal ranks tie and fall back to the newer record.
            assert_eq!(
                merged_order(&merged),
                vec![("devbox", 3), ("laptop", 1), ("devbox", 4), ("laptop", 2)],
                "{mode:?}"
            );
            assert_eq!(merged[0].score, merged[1].score, "{mode:?}");
        }
    }

    #[test]
    fn a_single_machine_keeps_its_own_scores_in_every_mode() {
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let merged = merge_machine_results(
                vec![machine_hits("laptop", &[(0.9, 1), (0.8, 2)])],
                &search_spec(mode),
            );
            let scores: Vec<f32> = merged.iter().map(|result| result.score).collect();
            assert_eq!(scores, vec![0.9, 0.8], "{mode:?}");
        }
    }

    #[test]
    fn merging_drops_records_a_peer_returned_outside_the_requested_roles() {
        // A peer older than role sets ignores `roles` and answers with every role.
        let peer_page = || {
            let (machine, mut records) = machine_hits("peer", &[(4.0, 1), (3.0, 2), (2.0, 3)]);
            for ((_, record), role) in records.iter_mut().zip(["user", "assistant", "tool_use"]) {
                record.role = role.to_string();
            }
            vec![(machine, records)]
        };
        let merged_roles = |spec: &SearchSpec| {
            merge_machine_results(peer_page(), spec)
                .into_iter()
                .map(|result| result.record.role)
                .collect::<Vec<_>>()
        };

        let mut spec = search_spec(SearchMode::Lexical);
        spec.roles = vec!["user".to_string(), "tool_use".to_string()];
        assert_eq!(merged_roles(&spec), ["user", "tool_use"]);

        spec.roles = Vec::new();
        spec.role = Some("assistant".to_string());
        assert_eq!(merged_roles(&spec), ["assistant"]);

        spec.role = None;
        assert_eq!(merged_roles(&spec), ["user", "assistant", "tool_use"]);
    }

    fn write_test_index(paths: &Paths, records: &[Record]) {
        paths.ensure_dirs().unwrap();
        let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
        let mut writer = index.writer().unwrap();
        for record in records {
            index.add_record(&mut writer, record).unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        index.publish_generation().unwrap();
    }

    fn rpc_handler_round_trip(
        paths: &Paths,
        config: &UserConfig,
        operation: RpcOperation,
    ) -> RpcPayload {
        let request = serde_json::to_vec(&RpcRequest {
            protocol: RPC_PROTOCOL,
            request: operation,
            usage_progress: false,
        })
        .unwrap();
        let request: RpcRequest = serde_json::from_slice(&request).unwrap();
        let response = handle_rpc(paths, config, request.request, true).unwrap();
        let response = serde_json::to_vec(&RpcResponse {
            protocol: RPC_PROTOCOL,
            response,
        })
        .unwrap();
        serde_json::from_slice::<RpcResponse>(&response)
            .unwrap()
            .response
    }

    #[test]
    fn remote_model_name_with_embeddings_off_keeps_indexing_and_search_working() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let config: UserConfig = toml::from_str(
            r#"
                embeddings = false
                model = "nomic-embed-text"
            "#,
        )
        .unwrap();
        let options = local_ingest_options(&config).expect("auto-index options");
        assert!(!options.embeddings);
        assert_eq!(
            options.model,
            ModelChoice::Remote("nomic-embed-text".to_string())
        );
        search_local(&paths, &config, &search_spec(SearchMode::Lexical), false)
            .expect("lexical search");
    }

    #[test]
    fn blank_query_never_reaches_the_remote_embedder() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let mut vector =
            VectorIndex::open_or_create(&paths.vectors, 8, Some("remote:text-embedding-3-small"))
                .unwrap();
        vector.add(1, &[0.1; 8]).unwrap();
        vector.save().unwrap();
        // Any request to this endpoint fails.
        let config: UserConfig = toml::from_str(
            r#"
                embeddings = "remote"
                model = "text-embedding-3-small"
                embedding_base_url = "http://127.0.0.1:9/v1"
                embedding_max_retries = 0
            "#,
        )
        .unwrap();
        for mode in [SearchMode::Semantic, SearchMode::Hybrid] {
            let spec = SearchSpec {
                query: " \t\n".to_string(),
                ..search_spec(mode)
            };
            search_local(&paths, &config, &spec, false).expect("blank query uses lexical search");
        }
    }

    #[test]
    fn remote_mode_rejects_local_vectors_before_loading_a_model() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let mut vector = VectorIndex::open_or_create(&paths.vectors, 768, Some("gemma")).unwrap();
        vector.add(1, &[0.1; 768]).unwrap();
        vector.save().unwrap();
        // Loading gemma or contacting this endpoint would yield a different error.
        let config: UserConfig = toml::from_str(
            r#"
                embeddings = "remote"
                model = "text-embedding-3-small"
                embedding_base_url = "http://127.0.0.1:9/v1"
            "#,
        )
        .unwrap();
        for mode in [SearchMode::Semantic, SearchMode::Hybrid] {
            let error = search_local(&paths, &config, &search_spec(mode), false)
                .expect_err("reject local vectors in remote mode")
                .to_string();
            assert_eq!(
                error,
                "vectors use local model gemma but embeddings = \"remote\"; run `memex embed` \
                 to rebuild with the remote model"
            );
        }
    }

    #[test]
    fn vector_query_model_prefers_metadata_and_uses_configured_fallback() {
        let tmp = TempDir::new().unwrap();

        let mut with_metadata =
            VectorIndex::open_or_create(&tmp.path().join("with-metadata"), 64, Some("bge"))
                .unwrap();
        with_metadata.add(1, &[0.0; 64]).unwrap();
        let selected = resolve_vector_query_model(&with_metadata, || {
            Err(anyhow!("configured fallback should not be resolved"))
        })
        .unwrap();
        assert_eq!(selected, Some(ModelChoice::bge_small()));

        let mut without_metadata =
            VectorIndex::open_or_create(&tmp.path().join("without-metadata"), 64, None).unwrap();
        without_metadata.add(1, &[0.0; 64]).unwrap();
        let selected =
            resolve_vector_query_model(&without_metadata, || Ok(ModelChoice::minilm())).unwrap();
        assert_eq!(selected, Some(ModelChoice::minilm()));
    }

    #[test]
    fn empty_vector_index_falls_back_for_federated_semantic_and_hybrid_search() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();

        let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
        let mut writer = index.writer().unwrap();
        index
            .add_record(
                &mut writer,
                &Record {
                    source: SourceKind::Codex,
                    doc_id: 1,
                    ts: 1,
                    project: "memex".to_string(),
                    session_id: "session".to_string(),
                    turn_id: 1,
                    role: "assistant".to_string(),
                    text: "query readiness".to_string(),
                    tool_name: None,
                    tool_input: None,
                    tool_output: None,
                    links: RecordLinks::default(),
                    source_path: "session.jsonl".to_string(),
                },
            )
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        index.publish_generation().unwrap();

        let vector = VectorIndex::open_or_create(&paths.vectors, 64, Some("bge")).unwrap();
        assert_eq!(
            resolve_vector_query_model(&vector, || {
                Err(anyhow!("configured fallback should not be resolved"))
            })
            .unwrap(),
            None
        );
        vector.save().unwrap();

        for mode in [SearchMode::Semantic, SearchMode::Hybrid] {
            let result = federated_search(
                &paths,
                &UserConfig::default(),
                &[LOCAL_MACHINE_ID.to_string()],
                &search_spec(mode),
                false,
                &[],
            )
            .unwrap();

            assert!(result.failures.is_empty());
            assert_eq!(result.items.len(), 1);
            assert_eq!(result.items[0].record.doc_id, 1);
        }
    }

    #[test]
    fn local_show_page_and_batch_hydration_preserve_machine_selectors() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        let records = vec![
            test_record(1, "session", "a.jsonl", 1),
            test_record(2, "session", "a.jsonl", 2),
            test_record(3, "session", "b.jsonl", 3),
        ];
        write_test_index(&paths, &records);

        let config = UserConfig::default();
        assert_eq!(
            record_by_doc_id(&paths, &config, LOCAL_MACHINE_ID, 2)
                .unwrap()
                .source_path,
            "a.jsonl"
        );

        let page = session_page_context(
            &paths,
            &config,
            LOCAL_MACHINE_ID,
            &SessionPageRequest {
                session_id: "session".to_string(),
                source_path: "a.jsonl".to_string(),
                offset: 1,
                limit: 1,
            },
        )
        .unwrap();
        assert_eq!(page.total, 2);
        assert_eq!(
            page.records
                .iter()
                .map(|record| record.doc_id)
                .collect::<Vec<_>>(),
            [2]
        );
        assert_eq!(page.next_offset, None);

        let contexts = batch_session_contexts(
            &paths,
            &config,
            LOCAL_MACHINE_ID,
            &[
                SessionPageRequest {
                    session_id: "session".to_string(),
                    source_path: "a.jsonl".to_string(),
                    offset: 0,
                    limit: 1,
                },
                SessionPageRequest {
                    session_id: "session".to_string(),
                    source_path: "b.jsonl".to_string(),
                    offset: 0,
                    limit: 1,
                },
            ],
        )
        .unwrap();
        assert_eq!(contexts.len(), 2);
        assert_eq!(contexts[0].records[0].doc_id, 1);
        assert_eq!(contexts[1].records[0].doc_id, 3);
    }

    #[test]
    fn bounded_rpc_handlers_apply_budgets_before_round_trip() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        let records = vec![
            test_record(1, "session", "a.jsonl", 1),
            test_record(2, "session", "a.jsonl", 2),
            test_record(3, "session", "b.jsonl", 3),
        ];
        write_test_index(&paths, &records);
        let config = UserConfig::default();

        let selector = ContextSelector::doc_id(2);
        let RpcPayload::BoundedRecord { record } = rpc_handler_round_trip(
            &paths,
            &config,
            RpcOperation::ReadRecord {
                selector: selector.clone(),
                field: Some(ReadField::Text),
                offset_chars: 1,
                max_chars: 2,
            },
        ) else {
            panic!("unexpected bounded-record response");
        };
        assert_eq!(record.record.text, "ec");
        assert_eq!(record.content.returned_chars, 2);
        assert_eq!(record.content.total_chars, 8);
        assert_eq!(record.content.continuations[0].offset_chars, 3);
        validate_bounded_record(&record, &selector, Some(2)).unwrap();

        let RpcPayload::BoundedContext { context } = rpc_handler_round_trip(
            &paths,
            &config,
            RpcOperation::ReadContext {
                selector: selector.clone(),
                options: ContextOptions {
                    before: 1,
                    after: 0,
                    expand_interactions: false,
                },
                offset: 0,
                max_chars: 3,
            },
        ) else {
            panic!("unexpected bounded-context response");
        };
        assert_eq!(context.order, "anchor_first");
        assert_eq!(context.records.len(), 1);
        assert_eq!(context.records[0].relation, ContextRelation::Anchor);
        assert_eq!(context.records[0].record.text, "rec");
        validate_bounded_context(&context, &selector, 0, Some(3)).unwrap();

        let requests = vec![
            SessionPageRequest {
                session_id: "session".to_string(),
                source_path: "a.jsonl".to_string(),
                offset: 0,
                limit: 1,
            },
            SessionPageRequest {
                session_id: "session".to_string(),
                source_path: "b.jsonl".to_string(),
                offset: 0,
                limit: 1,
            },
        ];
        let RpcPayload::BoundedSessionPages { pages } = rpc_handler_round_trip(
            &paths,
            &config,
            RpcOperation::ReadSessionPages {
                requests: requests.clone(),
                max_chars: 10,
            },
        ) else {
            panic!("unexpected bounded-session response");
        };
        assert_eq!(pages[0].records[0].content.returned_chars, 8);
        assert_eq!(pages[1].records[0].content.returned_chars, 2);
        validate_bounded_session_pages(&pages, &requests, Some(10)).unwrap();

        let RpcPayload::BoundedSessionPages { pages } = rpc_handler_round_trip(
            &paths,
            &config,
            RpcOperation::ReadSessionPages {
                requests: requests.clone(),
                max_chars: 0,
            },
        ) else {
            panic!("unexpected exhausted-session response");
        };
        assert!(pages.iter().all(|page| page.records.is_empty()));
        assert!(pages.iter().all(|page| page.next_offset == Some(0)));
        validate_bounded_session_pages(&pages, &requests, Some(0)).unwrap();
    }

    #[test]
    fn bounded_response_validation_rejects_identity_and_scope_mismatches() {
        let selector = ContextSelector::doc_id(1);
        let record = test_record(1, "session", "source.jsonl", 1);
        let mut budget = ReadBudget::from_remaining(Some(4));
        let mut bounded = apply_record_budget(record, &mut budget, None, 0).unwrap();

        bounded.record_id = "rid1_wrong".to_string();
        assert!(validate_bounded_record(&bounded, &selector, Some(4)).is_err());

        bounded.record_id = canonical_record_id(&bounded.record);
        bounded.record.doc_id = 2;
        assert!(validate_bounded_record(&bounded, &selector, Some(4)).is_err());

        let request = SessionPageRequest {
            session_id: "session".to_string(),
            source_path: "source.jsonl".to_string(),
            offset: 0,
            limit: 1,
        };
        bounded.record.doc_id = 1;
        bounded.record_id = canonical_record_id(&bounded.record);
        bounded.record.session_id = "other".to_string();
        let page = BoundedSessionPage {
            session_id: request.session_id.clone(),
            source_path: request.source_path.clone(),
            cwd: None,
            offset: 0,
            total: 1,
            next_offset: None,
            records: vec![bounded],
        };
        assert!(validate_bounded_session_pages(&[page], &[request], Some(4)).is_err());
    }

    #[test]
    fn session_hydration_limits_are_enforced_before_rpc() {
        let request = SessionPageRequest {
            session_id: "session".to_string(),
            source_path: String::new(),
            offset: 0,
            limit: MAX_SESSION_PAGE_SIZE + 1,
        };
        assert!(validate_session_page_request(&request).is_err());

        let requests = vec![
            SessionPageRequest {
                limit: 1,
                ..request.clone()
            };
            MAX_SESSION_BATCH_SIZE + 1
        ];
        assert!(validate_session_batch(&requests).is_err());
    }

    #[test]
    fn session_hydration_validation_rejects_empty_ids_and_inconsistent_pages() {
        assert!(
            validate_session_page_request(&SessionPageRequest {
                session_id: String::new(),
                source_path: String::new(),
                offset: 0,
                limit: 1,
            })
            .is_err()
        );

        let request = SessionPageRequest {
            session_id: "session".to_string(),
            source_path: String::new(),
            offset: 1,
            limit: 2,
        };
        let records = vec![test_record(1, "session", "source", 1)];

        assert!(
            validate_session_page_context(
                &SessionPageContext {
                    session_id: request.session_id.clone(),
                    source_path: request.source_path.clone(),
                    records: records.clone(),
                    cwd: None,
                    offset: request.offset,
                    total: 4,
                    next_offset: Some(4),
                },
                &request,
            )
            .is_err()
        );

        assert!(
            validate_session_page_context(
                &SessionPageContext {
                    session_id: request.session_id.clone(),
                    source_path: request.source_path.clone(),
                    records,
                    cwd: None,
                    offset: 5,
                    total: 4,
                    next_offset: Some(6),
                },
                &request,
            )
            .is_err()
        );

        let valid = SessionPageContext {
            session_id: request.session_id.clone(),
            source_path: request.source_path.clone(),
            records: vec![test_record(1, "session", "source", 1)],
            cwd: None,
            offset: 1,
            total: 4,
            next_offset: Some(2),
        };
        assert!(validate_session_page_context(&valid, &request).is_ok());
    }

    #[test]
    fn search_intersects_repository_cwd_and_explicit_session_scopes() {
        let _lock = crate::test_support::env_lock();
        let root = TempDir::new().unwrap();
        let paths = Paths::new(Some(root.path().to_path_buf())).unwrap();
        paths.ensure_dirs().unwrap();
        let index = SearchIndex::open_or_create_for_ingest(&paths.index).unwrap();
        let mut writer = index.writer().unwrap();
        let mut analytics =
            crate::analytics::AnalyticsWriter::open(analytics_path(&paths.state)).unwrap();
        let mut scopes = Vec::new();
        for id in 1..=3 {
            let mut record = test_record(id, &format!("s{id}"), &format!("/fixture/{id}.jsonl"), 1);
            record.text = "query readiness".into();
            scopes.push(SessionScopeKey {
                source: record.source,
                session_id: record.session_id.clone(),
                source_path: record.source_path.clone(),
            });
            index.add_record(&mut writer, &record).unwrap();
            analytics.record(&record).unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        index.publish_generation().unwrap();
        analytics.flush().unwrap();
        drop(analytics);
        let db = rusqlite::Connection::open(analytics_path(&paths.state)).unwrap();
        db.execute("update sessions set repo_project = case when session_id = 's2' then 'other' else 'repository' end, cwd = case when session_id = 's3' then '/fixture/elsewhere' else '/fixture/repo' end", []).unwrap();
        let mut spec = search_spec(SearchMode::Lexical);
        spec.project = Some("repository".into());
        spec.project_grouping = Some(ProjectGrouping::Repository);
        spec.cwd = Some("/fixture/repo".into());
        spec.session_scope = Some(scopes.clone());
        let config = UserConfig::default();
        let result = federated_search(
            &paths,
            &config,
            &[LOCAL_MACHINE_ID.into()],
            &spec,
            false,
            &[],
        )
        .unwrap();
        assert_eq!(
            result
                .items
                .iter()
                .map(|hit| hit.record.doc_id)
                .collect::<Vec<_>>(),
            [1]
        );
        assert_eq!(result.items[0].record.project, "repository");
        spec.session_scope = Some(vec![scopes[1].clone(), scopes[2].clone()]);
        assert!(
            federated_search(
                &paths,
                &config,
                &[LOCAL_MACHINE_ID.into()],
                &spec,
                false,
                &[]
            )
            .unwrap()
            .items
            .is_empty()
        );
        spec.session_scope = None;
        spec.min_score = Some(f32::MAX);
        let filtered = federated_search(
            &paths,
            &config,
            &[LOCAL_MACHINE_ID.into()],
            &spec,
            false,
            &[],
        )
        .unwrap();
        assert!(filtered.items.is_empty());
        assert_eq!(
            filtered.candidate_count, 1,
            "thresholding must not hide candidate exhaustion information"
        );
    }

    #[test]
    fn record_filters_enforce_exact_session_scope() {
        let record = test_record(1, "session", "source.jsonl", 1);
        let mut options = search_spec(SearchMode::Semantic).query_options();
        options.session_scope = Some(vec![SessionScopeKey {
            source: record.source,
            session_id: record.session_id.clone(),
            source_path: record.source_path.clone(),
        }]);
        assert!(matches_filters(&record, &options));

        options.session_scope = Some(Vec::new());
        assert!(!matches_filters(&record, &options));

        options.session_scope = Some(vec![SessionScopeKey {
            source: record.source,
            session_id: record.session_id.clone(),
            source_path: "other.jsonl".to_string(),
        }]);
        assert!(!matches_filters(&record, &options));
    }

    #[test]
    fn filtered_vector_search_deepens_past_stale_and_filtered_records() {
        let temp = TempDir::new().unwrap();
        let index_path = temp.path().join("index");
        std::fs::create_dir(&index_path).unwrap();
        let index = SearchIndex::open_or_create_for_ingest(&index_path).unwrap();
        let mut writer = index.writer().unwrap();
        let mut filtered = test_record(2, "session", "source.jsonl", 2);
        filtered.project = "filtered".to_string();
        filtered.tool_name = Some("Read".to_string());
        let mut wanted = test_record(3, "session", "source.jsonl", 3);
        wanted.tool_name = Some("Read".to_string());
        for record in [filtered, wanted] {
            index.add_record(&mut writer, &record).unwrap();
        }
        writer.commit().unwrap();
        drop(writer);

        let query = [1.0, 0.0, 0.0, 0.0];
        let mut vector =
            VectorIndex::open_or_create(&temp.path().join("vectors"), 4, Some("test")).unwrap();
        vector.add(1, &query).unwrap();
        vector.add(2, &[1.0, 0.1, 0.0, 0.0]).unwrap();
        vector.add(3, &[0.0, 1.0, 0.0, 0.0]).unwrap();

        let mut spec = search_spec(SearchMode::Semantic);
        spec.project = Some("memex".to_string());
        spec.roles = vec!["assistant".to_string()];
        spec.tool = Some("Read".to_string());
        spec.session_id = Some("session".to_string());
        spec.session_scope = Some(vec![SessionScopeKey {
            source: SourceKind::Codex,
            session_id: "session".to_string(),
            source_path: "source.jsonl".to_string(),
        }]);
        spec.source = Some(SourceFilter::Codex);
        spec.since = Some(2);
        spec.until = Some(4);
        spec.limit = 1;
        let results =
            search_filtered_records(&vector, &index, &query, 1, &spec.query_options()).unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].1.doc_id, 3);
    }

    #[test]
    fn selection_defaults_to_local_and_enabled_machines() {
        let config = UserConfig {
            machines: vec![machine("mini")],
            ..UserConfig::default()
        };
        assert_eq!(
            selected_machine_ids(&config, &[]).unwrap(),
            vec!["local", "mini"]
        );
    }

    #[test]
    fn usage_session_keys_are_partitioned_by_machine() {
        let spec = UsageSpec {
            source: None,
            project: None,
            project_grouping: ProjectGrouping::Flat,
            session_keys: None,
            machine_session_keys: Some(vec![
                ("local".into(), "codex".into(), "shared".into()),
                ("mini".into(), "claude".into(), "shared".into()),
            ]),
            since_ms: None,
            until_ms: None,
            cost_mode: CostMode::Source,
            include_events: false,
            memo_ttl_ms: 0,
            kind: None,
        };

        let local = usage_spec_for_machine(&spec, "local");
        let mini = usage_spec_for_machine(&spec, "mini");
        let other = usage_spec_for_machine(&spec, "other");

        assert_eq!(
            local.session_keys,
            Some(vec![("codex".into(), "shared".into())])
        );
        assert_eq!(
            mini.session_keys,
            Some(vec![("claude".into(), "shared".into())])
        );
        assert_eq!(other.session_keys, Some(Vec::new()));
        assert!(local.machine_session_keys.is_none());
        assert!(mini.machine_session_keys.is_none());
    }

    #[test]
    fn default_usage_review_filter_does_not_require_indexed_sessions() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        let mut spec = UsageSpec {
            source: None,
            project: None,
            project_grouping: ProjectGrouping::Flat,
            session_keys: None,
            machine_session_keys: None,
            since_ms: None,
            until_ms: None,
            cost_mode: CostMode::Source,
            include_events: false,
            memo_ttl_ms: 0,
            kind: None,
        };
        for kind in [
            None,
            Some(SessionKindFilter::Regular),
            Some(SessionKindFilter::All),
        ] {
            spec.kind = kind;
            let query = usage_query(&paths, &spec).expect("query without analytics database");
            assert!(query.session_keys.is_none());
            assert_eq!(query.include_reviews, kind == Some(SessionKindFilter::All));
        }
        spec.session_keys = Some(vec![("codex".into(), "unindexed".into())]);
        spec.kind = Some(SessionKindFilter::Regular);
        assert_eq!(
            usage_query(&paths, &spec).unwrap().session_keys,
            Some(HashSet::from([("codex".into(), "unindexed".into())]))
        );
    }

    #[test]
    fn usage_query_resolves_origin_filter_against_analytics() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let mut analytics =
            AnalyticsWriter::open(analytics_path(&paths.state)).expect("analytics writer");
        for (session_id, kind) in [("main-ses", None), ("sub-ses", Some("subagent"))] {
            analytics
                .record(&Record {
                    source: SourceKind::Codex,
                    doc_id: 1,
                    ts: 10,
                    project: "memex".to_string(),
                    session_id: session_id.to_string(),
                    turn_id: 1,
                    role: "user".to_string(),
                    text: "hello".to_string(),
                    tool_name: None,
                    tool_input: None,
                    tool_output: None,
                    links: RecordLinks {
                        conversation_kind: kind.map(str::to_string),
                        ..RecordLinks::default()
                    },
                    source_path: format!("{session_id}.jsonl"),
                })
                .expect("record session");
        }
        analytics.flush().expect("flush analytics");

        let spec = |kind: Option<SessionKindFilter>,
                    session_keys: Option<Vec<(String, String)>>| {
            UsageSpec {
                source: None,
                project: None,
                project_grouping: ProjectGrouping::Flat,
                session_keys,
                machine_session_keys: None,
                since_ms: None,
                until_ms: None,
                cost_mode: CostMode::Source,
                include_events: false,
                memo_ttl_ms: 0,
                kind,
            }
        };

        let sub = usage_query(&paths, &spec(Some(SessionKindFilter::Subagent), None))
            .expect("subagent query");
        assert_eq!(
            sub.session_keys,
            Some(HashSet::from([(
                "codex".to_string(),
                "sub-ses".to_string()
            )]))
        );

        let primary = usage_query(&paths, &spec(Some(SessionKindFilter::Primary), None))
            .expect("primary query");
        assert_eq!(
            primary.session_keys,
            Some(HashSet::from([(
                "codex".to_string(),
                "main-ses".to_string()
            )]))
        );

        let all =
            usage_query(&paths, &spec(Some(SessionKindFilter::All), None)).expect("all query");
        assert!(all.session_keys.is_none());

        let none = usage_query(&paths, &spec(None, None)).expect("unfiltered query");
        assert!(none.session_keys.is_none());

        // An explicit text-search filter intersects with the origin filter.
        let both = vec![
            ("codex".to_string(), "main-ses".to_string()),
            ("codex".to_string(), "sub-ses".to_string()),
        ];
        let intersected = usage_query(&paths, &spec(Some(SessionKindFilter::Subagent), Some(both)))
            .expect("intersected query");
        assert_eq!(
            intersected.session_keys,
            Some(HashSet::from([(
                "codex".to_string(),
                "sub-ses".to_string()
            )]))
        );
    }

    #[test]
    fn sessions_rpc_preserves_exact_identity_and_canonical_resume_command() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        std::fs::write(
            paths.root.join("config.toml"),
            "codex_resume_cmd = 'configured-resume {session_id} {source_path_shell}'\n[multi_machine]\ndefault = ['unavailable']\n[[machines]]\nid = 'unavailable'\nssh = 'unavailable'\n",
        )
        .unwrap();
        let config = UserConfig::load(&paths).unwrap();
        let mut analytics = AnalyticsWriter::open(analytics_path(&paths.state)).unwrap();
        for (id, path, ts, source) in [
            ("shared", "/old session.jsonl", 1, SourceKind::Codex),
            ("shared", "/new.jsonl", 2, SourceKind::Codex),
            ("other", "/old session.jsonl", 3, SourceKind::Codex),
            ("shared", "/old session.jsonl", 4, SourceKind::Claude),
        ] {
            let mut record = test_record(ts, id, path, 1);
            record.source = source;
            record.ts = ts;
            analytics.record(&record).unwrap();
        }
        analytics.flush().unwrap();
        for (path, count) in [("/old session.jsonl", 1), ("/absent.jsonl", 0)] {
            let request: crate::cli::SessionsRequest = serde_json::from_value(serde_json::json!({
                "source": "codex", "session_id": "shared", "source_path": path,
                "origin": "all", "limit": 1,
            }))
            .unwrap();
            let encoded = serde_json::to_vec(&RpcOperation::Sessions {
                input: SessionsInput::Request {
                    request: request.clone(),
                },
            })
            .unwrap();
            let decoded: RpcOperation = serde_json::from_slice(&encoded).unwrap();
            let RpcPayload::Sessions { sessions, .. } =
                handle_rpc(&paths, &config, decoded, true).unwrap()
            else {
                panic!("expected sessions metadata");
            };
            assert_eq!(sessions.len(), count);
            let mcp = crate::cli::mcp_sessions(Some(paths.root.clone()), request).unwrap();
            assert_eq!(mcp["results"].as_array().unwrap().len(), count);
            if count == 1 {
                assert_eq!(sessions[0]["source"], "codex");
                assert_eq!(sessions[0]["session_id"], "shared");
                assert_eq!(sessions[0]["source_path"], path);
                assert_eq!(
                    sessions[0]["resume_cmd"],
                    "configured-resume shared '/old session.jsonl'"
                );
                assert_eq!(mcp["results"][0]["resume_cmd"], sessions[0]["resume_cmd"]);
            }
        }
    }

    /// Stands in for a peer's `memex rpc` in tests that federate through a fake `ssh`: serves the
    /// request on stdin from the root in `MEMEX_TEST_PEER_ROOT` and writes the response to
    /// `MEMEX_TEST_PEER_RESPONSE`, apart from the test harness's own output. An ordinary test
    /// run sets neither, and this does nothing.
    #[test]
    fn rpc_peer_child() {
        let (Some(root), Some(response_path)) = (
            std::env::var_os("MEMEX_TEST_PEER_ROOT"),
            std::env::var_os("MEMEX_TEST_PEER_RESPONSE"),
        ) else {
            return;
        };
        let paths = Paths::new(Some(root.into())).unwrap();
        let config = UserConfig::load(&paths).unwrap();
        let request: RpcRequest = serde_json::from_reader(std::io::stdin()).unwrap();
        let response = handle_rpc(&paths, &config, request.request, true).unwrap_or_else(|error| {
            RpcPayload::Error {
                message: error.to_string(),
            }
        });
        let response = RpcResponse {
            protocol: RPC_PROTOCOL,
            response,
        };
        std::fs::write(response_path, serde_json::to_vec(&response).unwrap()).unwrap();
    }

    #[test]
    fn sessions_rpc_matches_the_project_under_the_requested_grouping() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let config = UserConfig::load(&paths).unwrap();
        let mut analytics = AnalyticsWriter::open(analytics_path(&paths.state)).unwrap();
        for (doc_id, session_id, project) in [(1, "worktree", "memex-wt"), (2, "checkout", "memex")]
        {
            let mut record = test_record(doc_id, session_id, &format!("/{session_id}.jsonl"), 1);
            record.project = project.to_string();
            analytics.record(&record).unwrap();
        }
        analytics.flush().unwrap();
        rusqlite::Connection::open(analytics_path(&paths.state))
            .unwrap()
            .execute("UPDATE sessions SET repo_project = 'memex'", [])
            .unwrap();
        let listed = |project: &str, project_grouping: Option<ProjectGrouping>| {
            let spec = SessionListSpec {
                origin: None,
                session_id: None,
                session_ids: Vec::new(),
                source_path: None,
                source: None,
                profile: None,
                project: Some(project.to_string()),
                project_grouping,
                cwd: None,
                since_ms: None,
                limit: 10,
                tags: Vec::new(),
            };
            let RpcPayload::Sessions { sessions, .. } = rpc_handler_round_trip(
                &paths,
                &config,
                RpcOperation::Sessions {
                    input: SessionsInput::Spec { spec },
                },
            ) else {
                panic!("expected sessions");
            };
            sessions
                .iter()
                .map(|session| session["session_id"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        };

        assert_eq!(listed("memex", None), ["checkout", "worktree"]);
        assert_eq!(
            listed("memex", Some(ProjectGrouping::Repository)),
            ["checkout", "worktree"]
        );
        assert_eq!(listed("memex", Some(ProjectGrouping::Flat)), ["checkout"]);
        assert_eq!(
            listed("memex-wt", Some(ProjectGrouping::Flat)),
            ["worktree"]
        );
        assert!(listed("memex-wt", None).is_empty());
    }

    #[test]
    fn session_count_rpc_counts_exact_identities_with_filters_and_missing_metadata() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let config = UserConfig::load(&paths).unwrap();
        let mut records = Vec::new();
        for (doc, source, path, kind, project) in [
            (1, SourceKind::Codex, "a.jsonl", None, "memex"),
            (2, SourceKind::Codex, "b.jsonl", Some("subagent"), "memex"),
            (3, SourceKind::Claude, "a.jsonl", None, "memex"),
            (
                4,
                SourceKind::Codex,
                "review.jsonl",
                Some("guardian_review"),
                "memex",
            ),
            (5, SourceKind::Codex, "other.jsonl", None, "other"),
        ] {
            let mut record = test_record(doc, "shared", path, 1);
            record.source = source;
            record.project = project.into();
            record.text = "needle".into();
            record.ts = 1_700_000_000_000 + doc * 1000;
            record.links.conversation_kind = kind.map(str::to_string);
            records.push(record);
        }
        let mut duplicate = records[0].clone();
        duplicate.doc_id = 6;
        records.push(duplicate);
        let mut analytics = AnalyticsWriter::open(analytics_path(&paths.state)).unwrap();
        for record in &records {
            analytics.record(record).unwrap();
        }
        analytics.flush().unwrap();
        // Listing groups by repository metadata; lexical search uses indexed project.
        rusqlite::Connection::open(analytics_path(&paths.state))
            .unwrap()
            .execute("UPDATE sessions SET repo_project = project", [])
            .unwrap();
        write_test_index(&paths, &records);
        let count = |filters: serde_json::Value, query: Option<&str>| {
            let request = serde_json::from_value(filters).unwrap();
            let encoded = serde_json::to_vec(&RpcOperation::SessionCount {
                request,
                query: query.map(str::to_string),
            })
            .unwrap();
            let decoded = serde_json::from_slice(&encoded).unwrap();
            let RpcPayload::SessionCount { count } =
                handle_rpc(&paths, &config, decoded, true).unwrap()
            else {
                panic!("expected count");
            };
            count.total
        };
        for query in [None, Some("needle")] {
            for (origin, expected) in [
                ("all", 5),
                ("regular", 4),
                ("interactive", 3),
                ("subagent", 1),
            ] {
                assert_eq!(
                    count(serde_json::json!({"origin": origin, "limit": 1}), query),
                    Some(expected)
                );
            }
            assert_eq!(
                count(
                    serde_json::json!({"source": "codex", "project": "memex"}),
                    query
                ),
                Some(2)
            );
            assert_eq!(
                count(
                    serde_json::json!({"source": "claude", "session_id": "shared", "source_path": "a.jsonl"}),
                    query
                ),
                Some(1)
            );
            assert_eq!(
                count(
                    serde_json::json!({"since": "1700000003000", "origin": "all"}),
                    query
                ),
                Some(3)
            );
            assert_eq!(
                count(serde_json::json!({"source_path": "missing"}), query),
                Some(0)
            );
        }
        assert_eq!(count(serde_json::json!({}), Some("absent")), Some(0));
        let mut missing = test_record(7, "uncached", "uncached.jsonl", 1);
        missing.text = "needle".into();
        records.push(missing);
        write_test_index(&paths, &records);
        assert_eq!(count(serde_json::json!({}), Some("needle")), None);
        assert_eq!(
            count(serde_json::json!({"origin": "all"}), Some("needle")),
            Some(6)
        );
    }

    #[test]
    fn session_activity_rpc_reads_complete_analytics_history() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let mut analytics =
            AnalyticsWriter::open(analytics_path(&paths.state)).expect("analytics writer");
        for (session_id, ts) in [("old", 10), ("new", 20), ("review", 30)] {
            analytics
                .record(&Record {
                    source: SourceKind::Codex,
                    doc_id: ts,
                    ts,
                    project: "memex".to_string(),
                    session_id: session_id.to_string(),
                    turn_id: 1,
                    role: "user".to_string(),
                    text: "hello".to_string(),
                    tool_name: None,
                    tool_input: None,
                    tool_output: None,
                    links: RecordLinks {
                        conversation_kind: (session_id == "review")
                            .then(|| "guardian_review".into()),
                        ..RecordLinks::default()
                    },
                    source_path: format!("{session_id}.jsonl"),
                })
                .expect("record session");
        }
        analytics.flush().expect("flush analytics");

        let points = session_activity_local(
            &paths,
            &SessionActivitySpec {
                source: Some(SourceFilter::Codex),
                project: Some("memex".to_string()),
                project_grouping: ProjectGrouping::Flat,
                since_ms: None,
                until_ms: None,
                kind: None,
            },
        )
        .expect("session activity");

        assert_eq!(points.len(), 2);
        assert_eq!(points[0].timestamp_ms, 10);
        assert_eq!(points[1].timestamp_ms, 20);
        let all = session_activity_local(
            &paths,
            &SessionActivitySpec {
                source: Some(SourceFilter::Codex),
                project: None,
                project_grouping: ProjectGrouping::Flat,
                since_ms: None,
                until_ms: None,
                kind: Some(SessionKindFilter::All),
            },
        )
        .unwrap();
        assert_eq!(all.len(), 3);
    }

    #[test]
    fn session_feed_keeps_successes_and_machine_provenance() {
        let session = |id: &str, last_at: u64| SessionListing {
            resume_cmd: None,
            resume_cwd: None,
            session: SessionDetailRow {
                label: None,
                conversation_kind: None,
                source: SourceKind::Codex,
                session_id: id.to_string(),
                source_path: format!("{id}.jsonl"),
                project: "memex".to_string(),
                repo_project: None,
                cwd: None,
                git_root: None,
                started_at: last_at.saturating_sub(1),
                last_at,
                message_count: 1,
                profile: None,
                parent_session_id: None,
                assigned_project: None,
                tags: Vec::new(),
            },
        };
        let result = merge_sessions(
            vec![
                ("local".to_string(), vec![session("older", 10)]),
                ("mini".to_string(), vec![session("newer", 20)]),
            ],
            vec![("offline".to_string(), "unavailable".to_string())],
            1,
            None,
        );

        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].machine, "mini");
        assert_eq!(result.items[0].session.session_id, "newer");
        assert_eq!(result.candidate_count, 2);
        assert_eq!(result.failures[0].0, "offline");
    }

    #[test]
    fn session_feed_filters_profiles_of_older_machines_before_the_limit() {
        let session = |id: &str, profile: &str, last_at: u64, reported: bool| SessionListing {
            resume_cmd: None,
            resume_cwd: None,
            session: SessionDetailRow {
                label: None,
                conversation_kind: None,
                source: SourceKind::Claude,
                session_id: id.to_string(),
                source_path: format!("/home/u/.claude-profiles/{profile}/projects/-p/{id}.jsonl"),
                project: "memex".to_string(),
                repo_project: None,
                cwd: None,
                git_root: None,
                started_at: last_at,
                last_at,
                message_count: 1,
                profile: reported.then(|| profile.to_string()),
                parent_session_id: None,
                assigned_project: None,
                tags: Vec::new(),
            },
        };
        // An older peer ignores the filter and reports no profile; its newer rows must not
        // crowd out matching local rows.
        let result = merge_sessions(
            vec![
                (
                    "local".to_string(),
                    vec![session("local-work", "work", 1, true)],
                ),
                (
                    "old-peer".to_string(),
                    vec![
                        session("peer-personal", "personal", 3, false),
                        session("peer-work", "work", 2, false),
                    ],
                ),
            ],
            Vec::new(),
            2,
            Some("work"),
        );

        let ids = result
            .items
            .iter()
            .map(|item| {
                (
                    item.session.session_id.as_str(),
                    item.session.profile.as_deref(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            ids,
            [("peer-work", Some("work")), ("local-work", Some("work"))]
        );
    }

    #[test]
    fn home_activity_rpc_round_trips_filtered_complete_history() {
        let tmp = TempDir::new().unwrap();
        let paths = Paths::new(Some(tmp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let mut writer = AnalyticsWriter::open(analytics_path(&paths.state)).unwrap();
        for id in 1..=240 {
            let mut row = test_record(id, &format!("session-{id}"), &format!("/{id}.jsonl"), 1);
            row.source = SourceKind::Codex;
            row.project = if id % 2 == 0 { "memex" } else { "other" }.into();
            writer.record(&row).unwrap();
        }
        writer.flush().unwrap();
        drop(writer);
        let response = rpc_handler_round_trip(
            &paths,
            &UserConfig::default(),
            RpcOperation::HomeActivity {
                request: crate::web::ActivityRequest {
                    metric: crate::web::ActivityMetric::Sessions,
                    query: String::new(),
                    source: Some(SourceFilter::Codex),
                    project: Some("memex".into()),
                    days: 30,
                    range: Some(crate::web::TimeRange::All),
                    origin: SessionKindFilter::Regular,
                },
                now: 2_000_000_000_000,
            },
        );
        let RpcPayload::HomeActivity { activity } = response else {
            panic!("expected home activity");
        };
        let json = serde_json::to_value(activity).unwrap();
        let total = json["points"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["value"].as_u64().unwrap())
            .sum::<u64>();
        assert_eq!(total, 120);
        assert_eq!(json["partial"], false);
    }

    #[test]
    fn explicit_defaults_are_respected() {
        let config = UserConfig {
            multi_machine: MultiMachineConfig {
                default: vec!["mini".to_string()],
                ..MultiMachineConfig::default()
            },
            machines: vec![machine("mini")],
            ..UserConfig::default()
        };
        assert_eq!(selected_machine_ids(&config, &[]).unwrap(), vec!["mini"]);
    }

    #[test]
    fn unsafe_ssh_targets_are_rejected() {
        let mut machine = machine("mini");
        machine.control.as_mut().unwrap().host = "-oProxyCommand=oops".to_string();
        assert!(validate_machine(&machine).is_err());
    }

    #[test]
    fn usage_reports_merge_and_keep_machine_provenance() {
        let report = |tokens, source: &str| UsageReportWire {
            authority: "local".to_string(),
            events: 1,
            total_tokens: tokens,
            credits: None,
            unavailable_token_events: 0,
            unknown_model_events: 0,
            conservative_events: 0,
            cost_mode: CostMode::Auto,
            price_catalog: "test".to_string(),
            known_cost_usd: 0.5,
            priced_events: 1,
            unpriced_events: 0,
            cache_waste: CacheWaste::default(),
            by_source: vec![UsageSummary {
                source: source.to_string(),
                events: 1,
                total_tokens: tokens,
                ..UsageSummary::default()
            }],
            details: Vec::new(),
            warnings: Vec::new(),
            failures: Vec::new(),
        };

        let merged = merge_usage_reports(
            vec![
                ("local".to_string(), report(10, "codex")),
                ("mini".to_string(), report(20, "claude")),
            ],
            Vec::new(),
            CostMode::Auto,
        );

        assert_eq!(merged.events, 2);
        assert_eq!(merged.total_tokens, 30);
        assert_eq!(merged.by_source[0].source, "local/codex");
        assert_eq!(merged.by_source[1].source, "mini/claude");
        let mut credit_report = report(0, "kiro");
        credit_report.credits = Some(0.75);
        credit_report.unavailable_token_events = 1;
        credit_report.known_cost_usd = 0.0;
        credit_report.priced_events = 0;
        credit_report.by_source[0].credits = Some(0.75);
        credit_report.by_source[0].unavailable_token_events = 1;
        let merged = merge_usage_reports(
            vec![("local".into(), credit_report)],
            Vec::new(),
            CostMode::Auto,
        );
        assert_eq!(merged.credits, Some(0.75));
        assert_eq!(merged.unavailable_token_events, 1);
        assert_eq!(merged.total_tokens, 0);
        assert_eq!(merged.by_source[0].credits, Some(0.75));
    }

    fn append_claude_line(path: &std::path::Path, text: &str) {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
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

    fn page_texts(paths: &Paths, config: &UserConfig, request: &SessionPageRequest) -> Vec<String> {
        let RpcPayload::SessionPage { context } = rpc_handler_round_trip(
            paths,
            config,
            RpcOperation::SessionPage {
                request: request.clone(),
            },
        ) else {
            panic!("expected a session page");
        };
        let mut texts: Vec<_> = context.records.into_iter().map(|r| r.text).collect();
        texts.sort();
        texts
    }

    #[test]
    fn session_pages_read_what_a_live_transcript_appended_within_the_scan_ttl() {
        let _guard = crate::test_support::env_lock();
        let temp = TempDir::new().unwrap();
        let home = temp.path().join("home");
        let claude = temp.path().join("projects");
        let transcript = claude.join("project").join("session.jsonl");
        std::fs::create_dir_all(transcript.parent().unwrap()).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        let elsewhere = |name: &str| temp.path().join(name).to_string_lossy().into_owned();
        let (codex, opencode, openclaw, copilot, grok, jcode, muse) = (
            elsewhere("codex"),
            elsewhere("opencode"),
            elsewhere("openclaw"),
            elsewhere("copilot"),
            elsewhere("grok"),
            elsewhere("jcode"),
            elsewhere("muse"),
        );
        let _env = crate::test_support::EnvVarGuard::set(&[
            ("HOME", Some(home.to_str().unwrap())),
            ("CLAUDE_CONFIG_DIR", Some(claude.to_str().unwrap())),
            ("CODEX_HOME", Some(&codex)),
            ("OPENCODE_DATA_DIR", Some(&opencode)),
            ("PI_CODING_AGENT_DIR", None),
            ("PI_CODING_AGENT_SESSION_DIR", None),
            ("PI_CONFIG_DIR", None),
            ("OMP_PROFILE", None),
            ("PI_PROFILE", None),
            ("OPENCLAW_STATE_DIR", Some(&openclaw)),
            ("CLAWDBOT_STATE_DIR", None),
            ("COPILOT_HOME", Some(&copilot)),
            ("GROK_HOME", Some(&grok)),
            ("JCODE_HOME", Some(&jcode)),
            ("MUSE_HOME", Some(&muse)),
            ("XDG_DATA_HOME", None),
        ]);
        append_claude_line(&transcript, "first");
        let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
        let config = UserConfig::default();
        rpc_handler_round_trip(&paths, &config, RpcOperation::Index);
        let mut record = None;
        SearchIndex::open_or_create(&paths.index)
            .unwrap()
            .for_each_record(|indexed| {
                record = Some(indexed);
                Ok(())
            })
            .unwrap();
        let record = record.expect("the walk indexed the transcript");
        let request = SessionPageRequest {
            session_id: record.session_id,
            source_path: record.source_path,
            offset: 0,
            limit: 10,
        };

        append_claude_line(&transcript, "second");
        assert_eq!(page_texts(&paths, &config, &request), ["first", "second"]);

        append_claude_line(&transcript, "third");
        let unrefreshed = UserConfig {
            index_freshness: Some("none".to_string()),
            ..UserConfig::default()
        };
        assert_eq!(
            page_texts(&paths, &unrefreshed, &request),
            ["first", "second"]
        );
    }

    #[test]
    fn bounded_search_reads_the_index_as_it_stands_while_an_ingest_holds_the_lease() {
        let _lock = crate::test_support::env_lock();
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(temp.path().join("memex"))).unwrap();
        paths.ensure_dirs().unwrap();
        let _held = IngestLease::acquire(&paths, "slow refresh", Duration::ZERO).unwrap();
        let bounded = UserConfig {
            index_freshness: Some("bounded".to_string()),
            ..UserConfig::default()
        };

        assert!(ensure_local_index_within(&paths, &bounded, Duration::ZERO).is_err());
        let started = std::time::Instant::now();
        ensure_local_index(&paths, &bounded).expect("bounded search proceeds without a refresh");
        assert!(started.elapsed() < INGEST_LEASE_TIMEOUT / 2);
    }

    /// The platform temporary directory can be too long for a control socket (macOS
    /// `/var/folders/...`), so these fixtures live directly under `/tmp`.
    #[cfg(unix)]
    fn short_temp_root() -> TempDir {
        tempfile::Builder::new().tempdir_in("/tmp").unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn ssh_connection_options_share_a_private_control_socket_and_bound_connect() {
        use std::os::unix::fs::PermissionsExt;
        let root = short_temp_root();
        let state = root.path().join("state");
        let control_dir = state.join("ssh");
        let control_path = format!("ControlPath={}/%C", control_dir.to_str().unwrap());
        let shared = [
            "-o",
            "ControlMaster=auto",
            "-o",
            control_path.as_str(),
            "-o",
            "ControlPersist=300",
            "-o",
            "ServerAliveInterval=5",
            "-o",
            "ServerAliveCountMax=2",
        ];

        let options = ssh_connection_options(&state, Duration::from_secs(10));
        assert_eq!(options[..shared.len()], shared);
        assert_eq!(options[shared.len()..], ["-o", "ConnectTimeout=5"]);
        let metadata = std::fs::symlink_metadata(&control_dir).unwrap();
        assert!(metadata.is_dir());
        assert_eq!(metadata.permissions().mode() & 0o777, 0o700);

        // A shorter request timeout bounds the connect phase too, but never below a second.
        for (timeout, expected) in [
            (Duration::from_secs(2), "ConnectTimeout=2"),
            (Duration::from_millis(300), "ConnectTimeout=1"),
        ] {
            let options = ssh_connection_options(&state, timeout);
            assert_eq!(options[..shared.len()], shared);
            assert_eq!(options[shared.len()..], ["-o", expected]);
        }
    }

    #[cfg(not(unix))]
    #[test]
    fn ssh_connection_options_only_bound_connect_without_unix_sockets() {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("state");
        assert_eq!(
            ssh_connection_options(&state, Duration::from_secs(10)),
            ["-o", "ConnectTimeout=5"]
        );
        assert!(!state.exists());
    }

    #[cfg(unix)]
    #[test]
    fn ssh_control_options_are_omitted_when_the_bound_socket_name_would_not_fit() {
        let root = short_temp_root();
        // While creating a master, ssh binds `<dir>/<%C hash>.<16 random characters>`.
        let socket_name = format!("{}.{}", "0".repeat(40), "r".repeat(16));
        let longest_dir = UNIX_SOCKET_PATH_CAPACITY - 1 - "/".len() - socket_name.len();
        let base = root.path().to_str().unwrap().len();
        let padding = longest_dir - base - "/".len() - "/ssh".len();
        let fits = root.path().join("f".repeat(padding));
        let too_long = root.path().join("t".repeat(padding + 1));
        assert_eq!(fits.join("ssh").to_str().unwrap().len(), longest_dir);

        let options = ssh_connection_options(&fits, Duration::from_secs(10));
        assert!(
            options.contains(&"ControlMaster=auto".to_string())
                && options.contains(&"ServerAliveInterval=5".to_string()),
            "{options:?}"
        );
        // The kernel accepts the longest name ssh will bind in an accepted directory ...
        std::os::unix::net::UnixListener::bind(fits.join("ssh").join(&socket_name)).unwrap();

        assert_eq!(
            ssh_connection_options(&too_long, Duration::from_secs(10)),
            ["-o", "ConnectTimeout=5"]
        );
        assert!(!too_long.join("ssh").exists());
        // ... and rejects it one byte later, where the options are omitted.
        std::fs::create_dir_all(too_long.join("ssh")).unwrap();
        assert!(
            std::os::unix::net::UnixListener::bind(too_long.join("ssh").join(&socket_name))
                .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn ssh_control_options_are_omitted_when_the_directory_is_unusable() {
        use std::os::unix::fs::PermissionsExt;
        let root = short_temp_root();
        let timeout = Duration::from_secs(10);
        let connect_only = ["-o", "ConnectTimeout=5"];

        let shared = root.path().join("shared");
        std::fs::create_dir_all(shared.join("ssh")).unwrap();
        std::fs::set_permissions(shared.join("ssh"), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        assert_eq!(ssh_connection_options(&shared, timeout), connect_only);

        let elsewhere = root.path().join("elsewhere");
        std::fs::create_dir(&elsewhere).unwrap();
        std::fs::set_permissions(&elsewhere, std::fs::Permissions::from_mode(0o700)).unwrap();
        let linked = root.path().join("linked");
        std::fs::create_dir(&linked).unwrap();
        std::os::unix::fs::symlink(&elsewhere, linked.join("ssh")).unwrap();
        assert_eq!(ssh_connection_options(&linked, timeout), connect_only);

        let file = root.path().join("file");
        std::fs::write(&file, "").unwrap();
        assert_eq!(ssh_connection_options(&file, timeout), connect_only);

        // ssh would split, percent-expand, or environment-expand these paths.
        for name in ["with space", "percent%d", "dollar${HOME}"] {
            let state = root.path().join(name);
            assert_eq!(ssh_connection_options(&state, timeout), connect_only);
            assert!(!state.exists());
        }
    }
}
