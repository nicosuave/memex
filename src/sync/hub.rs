//! Running Memex Sync Hub (`memex sync serve`): one lightweight process holding a single
//! unified Tantivy search index, SQLite session/token catalog + append-only `record_log`, and
//! content-addressed zstd chunk/blob store — with optional S3/`file://` backup mirroring.
//!
//! Hundreds of ephemeral sandboxes push append-only byte/record deltas directly to this process
//! and search one global corpus in < 15 ms with per-sandbox revocable bearer tokens; persistent
//! workstations can additionally pull `GET /v1/records?since=<seq>` for offline search.

use super::cas::CasSegmentEntry;
use super::manifest::{ArchivedFile, ArchivedSession};
use super::meta::{
    MetadataSyncPayload, SessionMetaBundle, SyncedArtifact, SyncedProjectOverride,
    SyncedSessionTag, UsageRollupRow, merge_session_meta,
};
use super::store::RemoteStore;
use super::tokens::{
    CreatedToken, TokenRecord, TokenRole, authenticate_token_with_touch, count_active_tokens,
    create_token, init_tokens_table, list_tokens, revoke_token,
};
use super::vectors::VectorShardRef;
use crate::analytics::{AnalyticsStore, AnalyticsWriter, analytics_path};
use crate::config::{Paths, UserConfig};
use crate::index::{QueryOptions, SearchIndex, SessionScopeKey};
use crate::lease::IngestLease;
use crate::session_meta::session_meta_path;
use crate::types::{Record, SourceFilter, SourceKind};
use anyhow::{Context, Result, anyhow, bail};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use subtle::ConstantTimeEq;

/// Maximum HTTP request body size accepted by the hub (256 MiB for large compressed pushes/blobs).
const MAX_HUB_BODY_BYTES: usize = 256 * 1024 * 1024;
/// Grace window protecting in-flight blob uploads from concurrent orphan sweeps (15 minutes).
const ORPHAN_UPLOAD_GRACE_MS: i64 = 15 * 60 * 1000;
pub(crate) const HUB_PATH_PREFIX: &str = "hub://";

/// Shared wire types exchanged between `HubClient` and `memex sync serve`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubHealth {
    pub ok: bool,
    #[serde(default)]
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_epoch: Option<String>,
    pub machines: usize,
    pub sessions: usize,
    pub auth_enabled: bool,
    #[serde(default)]
    pub record_log_seq: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cas_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cas_segments: Option<usize>,
}

/// Request payload for `POST /v1/cloud/push` (Cloudflare Worker + SQLite DO + R2 protocol).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloudPushRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memex_version: Option<String>,
    pub machine_id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default)]
    pub ephemeral: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_incarnation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    pub sessions: Vec<ArchivedSession>,
    #[serde(default)]
    pub session_records: Vec<HubSessionRecords>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<MetadataSyncPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment: Option<CasSegmentEntry>,
    #[serde(default)]
    pub rewritten_scopes: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_shard: Option<VectorShardRef>,
}

fn default_true() -> bool {
    true
}

/// Authoritative publisher state returned by `GET /v1/push/state`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PushStateResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_epoch: Option<String>,
    pub exists: bool,
    /// `true` when this machine previously existed and was pruned (tombstoned); re-creating it
    /// requires passing the tombstone's `incarnation` and `revision` as preconditions.
    #[serde(default)]
    pub deleted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<String>,
    #[serde(default)]
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op_applied: Option<HubPushResponse>,
    #[serde(default = "default_true")]
    pub projections_caught_up: bool,
}

/// Request payload for `POST /v1/cloud/compact/commit`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloudCompactCommitRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_fingerprint: Option<String>,
    pub peer_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged_segment: Option<CasSegmentEntry>,
    #[serde(default)]
    pub allow_empty_merge: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gc_grace_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CloudCompactCommitResponse {
    pub peers_merged: usize,
    pub retired_segments_deleted: usize,
    pub retired_objects_deleted: usize,
    #[serde(default)]
    pub generation: Option<u64>,
    #[serde(default)]
    pub segments_after: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlobCheckRequest {
    pub sha256s: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlobCheckResponse {
    pub missing: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubPushRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op_id: Option<String>,
    pub machine_id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default)]
    pub ephemeral: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_incarnation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    pub sessions: Vec<ArchivedSession>,
    /// Parsed records keyed by `(source, session_id)` for sessions whose record revision changed.
    #[serde(default)]
    pub session_records: Vec<HubSessionRecords>,
    /// Optional SQLite metadata bundle (`session-metadata.sqlite` tags/project overrides,
    /// `usage-cache.sqlite3` rollups, memory snapshots, and dream generations).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<MetadataSyncPayload>,
    /// Optional content-addressed vector shard uploaded via `PUT /v1/vectors/shards/{sha}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_shard: Option<VectorShardRef>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HubMetadataResponse {
    pub session_meta: SessionMetaBundle,
    pub usage_rollups: Vec<UsageRollupRow>,
    pub memories: Vec<(String, SyncedArtifact)>,
    pub dreams: Vec<(String, SyncedArtifact)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubSessionRecords {
    pub source: String,
    pub session_id: String,
    pub fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// When `true`, `records` contains only newly appended turns since the last push; the hub
    /// appends them to Tantivy + Analytics + `record_log` without deleting prior docs.
    #[serde(default)]
    pub incremental: bool,
    pub records: Vec<Record>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubPushResponse {
    pub machine_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<String>,
    #[serde(default)]
    pub revision: u64,
    pub sessions_total: usize,
    pub sessions_indexed: usize,
    pub records_indexed: usize,
    pub sessions_unchanged: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteSearchHit {
    pub machine_id: String,
    pub machine_label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub score: f32,
    pub record: Record,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachineSearchSummary {
    pub machine_id: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub hits: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteSearchReport {
    pub hits: Vec<RemoteSearchHit>,
    pub machines: Vec<MachineSearchSummary>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteSessionEntry {
    pub machine_id: String,
    pub machine_label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub ephemeral: bool,
    pub source: String,
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    pub started_at: u64,
    pub last_at: u64,
    pub message_count: u64,
    pub files: usize,
    pub raw_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachineRow {
    pub machine_id: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub ephemeral: bool,
    pub updated_ms: i64,
    pub sessions: usize,
    pub raw_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupRow {
    pub group: String,
    pub machines: usize,
    pub sessions: usize,
    pub raw_bytes: u64,
    pub newest_updated_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachinesReport {
    pub machines: Vec<MachineRow>,
    pub ephemeral_groups: Vec<GroupRow>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PruneReport {
    pub dry_run: bool,
    pub machines_deleted: Vec<String>,
    pub objects_deleted: usize,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct HubRecordLogQuery {
    #[serde(default)]
    pub since: i64,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub exclude_machine: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubRecordLogEntry {
    pub seq: i64,
    pub machine_id: String,
    pub source: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default)]
    pub incremental: bool,
    #[serde(default)]
    pub deleted: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous_paths: Vec<String>,
    pub records: Vec<Record>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubRecordLogResponse {
    pub entries: Vec<HubRecordLogEntry>,
    pub next_seq: i64,
    pub has_more: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_epoch: Option<String>,
    /// Authoritative highest durable `record_log.seq` on this server; if `head_seq < replica_cursor`,
    /// the hub was restored from an older backup with the same `server_epoch` and replicas reset cleanly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_seq: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubSearchRequest {
    pub query: String,
    #[serde(default)]
    pub machines: Vec<String>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub roles: Vec<String>,
    #[serde(default)]
    pub tool: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub source: Option<SourceFilter>,
    #[serde(default)]
    pub since: Option<u64>,
    #[serde(default)]
    pub until: Option<u64>,
    #[serde(default = "default_limit")]
    pub limit: usize,
}

fn default_limit() -> usize {
    20
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct HubSessionsQuery {
    #[serde(default)]
    pub machine: Option<String>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct HubMachinesQuery {
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub expand: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubSessionMatch {
    pub machine_id: String,
    pub machine_label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub session: ArchivedSession,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HubPruneRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op_id: Option<String>,
    #[serde(default)]
    pub machine: Option<String>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub older_than_days: Option<u64>,
    #[serde(default)]
    pub ephemeral_only: bool,
    #[serde(default)]
    pub sweep_orphans: bool,
    #[serde(default)]
    pub force_sweep: bool,
    #[serde(default)]
    pub dry_run: bool,
}

pub fn hub_dir(paths: &Paths) -> PathBuf {
    paths.root.join("sync").join("hub")
}

pub fn hub_db_path(paths: &Paths) -> PathBuf {
    hub_dir(paths).join("hub.sqlite")
}

pub fn open_hub_db(paths: &Paths) -> Result<Connection> {
    let dir = hub_dir(paths);
    fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    let db_path = hub_db_path(paths);
    let mut conn =
        Connection::open(&db_path).with_context(|| format!("open {}", db_path.display()))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.busy_timeout(std::time::Duration::from_secs(10))?;
    init_hub_schema(&mut conn)?;
    Ok(conn)
}

/// Open ONLY the token table in `hub.sqlite` without running catalog table migrations.
/// Used by `Hub::open_catalog_only` so a newer CLI running `memex sync token list|create|revoke`
/// never mutates catalog table schemas out from under an older running Hub process!
fn open_hub_db_tokens_only(paths: &Paths) -> Result<Connection> {
    let dir = hub_dir(paths);
    fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    let db_path = hub_db_path(paths);
    let conn = Connection::open(&db_path).with_context(|| format!("open {}", db_path.display()))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.busy_timeout(std::time::Duration::from_secs(10))?;
    init_tokens_table(&conn)?;
    Ok(conn)
}

fn init_hub_schema(conn: &mut Connection) -> Result<()> {
    init_tokens_table(conn)?;
    // Run clean-slate schema creation inside ONE `IMMEDIATE` SQLite transaction.
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS hub_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS machines (
            machine_id TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            group_name TEXT,
            ephemeral INTEGER NOT NULL DEFAULT 0,
            incarnation TEXT NOT NULL DEFAULT '',
            revision INTEGER NOT NULL DEFAULT 0,
            deleted INTEGER NOT NULL DEFAULT 0,
            deleted_at_ms INTEGER,
            updated_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS sessions (
            machine_id TEXT NOT NULL,
            source TEXT NOT NULL,
            session_id TEXT NOT NULL,
            title TEXT,
            project TEXT,
            cwd TEXT,
            conversation_kind TEXT,
            parent_session_id TEXT,
            started_at INTEGER NOT NULL DEFAULT 0,
            last_at INTEGER NOT NULL DEFAULT 0,
            message_count INTEGER NOT NULL DEFAULT 0,
            raw_bytes INTEGER NOT NULL DEFAULT 0,
            files_json TEXT NOT NULL,
            record_fingerprint TEXT,
            indexed_paths_json TEXT NOT NULL DEFAULT '[]',
            PRIMARY KEY (machine_id, source, session_id)
        );
        CREATE INDEX IF NOT EXISTS idx_sessions_last_at ON sessions(last_at DESC);
        CREATE INDEX IF NOT EXISTS idx_sessions_sid ON sessions(session_id);
        CREATE TABLE IF NOT EXISTS record_log (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT NOT NULL,
            source TEXT NOT NULL,
            session_id TEXT NOT NULL,
            cwd TEXT,
            incremental INTEGER NOT NULL DEFAULT 0,
            deleted INTEGER NOT NULL DEFAULT 0,
            previous_paths_json TEXT NOT NULL DEFAULT '[]',
            records_zst BLOB NOT NULL,
            created_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_record_log_machine ON record_log(machine_id);
        CREATE TABLE IF NOT EXISTS session_projects (
            machine_id TEXT NOT NULL DEFAULT '',
            source TEXT NOT NULL,
            session_id TEXT NOT NULL,
            project TEXT NOT NULL,
            updated_at INTEGER NOT NULL,
            deleted INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (machine_id, source, session_id)
        );
        CREATE TABLE IF NOT EXISTS session_tags (
            machine_id TEXT NOT NULL DEFAULT '',
            source TEXT NOT NULL,
            session_id TEXT NOT NULL,
            tag TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            deleted INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (machine_id, source, session_id, tag)
        );
        CREATE TABLE IF NOT EXISTS usage_rollups (
            machine_id TEXT NOT NULL,
            source TEXT NOT NULL,
            session_id TEXT NOT NULL,
            model TEXT NOT NULL,
            provider TEXT NOT NULL,
            first_ts_ms INTEGER NOT NULL,
            last_ts_ms INTEGER NOT NULL,
            event_count INTEGER NOT NULL,
            raw_input INTEGER NOT NULL,
            uncached_input INTEGER NOT NULL,
            cache_read INTEGER NOT NULL,
            cache_write INTEGER NOT NULL,
            output INTEGER NOT NULL,
            reasoning INTEGER NOT NULL,
            cost_usd REAL NOT NULL,
            PRIMARY KEY (machine_id, source, session_id, model, provider)
        );
        CREATE TABLE IF NOT EXISTS artifacts (
            machine_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            updated_ms INTEGER NOT NULL,
            json TEXT NOT NULL,
            PRIMARY KEY (machine_id, kind)
        );
        CREATE TABLE IF NOT EXISTS applied_ops (
            op_kind TEXT NOT NULL DEFAULT 'push',
            op_id TEXT NOT NULL,
            machine_id TEXT,
            response_json TEXT NOT NULL,
            created_ms INTEGER NOT NULL,
            PRIMARY KEY (op_kind, op_id)
        );
        CREATE TABLE IF NOT EXISTS blob_reservations (
            sha256 TEXT PRIMARY KEY,
            expires_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS vector_shards (
            shard_sha TEXT PRIMARY KEY,
            model TEXT NOT NULL,
            dimensions INTEGER NOT NULL,
            r2_key TEXT NOT NULL,
            vector_count INTEGER NOT NULL,
            created_ms INTEGER NOT NULL
        );",
    )?;

    let epoch = format!("ep_{}", uuid::Uuid::new_v4().simple());
    tx.execute(
        "INSERT OR IGNORE INTO hub_meta(key, value) VALUES ('server_epoch', ?1)",
        params![epoch],
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO hub_meta(key, value) VALUES ('tantivy_applied_seq', '0')",
        [],
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO hub_meta(key, value) VALUES ('analytics_applied_seq', '0')",
        [],
    )?;
    tx.commit()?;
    Ok(())
}

/// Core stateful hub engine shared across Axum handlers and CLI token management.
#[derive(Clone)]
pub struct Hub {
    inner: Arc<HubInner>,
    /// Held outside `HubInner` (never referenced by the worker thread!) so dropping all `Hub`
    /// handles closes the channel and exits the background writer thread cleanly without an
    /// `Arc` reference cycle. Shared via `Arc<Mutex<Option<_>>>` so `shutdown_and_drain()` can
    /// close admission across every clone before joining the worker thread.
    push_tx: Arc<Mutex<Option<std::sync::mpsc::SyncSender<PushJob>>>>,
}

struct PushJob {
    req: HubPushRequest,
    token: Option<TokenRecord>,
    reply: tokio::sync::oneshot::Sender<Result<HubPushResponse, ApiError>>,
}

struct HubInner {
    hub_paths: Paths,
    blobs_dir: PathBuf,
    vectors_dir: PathBuf,
    index_dir: PathBuf,
    db: Mutex<Connection>,
    write_lock: Mutex<()>,
    worker_handle: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Highest `record_log.seq` whose projections AND volume persistence have both completed.
    /// `GET /v1/records` never exposes sequences above this watermark so replicas can never
    /// consume uncommitted/rolled-back journal rows.
    durable_record_seq: AtomicI64,
    /// True whenever a local SQLite mutation has not yet been confirmed by `persist_volume_state()`.
    volume_dirty: AtomicBool,
    /// True whenever `session_projects`/`session_tags` in `hub.sqlite` have not yet been synced
    /// into `session-metadata.sqlite`.
    metadata_dirty: AtomicBool,
    auth_enabled: bool,
    mirror: Option<RemoteStore>,
    /// Exclusive cross-process writer lock (`<hub_dir>/serve.lock`) + `IngestLease`, acquired
    /// BEFORE opening mutable projections or replaying `record_log`, and held until BOTH the
    /// HTTP server and background commit worker thread have exited.
    _serve_lock: Option<fs::File>,
    _ingest_lease: Option<IngestLease>,
}

/// Deterministic non-zero `doc_id` derived from `(record_log.seq, record_idx)` so replaying
/// uncommitted journal entries into Tantivy is strictly idempotent across crashes.
fn hub_record_doc_id(seq: i64, idx: usize) -> u64 {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"memex-hub-doc:");
    hasher.update(seq.to_le_bytes());
    hasher.update(b":");
    hasher.update((idx as u64).to_le_bytes());
    let digest = hasher.finalize();
    let raw = u64::from_le_bytes(digest[..8].try_into().expect("8 bytes"));
    (raw & ((1u64 << 63) - 1)).max(1)
}

impl HubInner {
    fn blob_path(&self, sha256: &str) -> Result<PathBuf> {
        validate_sha256(sha256)?;
        Ok(self
            .blobs_dir
            .join(&sha256[..2])
            .join(format!("{sha256}.zst")))
    }

    fn collect_live_shas(conn: &Connection) -> Result<HashSet<String>, ApiError> {
        let mut stmt = conn
            .prepare("SELECT files_json FROM sessions")
            .map_err(|e| ApiError::internal(e.into()))?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| ApiError::internal(e.into()))?;
        let mut set = HashSet::new();
        for row in rows {
            let json = row.map_err(|e| ApiError::internal(e.into()))?;
            let files: Vec<ArchivedFile> = serde_json::from_str(&json).map_err(|e| {
                ApiError::internal(anyhow!(
                    "corrupt sessions.files_json; aborting GC fail-closed: {e}"
                ))
            })?;
            for file in &files {
                for sha in file.referenced_shas() {
                    set.insert(sha.to_string());
                }
            }
        }
        Ok(set)
    }

    fn collect_reserved_shas(conn: &Connection, now: i64) -> Result<HashSet<String>, ApiError> {
        let _ = conn.execute(
            "DELETE FROM blob_reservations WHERE expires_ms <= ?1",
            params![now],
        );
        let mut stmt = conn
            .prepare("SELECT sha256 FROM blob_reservations WHERE expires_ms > ?1")
            .map_err(|e| ApiError::internal(e.into()))?;
        let rows = stmt
            .query_map(params![now], |row| row.get::<_, String>(0))
            .map_err(|e| ApiError::internal(e.into()))?;
        let mut set = HashSet::new();
        for row in rows {
            set.insert(row.map_err(|e| ApiError::internal(e.into()))?);
        }
        Ok(set)
    }

    /// Replay any committed `record_log` entries not yet reflected in Tantivy and/or Analytics.
    /// SQLite `record_log` is the single authoritative commit journal:
    /// - Analytics stores its own `hub_analytics_applied_seq` INSIDE `analytics.sqlite`'s `meta`
    ///   table committed atomically in the exact same SQLite transaction as all deletes & upserts
    ///   (giving strict exactly-once `message_count` semantics across arbitrary crashes!).
    /// - Tantivy validates that its index was not externally wiped before trusting
    ///   `tantivy_applied_seq`, and rebuilds from `record_log` if wiped.
    ///
    /// Caller MUST hold `self.write_lock`.
    fn catch_up_projections_locked(&self) -> Result<bool, ApiError> {
        let analytics_db = analytics_path(&self.hub_paths.state);
        let (mut tantivy_seq, server_epoch): (i64, String) = {
            let conn = self.db.lock().expect("hub db");
            let t_s = conn
                .query_row(
                    "SELECT value FROM hub_meta WHERE key = 'tantivy_applied_seq'",
                    [],
                    |r| r.get::<_, String>(0),
                )
                .optional()
                .map_err(|e| ApiError::internal(e.into()))?
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            let ep = conn
                .query_row(
                    "SELECT value FROM hub_meta WHERE key = 'server_epoch'",
                    [],
                    |r| r.get::<_, String>(0),
                )
                .optional()
                .map_err(|e| ApiError::internal(e.into()))?
                .unwrap_or_default();
            (t_s, ep)
        };
        // Scope analytics cursor by `server_epoch` so replacing `hub.sqlite` while retaining old
        // `analytics.sqlite` can NEVER suppress new journal sequences!
        let analytics_cursor_key = format!("hub_analytics_applied_seq:{server_epoch}");
        let mut analytics_seq: i64 =
            AnalyticsStore::meta_i64(&analytics_db, &analytics_cursor_key).unwrap_or(0);

        // If Tantivy index was wiped/recreated externally while `tantivy_applied_seq > 0` and the
        // journal still has live sessions, reset `tantivy_seq = 0` to rebuild from `record_log`!
        if tantivy_seq > 0 {
            let has_live_sessions: bool = {
                let conn = self.db.lock().expect("hub db");
                conn.query_row(
                    "SELECT 1 FROM sessions s JOIN machines m ON m.machine_id = s.machine_id
                     WHERE m.deleted = 0 AND s.record_fingerprint IS NOT NULL LIMIT 1",
                    [],
                    |_| Ok(()),
                )
                .optional()
                .map_err(|e| ApiError::internal(e.into()))?
                .is_some()
            };
            if has_live_sessions {
                let empty_index = !SearchIndex::exists(&self.index_dir)
                    || SearchIndex::open_existing(&self.index_dir)
                        .and_then(|idx| idx.doc_count())
                        .unwrap_or(0)
                        == 0;
                if empty_index {
                    tantivy_seq = 0;
                    let conn = self.db.lock().expect("hub db");
                    conn.execute(
                        "INSERT INTO hub_meta(key, value) VALUES ('tantivy_applied_seq', '0')
                         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        [],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                }
            }
        }

        // Ensure even a fresh empty or raw-only Hub has an initialized complete analytics catalog.
        if !AnalyticsStore::is_complete(&analytics_db) {
            let mut analytics = AnalyticsWriter::open(&analytics_db).map_err(ApiError::internal)?;
            analytics.set_meta(&analytics_cursor_key, analytics_seq.to_string());
            analytics.mark_complete_on_flush();
            analytics.flush().map_err(ApiError::internal)?;
        }

        let mut published_any_tantivy = false;
        loop {
            let min_seq = tantivy_seq.min(analytics_seq);
            struct LogRow {
                seq: i64,
                machine_id: String,
                source: String,
                session_id: String,
                cwd: Option<String>,
                incremental: bool,
                deleted: bool,
                previous_paths_json: String,
                records_zst: Vec<u8>,
            }
            let batch: Vec<LogRow> = {
                let conn = self.db.lock().expect("hub db");
                let mut stmt = conn
                    .prepare(
                        "SELECT seq, machine_id, source, session_id, cwd, incremental, deleted, previous_paths_json, records_zst
                         FROM record_log WHERE seq > ?1 ORDER BY seq ASC LIMIT 128",
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                let rows = stmt
                    .query_map(params![min_seq], |row| {
                        Ok(LogRow {
                            seq: row.get(0)?,
                            machine_id: row.get(1)?,
                            source: row.get(2)?,
                            session_id: row.get(3)?,
                            cwd: row.get(4)?,
                            incremental: row.get::<_, i64>(5)? != 0,
                            deleted: row.get::<_, i64>(6)? != 0,
                            previous_paths_json: row.get(7)?,
                            records_zst: row.get(8)?,
                        })
                    })
                    .map_err(|e| ApiError::internal(e.into()))?;
                let mut out = Vec::new();
                for r in rows {
                    out.push(r.map_err(|e| ApiError::internal(e.into()))?);
                }
                out
            };
            if batch.is_empty() {
                break;
            }
            let batch_max_seq = batch.last().expect("non-empty").seq;

            let mut max_delete_by_machine: HashMap<String, i64> = HashMap::new();
            for row in &batch {
                if row.deleted {
                    max_delete_by_machine
                        .entry(row.machine_id.clone())
                        .and_modify(|s| *s = (*s).max(row.seq))
                        .or_insert(row.seq);
                }
            }

            let old_tantivy_seq = tantivy_seq;
            // Track any incremental `record_log.seq` whose doc was ALREADY present in Tantivy
            // (e.g., crash AFTER Tantivy published but BEFORE `tantivy_applied_seq` advanced!)
            // so Analytics recovery recomputes those scopes cleanly instead of double-counting!
            let mut tantivy_already_had_seqs: HashSet<i64> = HashSet::new();
            // 1. Catch up Tantivy projection.
            if batch_max_seq > tantivy_seq {
                let index = SearchIndex::open_or_create_for_continuous_ingest(&self.index_dir)
                    .map_err(ApiError::internal)?;
                let mut writer = index.writer().map_err(ApiError::internal)?;
                // Keyed by `(machine_id, source, session_id, hub_path)` so a full replacement at
                // path X never masks an unrelated path Y's replay guard; `deleted_machines_in_batch`
                // ensures a machine deleted earlier in THIS batch never skips subsequent appends!
                let mut replaced_scopes: HashSet<(String, String, String, String)> = HashSet::new();
                let mut deleted_machines_in_batch: HashSet<String> = HashSet::new();

                for row in &batch {
                    if row.seq <= tantivy_seq {
                        continue;
                    }
                    if row.deleted {
                        let prefix = format!("{HUB_PATH_PREFIX}{}/", row.machine_id);
                        let mut paths_to_del = HashSet::new();
                        index
                            .for_each_record(|rec| {
                                if rec.source_path.starts_with(&prefix) {
                                    paths_to_del.insert(rec.source_path);
                                }
                                Ok(())
                            })
                            .map_err(ApiError::internal)?;
                        for sp in paths_to_del {
                            index.delete_by_source_path(&mut writer, &sp);
                        }
                        replaced_scopes.retain(|(m, _, _, _)| m != &row.machine_id);
                        deleted_machines_in_batch.insert(row.machine_id.clone());
                        continue;
                    }
                    if max_delete_by_machine
                        .get(&row.machine_id)
                        .is_some_and(|&del_seq| row.seq < del_seq)
                    {
                        continue;
                    }
                    let json = zstd::decode_all(row.records_zst.as_slice())
                        .map_err(|e| ApiError::internal(e.into()))?;
                    let records: Vec<Record> =
                        serde_json::from_slice(&json).map_err(|e| ApiError::internal(e.into()))?;
                    if !row.incremental {
                        let mut paths_to_clear: HashSet<String> = records
                            .iter()
                            .map(|r| encode_hub_path(&row.machine_id, &r.source_path))
                            .collect();
                        if let Ok(prev) =
                            serde_json::from_str::<Vec<String>>(&row.previous_paths_json)
                        {
                            for p in prev {
                                paths_to_clear.insert(p);
                            }
                        }
                        for path in &paths_to_clear {
                            let scope = crate::state::SessionScope {
                                session_id: row.session_id.clone(),
                                source_path: path.clone(),
                            };
                            index
                                .delete_by_source_scope(&mut writer, &scope)
                                .map_err(ApiError::internal)?;
                            replaced_scopes.insert((
                                row.machine_id.clone(),
                                row.source.clone(),
                                row.session_id.clone(),
                                path.clone(),
                            ));
                        }
                    }
                    for (rec_idx, mut rec) in records.into_iter().enumerate() {
                        let doc_id = hub_record_doc_id(row.seq, rec_idx);
                        let hub_path = encode_hub_path(&row.machine_id, &rec.source_path);
                        let was_replaced_here = deleted_machines_in_batch.contains(&row.machine_id)
                            || replaced_scopes.contains(&(
                                row.machine_id.clone(),
                                row.source.clone(),
                                row.session_id.clone(),
                                hub_path.clone(),
                            ));
                        if row.incremental
                            && !was_replaced_here
                            && index
                                .get_by_doc_id(doc_id)
                                .map_err(ApiError::internal)?
                                .is_some()
                        {
                            tantivy_already_had_seqs.insert(row.seq);
                            continue;
                        }
                        rec.doc_id = doc_id;
                        rec.source_path = hub_path;
                        index
                            .add_record_owned(&mut writer, rec)
                            .map_err(ApiError::internal)?;
                    }
                }
                writer.commit().map_err(|e| ApiError::internal(e.into()))?;
                index.publish_generation().map_err(ApiError::internal)?;
                published_any_tantivy = true;

                let conn = self.db.lock().expect("hub db");
                conn.execute(
                    "INSERT INTO hub_meta(key, value) VALUES ('tantivy_applied_seq', ?1)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![batch_max_seq.to_string()],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
                tantivy_seq = batch_max_seq;
            }

            // 2. Catch up Analytics projection independently in ONE atomic SQLite transaction
            //    (staged deletes + session upserts + `hub_analytics_applied_seq` + `analytics_complete`)!
            //    ONLY incremental rows with `row.seq <= old_tantivy_seq` OR whose doc was already
            //    discovered in Tantivy during Step 1 (genuine crash/backfill recovery!) inspect
            //    Tantivy and recompute their scopes; normal live incremental appends stay O(1)!
            if batch_max_seq > analytics_seq {
                let mut analytics =
                    AnalyticsWriter::open(&analytics_db).map_err(ApiError::internal)?;
                let needs_tantivy_recovery_check = batch.iter().any(|r| {
                    r.seq > analytics_seq
                        && r.incremental
                        && (r.seq <= old_tantivy_seq || tantivy_already_had_seqs.contains(&r.seq))
                });
                let tantivy_index = if needs_tantivy_recovery_check {
                    Some(SearchIndex::open_existing(&self.index_dir).map_err(ApiError::internal)?)
                } else {
                    None
                };
                let mut deleted_machines_analytics: HashSet<String> = HashSet::new();
                let mut replaced_scopes_analytics: HashSet<(SourceKind, String, String)> =
                    HashSet::new();
                let mut recompute_analytics_scopes: HashSet<(SourceKind, String, String)> =
                    HashSet::new();
                for row in &batch {
                    if row.seq <= analytics_seq {
                        continue;
                    }
                    if row.deleted {
                        let prefix = format!("{HUB_PATH_PREFIX}{}/", row.machine_id);
                        analytics
                            .delete_source_path_prefix(&prefix)
                            .map_err(ApiError::internal)?;
                        deleted_machines_analytics.insert(row.machine_id.clone());
                        replaced_scopes_analytics.retain(|(_, _, sp)| !sp.starts_with(&prefix));
                        recompute_analytics_scopes.retain(|(_, _, sp)| !sp.starts_with(&prefix));
                        continue;
                    }
                    if max_delete_by_machine
                        .get(&row.machine_id)
                        .is_some_and(|&del_seq| row.seq < del_seq)
                    {
                        continue;
                    }
                    let Some(source_kind) = SourceKind::from_label(&row.source) else {
                        continue;
                    };
                    let json = zstd::decode_all(row.records_zst.as_slice())
                        .map_err(|e| ApiError::internal(e.into()))?;
                    let records: Vec<Record> =
                        serde_json::from_slice(&json).map_err(|e| ApiError::internal(e.into()))?;
                    let mut paths_for_row: HashSet<String> = records
                        .iter()
                        .map(|r| encode_hub_path(&row.machine_id, &r.source_path))
                        .collect();
                    if !row.incremental
                        && let Ok(prev) =
                            serde_json::from_str::<Vec<String>>(&row.previous_paths_json)
                    {
                        for p in prev {
                            paths_for_row.insert(p);
                        }
                    }
                    for path in &paths_for_row {
                        if !row.incremental {
                            let scope = crate::state::SessionScope {
                                session_id: row.session_id.clone(),
                                source_path: path.clone(),
                            };
                            analytics
                                .delete_session_for_source(source_kind, &scope)
                                .map_err(ApiError::internal)?;
                            replaced_scopes_analytics.insert((
                                source_kind,
                                row.session_id.clone(),
                                path.clone(),
                            ));
                            recompute_analytics_scopes.remove(&(
                                source_kind,
                                row.session_id.clone(),
                                path.clone(),
                            ));
                        }
                        if let Some(cwd_str) = &row.cwd {
                            analytics.set_session_cwd(source_kind, path, &row.session_id, cwd_str);
                        }
                    }
                    for (rec_idx, mut rec) in records.into_iter().enumerate() {
                        let doc_id = hub_record_doc_id(row.seq, rec_idx);
                        let hub_path = encode_hub_path(&row.machine_id, &rec.source_path);
                        let was_invalidated_here = deleted_machines_analytics
                            .contains(&row.machine_id)
                            || replaced_scopes_analytics.contains(&(
                                source_kind,
                                row.session_id.clone(),
                                hub_path.clone(),
                            ));
                        if row.incremental
                            && (row.seq <= old_tantivy_seq
                                || tantivy_already_had_seqs.contains(&row.seq))
                            && !was_invalidated_here
                            && let Some(ref idx) = tantivy_index
                            && idx
                                .get_by_doc_id(doc_id)
                                .map_err(ApiError::internal)?
                                .is_some()
                        {
                            recompute_analytics_scopes.insert((
                                source_kind,
                                row.session_id.clone(),
                                hub_path,
                            ));
                            continue;
                        }
                        rec.doc_id = doc_id;
                        rec.source_path = hub_path;
                        analytics.record(&rec).map_err(ApiError::internal)?;
                    }
                }
                if !recompute_analytics_scopes.is_empty()
                    && let Some(ref idx) = tantivy_index
                {
                    for (source_kind, session_id, hub_path) in recompute_analytics_scopes {
                        let scope = crate::state::SessionScope {
                            session_id: session_id.clone(),
                            source_path: hub_path.clone(),
                        };
                        analytics
                            .delete_session_for_source(source_kind, &scope)
                            .map_err(ApiError::internal)?;
                        for rec in idx
                            .records_by_session_id(&session_id)
                            .map_err(ApiError::internal)?
                        {
                            if rec.source == source_kind && rec.source_path == hub_path {
                                analytics.record(&rec).map_err(ApiError::internal)?;
                            }
                        }
                    }
                }
                analytics.set_meta(&analytics_cursor_key, batch_max_seq.to_string());
                analytics.mark_complete_on_flush();
                analytics.flush().map_err(ApiError::internal)?;

                let conn = self.db.lock().expect("hub db");
                conn.execute(
                    "INSERT INTO hub_meta(key, value) VALUES ('analytics_applied_seq', ?1)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![batch_max_seq.to_string()],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
                analytics_seq = batch_max_seq;
            }
        }
        Ok(published_any_tantivy)
    }

    fn process_push_batch(&self, batch: Vec<PushJob>) {
        let _write_guard = self.write_lock.lock().expect("hub write lock");

        struct PendingLogEntry {
            machine_id: String,
            source: String,
            session_id: String,
            cwd: Option<String>,
            incremental: bool,
            previous_paths_json: String,
            records_zst: Vec<u8>,
        }

        struct SessionDbWrite {
            session: ArchivedSession,
            raw_bytes: u64,
            files_json: String,
            new_fp: Option<String>,
            indexed_paths_json: String,
        }

        struct PreparedPush {
            op_id: Option<String>,
            machine_id: String,
            label: String,
            group: Option<String>,
            ephemeral: bool,
            incarnation: String,
            revision: u64,
            sessions: Vec<ArchivedSession>,
            session_writes: Vec<SessionDbWrite>,
            metadata: Option<MetadataSyncPayload>,
            vector_shard: Option<VectorShardRef>,
            log_entries: Vec<PendingLogEntry>,
            indexed_records: usize,
            indexed_sessions: usize,
            unchanged: usize,
            replies: Vec<tokio::sync::oneshot::Sender<Result<HubPushResponse, ApiError>>>,
        }

        let now = super::now_ms();
        let mut prepared: Vec<PreparedPush> = Vec::with_capacity(batch.len());
        let mut batch_op_ids: HashMap<String, usize> = HashMap::new();
        let mut superseded_shas: HashSet<String> = HashSet::new();
        // Track updated incarnations/revisions/deleted/group within this coalesced batch.
        let mut pending_machine_state: HashMap<String, (String, u64, bool, Option<String>)> =
            HashMap::new();
        type BatchSessionKey = (String, String, String);
        type BatchSessionState = (Option<String>, Vec<String>);
        // Track updated per-session fingerprints, indexed paths, and dirty status within this
        // coalesced batch so `A -> B -> A` in one batch never skips writing `A` against stale DB state!
        let mut pending_session_state: HashMap<BatchSessionKey, BatchSessionState> = HashMap::new();
        let mut dirty_sessions_in_batch: HashSet<BatchSessionKey> = HashSet::new();

        for job in batch {
            let HubPushRequest {
                op_id,
                machine_id,
                label,
                group,
                ephemeral,
                expected_incarnation,
                expected_revision,
                sessions,
                session_records,
                metadata,
                vector_shard,
            } = job.req;

            // Reject explicitly provided blank/whitespace `op_id` (400 Bad Request).
            let normalized_op_id = match op_id {
                Some(ref raw) if raw.trim().is_empty() => {
                    let _ = job.reply.send(Err(ApiError::bad_request(anyhow!(
                        "op_id cannot be blank or whitespace"
                    ))));
                    continue;
                }
                Some(raw) => Some(raw.trim().to_string()),
                None => None,
            };
            if let Some(ref oid) = normalized_op_id {
                if let Some(&existing_idx) = batch_op_ids.get(oid) {
                    if prepared[existing_idx].machine_id != machine_id {
                        let _ = job.reply.send(Err(ApiError::conflict(format!(
                            "op_id {oid} was already used by another machine"
                        ))));
                        continue;
                    }
                    prepared[existing_idx].replies.push(job.reply);
                    continue;
                }
                let cached: Option<(Option<String>, String)> = {
                    let conn = self.db.lock().expect("hub db");
                    conn.query_row(
                        "SELECT machine_id, response_json FROM applied_ops WHERE op_id = ?1 AND op_kind = 'push'",
                        params![oid],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()
                    .unwrap_or(None)
                };
                if let Some((owner_mid, json)) = cached {
                    if owner_mid.as_deref() != Some(machine_id.as_str()) {
                        let _ = job.reply.send(Err(ApiError::conflict(format!(
                            "op_id {oid} was already used by another machine"
                        ))));
                        continue;
                    }
                    if let Ok(resp) = serde_json::from_str::<HubPushResponse>(&json) {
                        // Guarantee projections, metadata projection, & volume durability are all
                        // caught up before returning cached success!
                        let recover_res = self
                            .catch_up_projections_locked()
                            .and_then(|_| self.sync_session_metadata_projection_if_dirty())
                            .and_then(|_| self.persist_volume_state());
                        match recover_res {
                            Ok(()) => {
                                let _ = job.reply.send(Ok(resp));
                            }
                            Err(err) => {
                                let _ = job.reply.send(Err(err));
                            }
                        }
                        continue;
                    }
                }
            }

            // 1. Validate EVERY referenced blob SHA exists on disk AND reject unsafe `rel_hint`s
            //    before committing!
            let blob_check_res: Result<(), ApiError> = (|| {
                for session in &sessions {
                    for file in &session.files {
                        if let Some(rel) = &file.rel_hint
                            && (rel.contains("..")
                                || rel.starts_with('/')
                                || rel.contains('\\')
                                || rel.contains('\0'))
                        {
                            return Err(ApiError::bad_request(anyhow!("invalid rel_hint {rel:?}")));
                        }
                        for sha in file.referenced_shas() {
                            let path = self.blob_path(sha).map_err(ApiError::bad_request)?;
                            if !path.is_file() {
                                return Err(ApiError::conflict(format!(
                                    "referenced blob {sha} is missing from storage; re-upload and retry"
                                )));
                            }
                        }
                    }
                }
                Ok(())
            })();
            if let Err(err) = blob_check_res {
                let _ = job.reply.send(Err(err));
                continue;
            }

            // 2. Validate token ownership against the EXISTING machine record (preventing a
            //    group-scoped sandbox token from hijacking an ungrouped laptop or another group's
            //    machine!), validate incarnation/revision, and prepare session writes + record_log.
            let job_token = job.token;
            type SessionFpUpdate = (BatchSessionKey, Option<String>, Vec<String>);
            let plan_res: Result<(PreparedPush, Vec<SessionFpUpdate>), ApiError> = (|| {
                let conn = self.db.lock().expect("hub db");

                let current_machine: Option<(String, u64, bool, Option<String>)> = if let Some(m) =
                    pending_machine_state.get(&machine_id)
                {
                    Some(m.clone())
                } else {
                    conn.query_row(
                        "SELECT incarnation, revision, deleted, group_name FROM machines WHERE machine_id = ?1",
                        params![machine_id],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, i64>(1)?.max(0) as u64,
                                row.get::<_, i64>(2)? != 0,
                                row.get::<_, Option<String>>(3)?,
                            ))
                        },
                    )
                    .optional()
                    .map_err(|e| ApiError::internal(e.into()))?
                };

                if let Some(ref tok) = job_token
                    && !tok.role.can_admin()
                    && let Some((_, _, _, ref existing_group)) = current_machine
                {
                    if !tok.allows_push(&machine_id, existing_group.as_deref()) {
                        return Err(ApiError::forbidden(format!(
                            "token {:?} cannot push to existing machine {machine_id} owned by group {existing_group:?}",
                            tok.name
                        )));
                    }
                    if group.as_deref() != existing_group.as_deref() {
                        return Err(ApiError::forbidden(format!(
                            "non-admin token {:?} cannot change machine {machine_id} group from {existing_group:?} to {group:?}",
                            tok.name
                        )));
                    }
                }

                let exp_inc = expected_incarnation
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let (next_incarnation, next_revision) = match current_machine {
                    None => {
                        if let Some(ei) = exp_inc {
                            return Err(ApiError::conflict(format!(
                                "machine {machine_id} does not exist (expected incarnation {ei}); reconcile push state"
                            )));
                        }
                        if let Some(er) = expected_revision
                            && er != 0
                        {
                            return Err(ApiError::conflict(format!(
                                "machine {machine_id} does not exist (expected revision {er}, remote 0)"
                            )));
                        }
                        if session_records.iter().any(|b| b.incremental) {
                            return Err(ApiError::conflict(format!(
                                "cannot accept incremental session_records for unknown machine {machine_id}; send full baseline"
                            )));
                        }
                        (format!("inc_{}", uuid::Uuid::new_v4().simple()), 1u64)
                    }
                    Some((cur_inc, cur_rev, true, _)) => {
                        // Pruned machine tombstone: MUST explicitly reference the tombstone's
                        // incarnation & revision AND send a full baseline (never resurrect via
                        // a delayed initial create or stale incarnation!).
                        if exp_inc != Some(cur_inc.as_str()) || expected_revision != Some(cur_rev) {
                            return Err(ApiError::conflict(format!(
                                "machine {machine_id} was pruned at incarnation {cur_inc} revision {cur_rev}; reconcile push state and send full baseline"
                            )));
                        }
                        if session_records.iter().any(|b| b.incremental) {
                            return Err(ApiError::conflict(format!(
                                "cannot accept incremental session_records while recreating pruned machine {machine_id}; send full baseline"
                            )));
                        }
                        (
                            format!("inc_{}", uuid::Uuid::new_v4().simple()),
                            cur_rev.saturating_add(1),
                        )
                    }
                    Some((cur_inc, cur_rev, false, _)) => {
                        if expected_revision == Some(0) {
                            return Err(ApiError::conflict(format!(
                                "machine {machine_id} already exists at revision {cur_rev} (conditional create expected revision 0)"
                            )));
                        }
                        // Require BOTH `expected_incarnation` AND `expected_revision` on live updates!
                        let (Some(ei), Some(er)) = (exp_inc, expected_revision) else {
                            return Err(ApiError::conflict(format!(
                                "machine {machine_id} already exists at incarnation {cur_inc} revision {cur_rev}; both expected_incarnation and expected_revision are required"
                            )));
                        };
                        if cur_inc != ei {
                            return Err(ApiError::conflict(format!(
                                "machine {machine_id} incarnation mismatch (expected {ei}, remote {cur_inc})"
                            )));
                        }
                        if cur_rev != er {
                            return Err(ApiError::conflict(format!(
                                "machine {machine_id} revision mismatch (expected {er}, remote {cur_rev})"
                            )));
                        }
                        let inc = if cur_inc.is_empty() {
                            format!("inc_{}", uuid::Uuid::new_v4().simple())
                        } else {
                            cur_inc
                        };
                        (inc, cur_rev.saturating_add(1))
                    }
                };

                let mut records_by_session: HashMap<(String, String), HubSessionRecords> =
                    session_records
                        .into_iter()
                        .map(|b| ((b.source.clone(), b.session_id.clone()), b))
                        .collect();
                let mut unchanged = 0usize;
                let mut session_writes = Vec::new();
                let mut log_entries = Vec::new();
                let mut indexed_records = 0usize;
                let mut indexed_sessions = 0usize;
                let mut updated_session_fps = Vec::new();

                struct ExistingSessionRow {
                    record_fingerprint: Option<String>,
                    indexed_paths: Vec<String>,
                    files_json: String,
                    started_at: i64,
                    last_at: i64,
                    message_count: i64,
                    title: Option<String>,
                    project: Option<String>,
                    cwd: Option<String>,
                    conversation_kind: Option<String>,
                    parent_session_id: Option<String>,
                }
                for session in &sessions {
                    let mut existing_row: Option<ExistingSessionRow> = conn
                        .query_row(
                            "SELECT record_fingerprint, indexed_paths_json, files_json, started_at, last_at, message_count, title, project, cwd, conversation_kind, parent_session_id FROM sessions
                             WHERE machine_id = ?1 AND source = ?2 AND session_id = ?3",
                            params![machine_id, session.source, session.session_id],
                            |row| {
                                let paths_json: String = row.get(1)?;
                                Ok(ExistingSessionRow {
                                    record_fingerprint: row.get(0)?,
                                    indexed_paths: serde_json::from_str(&paths_json)
                                        .unwrap_or_default(),
                                    files_json: row.get(2)?,
                                    started_at: row.get(3)?,
                                    last_at: row.get(4)?,
                                    message_count: row.get(5)?,
                                    title: row.get(6)?,
                                    project: row.get(7)?,
                                    cwd: row.get(8)?,
                                    conversation_kind: row.get(9)?,
                                    parent_session_id: row.get(10)?,
                                })
                            },
                        )
                        .optional()
                        .map_err(|e| ApiError::internal(e.into()))?;

                    let batch_sess_key = (
                        machine_id.clone(),
                        session.source.clone(),
                        session.session_id.clone(),
                    );
                    if let Some((batch_fp, batch_paths)) =
                        pending_session_state.get(&batch_sess_key)
                    {
                        if let Some(ref mut row) = existing_row {
                            row.record_fingerprint = batch_fp.clone();
                            row.indexed_paths = batch_paths.clone();
                        } else {
                            existing_row = Some(ExistingSessionRow {
                                record_fingerprint: batch_fp.clone(),
                                indexed_paths: batch_paths.clone(),
                                files_json: String::new(),
                                started_at: 0,
                                last_at: 0,
                                message_count: 0,
                                title: None,
                                project: None,
                                cwd: None,
                                conversation_kind: None,
                                parent_session_id: None,
                            });
                        }
                    }

                    let existing_fp = existing_row
                        .as_ref()
                        .and_then(|r| r.record_fingerprint.clone());
                    let existing_paths = existing_row
                        .as_ref()
                        .map(|r| r.indexed_paths.clone())
                        .unwrap_or_default();
                    let raw_bytes: u64 = session.files.iter().map(|f| f.raw_size).sum();
                    let files_json = serde_json::to_string(&session.files)
                        .map_err(|e| ApiError::internal(e.into()))?;

                    if let Some(old) = &existing_row
                        && !old.files_json.is_empty()
                        && old.files_json != files_json
                        && let Ok(old_files) =
                            serde_json::from_str::<Vec<ArchivedFile>>(&old.files_json)
                    {
                        let new_shas: HashSet<&str> = session
                            .files
                            .iter()
                            .flat_map(ArchivedFile::referenced_shas)
                            .collect();
                        for old_file in &old_files {
                            for old_sha in old_file.referenced_shas() {
                                if !new_shas.contains(old_sha) {
                                    superseded_shas.insert(old_sha.to_string());
                                }
                            }
                        }
                    }

                    let key = (session.source.clone(), session.session_id.clone());
                    let (new_fp, new_indexed_paths) = if let Some(rec_batch) =
                        records_by_session.remove(&key)
                    {
                        if existing_fp.as_deref() == Some(rec_batch.fingerprint.as_str()) {
                            unchanged += 1;
                            (existing_fp, existing_paths)
                        } else {
                            let fp = rec_batch.fingerprint.clone();
                            let incremental = rec_batch.incremental && existing_fp.is_some();
                            let mut seen_ids = HashSet::with_capacity(rec_batch.records.len());
                            let mut deduped = Vec::with_capacity(rec_batch.records.len());
                            for rec in rec_batch.records {
                                let cid = crate::retrieval::canonical_record_id(&rec);
                                if seen_ids.insert(cid) {
                                    deduped.push(rec);
                                }
                            }
                            let mut next_paths: HashSet<String> = if incremental {
                                existing_paths.iter().cloned().collect()
                            } else {
                                HashSet::new()
                            };
                            for rec in &deduped {
                                next_paths.insert(encode_hub_path(&machine_id, &rec.source_path));
                            }
                            let mut next_paths_vec: Vec<String> = next_paths.into_iter().collect();
                            next_paths_vec.sort();
                            let should_log =
                                !deduped.is_empty() || (!incremental && !existing_paths.is_empty());
                            if should_log {
                                indexed_records += deduped.len();
                                indexed_sessions += 1;
                                let raw_json = serde_json::to_vec(&deduped)
                                    .map_err(|e| ApiError::internal(e.into()))?;
                                let zst = zstd::encode_all(raw_json.as_slice(), 3)
                                    .map_err(|e| ApiError::internal(e.into()))?;
                                let previous_paths_json = if !incremental {
                                    serde_json::to_string(&existing_paths)
                                        .unwrap_or_else(|_| "[]".to_string())
                                } else {
                                    "[]".to_string()
                                };
                                log_entries.push(PendingLogEntry {
                                    machine_id: machine_id.clone(),
                                    source: session.source.clone(),
                                    session_id: session.session_id.clone(),
                                    cwd: rec_batch.cwd.or_else(|| session.cwd.clone()),
                                    incremental,
                                    previous_paths_json,
                                    records_zst: zst,
                                });
                            }
                            (Some(fp), next_paths_vec)
                        }
                    } else {
                        unchanged += 1;
                        (existing_fp, existing_paths)
                    };

                    updated_session_fps.push((
                        batch_sess_key.clone(),
                        new_fp.clone(),
                        new_indexed_paths.clone(),
                    ));
                    let indexed_paths_json = serde_json::to_string(&new_indexed_paths)
                        .unwrap_or_else(|_| "[]".to_string());

                    // Never skip a write if an earlier request in the SAME coalesced batch already
                    // mutated this session (prevents `A -> B -> A` from skipping the final `A`!).
                    if !dirty_sessions_in_batch.contains(&batch_sess_key)
                        && let Some(old) = &existing_row
                        && old.record_fingerprint == new_fp
                        && old.indexed_paths == new_indexed_paths
                        && old.files_json == files_json
                        && old.started_at == session.started_at as i64
                        && old.last_at == session.last_at as i64
                        && old.message_count == session.message_count as i64
                        && old.title == session.title
                        && old.project == session.project
                        && old.cwd == session.cwd
                        && old.conversation_kind == session.conversation_kind
                        && old.parent_session_id == session.parent_session_id
                    {
                        continue;
                    }

                    session_writes.push(SessionDbWrite {
                        session: session.clone(),
                        raw_bytes,
                        files_json,
                        new_fp,
                        indexed_paths_json,
                    });
                }

                Ok((
                    PreparedPush {
                        op_id: normalized_op_id.clone(),
                        machine_id: machine_id.clone(),
                        label,
                        group,
                        ephemeral,
                        incarnation: next_incarnation,
                        revision: next_revision,
                        sessions,
                        session_writes,
                        metadata,
                        vector_shard,
                        log_entries,
                        indexed_records,
                        indexed_sessions,
                        unchanged,
                        replies: Vec::new(),
                    },
                    updated_session_fps,
                ))
            })();

            match plan_res {
                Ok((mut prep, updated_fps)) => {
                    prep.replies.push(job.reply);
                    pending_machine_state.insert(
                        prep.machine_id.clone(),
                        (
                            prep.incarnation.clone(),
                            prep.revision,
                            false,
                            prep.group.clone(),
                        ),
                    );
                    for sw in &prep.session_writes {
                        dirty_sessions_in_batch.insert((
                            prep.machine_id.clone(),
                            sw.session.source.clone(),
                            sw.session.session_id.clone(),
                        ));
                    }
                    for (sk, fp, paths) in updated_fps {
                        pending_session_state.insert(sk, (fp, paths));
                    }
                    if let Some(ref oid) = prep.op_id {
                        batch_op_ids.insert(oid.clone(), prepared.len());
                    }
                    prepared.push(prep);
                }
                Err(err) => {
                    let _ = job.reply.send(Err(err));
                }
            }
        }

        if prepared.is_empty() {
            return;
        }

        // 3. Commit ONE authoritative SQLite transaction (catalog + record_log + applied_ops).
        let db_commit_res: Result<(), ApiError> = (|| {
            let mut conn = self.db.lock().expect("hub db");
            let tx = conn
                .transaction()
                .map_err(|e| ApiError::internal(e.into()))?;
            for item in &prepared {
                tx.execute(
                    "INSERT INTO machines (machine_id, label, group_name, ephemeral, incarnation, revision, deleted, deleted_at_ms, updated_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, NULL, ?7)
                     ON CONFLICT(machine_id) DO UPDATE SET
                       label = excluded.label,
                       group_name = excluded.group_name,
                       ephemeral = excluded.ephemeral,
                       incarnation = excluded.incarnation,
                       revision = excluded.revision,
                       deleted = 0,
                       deleted_at_ms = NULL,
                       updated_ms = excluded.updated_ms",
                    params![
                        item.machine_id,
                        item.label,
                        item.group,
                        i64::from(item.ephemeral),
                        item.incarnation,
                        item.revision as i64,
                        now
                    ],
                )
                .map_err(|e| ApiError::internal(e.into()))?;

                for sw in &item.session_writes {
                    tx.execute(
                        "INSERT INTO sessions (
                            machine_id, source, session_id, title, project, cwd,
                            conversation_kind, parent_session_id, started_at, last_at,
                            message_count, raw_bytes, files_json, record_fingerprint, indexed_paths_json
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
                         ON CONFLICT(machine_id, source, session_id) DO UPDATE SET
                            title = excluded.title,
                            project = excluded.project,
                            cwd = excluded.cwd,
                            conversation_kind = excluded.conversation_kind,
                            parent_session_id = excluded.parent_session_id,
                            started_at = excluded.started_at,
                            last_at = excluded.last_at,
                            message_count = excluded.message_count,
                            raw_bytes = excluded.raw_bytes,
                            files_json = excluded.files_json,
                            record_fingerprint = excluded.record_fingerprint,
                            indexed_paths_json = excluded.indexed_paths_json",
                        params![
                            item.machine_id,
                            sw.session.source,
                            sw.session.session_id,
                            sw.session.title,
                            sw.session.project,
                            sw.session.cwd,
                            sw.session.conversation_kind,
                            sw.session.parent_session_id,
                            sw.session.started_at as i64,
                            sw.session.last_at as i64,
                            sw.session.message_count as i64,
                            sw.raw_bytes as i64,
                            sw.files_json,
                            sw.new_fp,
                            sw.indexed_paths_json,
                        ],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                }

                if let Some(meta) = &item.metadata {
                    // Always bind metadata ownership to the authenticated pushing `item.machine_id`
                    // (never trusting payload `machine_id`, blocking `"local"` spoofing!) and clamp
                    // timestamps to server time + 60s so compromised sandboxes cannot plant
                    // far-future LWW tombstones!
                    let max_ts = now.saturating_add(60_000);
                    let m_owner = item.machine_id.as_str();
                    for p in &meta.session_meta.projects {
                        let clamped_ts = p.updated_at.min(max_ts);
                        tx.execute(
                            "INSERT INTO session_projects(machine_id, source, session_id, project, updated_at, deleted)
                             VALUES(?1, ?2, ?3, ?4, ?5, ?6)
                             ON CONFLICT(machine_id, source, session_id) DO UPDATE SET
                                project = excluded.project,
                                updated_at = excluded.updated_at,
                                deleted = excluded.deleted
                             WHERE excluded.updated_at > session_projects.updated_at
                                OR (excluded.updated_at = session_projects.updated_at
                                    AND (excluded.deleted > session_projects.deleted
                                         OR (excluded.deleted = session_projects.deleted
                                             AND excluded.project > session_projects.project)))",
                            params![
                                m_owner,
                                p.source,
                                p.session_id,
                                p.project,
                                clamped_ts,
                                i64::from(p.deleted)
                            ],
                        )
                        .map_err(|e| ApiError::internal(e.into()))?;
                    }
                    for t in &meta.session_meta.tags {
                        let clamped_ts = t.created_at.min(max_ts);
                        tx.execute(
                            "INSERT INTO session_tags(machine_id, source, session_id, tag, created_at, deleted)
                             VALUES(?1, ?2, ?3, ?4, ?5, ?6)
                             ON CONFLICT(machine_id, source, session_id, tag) DO UPDATE SET
                                created_at = excluded.created_at,
                                deleted = excluded.deleted
                             WHERE excluded.created_at > session_tags.created_at
                                OR (excluded.created_at = session_tags.created_at
                                    AND excluded.deleted > session_tags.deleted)",
                            params![
                                m_owner,
                                t.source,
                                t.session_id,
                                t.tag,
                                clamped_ts,
                                i64::from(t.deleted)
                            ],
                        )
                        .map_err(|e| ApiError::internal(e.into()))?;
                    }
                    for u in &meta.usage_rollups {
                        tx.execute(
                            "INSERT INTO usage_rollups(
                                machine_id, source, session_id, model, provider,
                                first_ts_ms, last_ts_ms, event_count,
                                raw_input, uncached_input, cache_read, cache_write,
                                output, reasoning, cost_usd
                             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
                             ON CONFLICT(machine_id, source, session_id, model, provider) DO UPDATE SET
                                first_ts_ms = excluded.first_ts_ms,
                                last_ts_ms = excluded.last_ts_ms,
                                event_count = excluded.event_count,
                                raw_input = excluded.raw_input,
                                uncached_input = excluded.uncached_input,
                                cache_read = excluded.cache_read,
                                cache_write = excluded.cache_write,
                                output = excluded.output,
                                reasoning = excluded.reasoning,
                                cost_usd = excluded.cost_usd",
                            params![
                                item.machine_id,
                                u.source,
                                u.session_id,
                                u.model,
                                u.provider,
                                u.first_ts_ms,
                                u.last_ts_ms,
                                u.event_count,
                                u.raw_input,
                                u.uncached_input,
                                u.cache_read,
                                u.cache_write,
                                u.output,
                                u.reasoning,
                                u.cost_usd,
                            ],
                        )
                        .map_err(|e| ApiError::internal(e.into()))?;
                    }
                    if let Some(mem) = &meta.memory_snapshot {
                        tx.execute(
                            "INSERT INTO artifacts(machine_id, kind, sha256, updated_ms, json)
                             VALUES(?1, 'memory', ?2, ?3, ?4)
                             ON CONFLICT(machine_id, kind) DO UPDATE SET
                                sha256 = excluded.sha256,
                                updated_ms = excluded.updated_ms,
                                json = excluded.json",
                            params![item.machine_id, mem.sha256, mem.updated_ms, mem.json],
                        )
                        .map_err(|e| ApiError::internal(e.into()))?;
                    }
                    if let Some(dream) = &meta.dream_snapshot {
                        tx.execute(
                            "INSERT INTO artifacts(machine_id, kind, sha256, updated_ms, json)
                             VALUES(?1, 'dream', ?2, ?3, ?4)
                             ON CONFLICT(machine_id, kind) DO UPDATE SET
                                sha256 = excluded.sha256,
                                updated_ms = excluded.updated_ms,
                                json = excluded.json",
                            params![item.machine_id, dream.sha256, dream.updated_ms, dream.json],
                        )
                        .map_err(|e| ApiError::internal(e.into()))?;
                    }
                }

                if let Some(vs) = &item.vector_shard {
                    tx.execute(
                        "INSERT OR REPLACE INTO vector_shards
                         (shard_sha, model, dimensions, r2_key, vector_count, created_ms)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                        params![
                            vs.shard_sha,
                            vs.model,
                            vs.dimensions as i64,
                            vs.r2_key,
                            vs.vector_count as i64,
                            if vs.created_ms > 0 {
                                vs.created_ms
                            } else {
                                now
                            },
                        ],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                }

                for entry in &item.log_entries {
                    tx.execute(
                        "INSERT INTO record_log (machine_id, source, session_id, cwd, incremental, deleted, previous_paths_json, records_zst, created_ms)
                         VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6, ?7, ?8)",
                        params![
                            entry.machine_id,
                            entry.source,
                            entry.session_id,
                            entry.cwd,
                            i64::from(entry.incremental),
                            entry.previous_paths_json,
                            entry.records_zst,
                            now
                        ],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                }

                if let Some(ref oid) = item.op_id {
                    let resp_obj = HubPushResponse {
                        machine_id: item.machine_id.clone(),
                        incarnation: Some(item.incarnation.clone()),
                        revision: item.revision,
                        sessions_total: item.sessions.len(),
                        sessions_indexed: item.indexed_sessions,
                        records_indexed: item.indexed_records,
                        sessions_unchanged: item.unchanged,
                    };
                    let resp_json = serde_json::to_string(&resp_obj)
                        .map_err(|e| ApiError::internal(e.into()))?;
                    tx.execute(
                        "INSERT OR IGNORE INTO applied_ops(op_kind, op_id, machine_id, response_json, created_ms)
                         VALUES('push', ?1, ?2, ?3, ?4)",
                        params![oid, item.machine_id, resp_json, now],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                }
            }
            tx.commit().map_err(|e| ApiError::internal(e.into()))?;
            Ok(())
        })();

        // 4. Mark volume & metadata dirty before driving projections and synchronous volume commit.
        //    `durable_record_seq` and `volume_dirty` only advance/clear AFTER `persist_volume_state()`
        //    succeeds, so failed volume commits are NEVER reconciled as durable or exposed to replicas!
        let has_meta_writes = prepared.iter().any(|item| {
            item.metadata
                .as_ref()
                .is_some_and(|m| !m.session_meta.is_empty())
        });
        if db_commit_res.is_ok() {
            self.volume_dirty.store(true, Ordering::Release);
            if has_meta_writes {
                self.metadata_dirty.store(true, Ordering::Release);
            }
        }
        let proj_res: Result<bool, ApiError> = (|| {
            db_commit_res?;
            let published = self.catch_up_projections_locked()?;
            self.sync_session_metadata_projection_if_dirty()?;
            self.persist_volume_state()?;
            Ok(published)
        })();

        let mut needs_post_commit_maintenance = false;
        let mut mirror_uploads: Vec<(String, Vec<u8>)> = Vec::new();
        for item in prepared {
            match &proj_res {
                Err(err) => {
                    for reply in item.replies {
                        let _ = reply.send(Err(ApiError {
                            status: err.status,
                            message: err.message.clone(),
                        }));
                    }
                    continue;
                }
                Ok(published) => {
                    if *published {
                        needs_post_commit_maintenance = true;
                    }
                }
            }
            if self.mirror.is_some() {
                // Build the S3 mirror manifest from the COMPLETE committed SQLite catalog for
                // this machine (never just `item.sessions`!), and execute network `mirror.put`
                // AFTER releasing `_write_guard` so remote S3 I/O can never deadlock `write_lock`!
                let full_sessions = self.load_machine_sessions_for_mirror(&item.machine_id);
                if let Ok(sessions_for_mirror) = full_sessions {
                    let mirror_manifest = super::manifest::MachineManifest {
                        format: super::manifest::MANIFEST_FORMAT,
                        encoding: super::manifest::ENCODING_ZSTD.to_string(),
                        machine_id: item.machine_id.clone(),
                        label: item.label.clone(),
                        group: item.group.clone(),
                        ephemeral: item.ephemeral,
                        updated_ms: now,
                        sessions: sessions_for_mirror,
                    };
                    if let Ok(json) = serde_json::to_vec(&mirror_manifest) {
                        mirror_uploads
                            .push((super::manifest::manifest_key(&item.machine_id), json));
                    }
                }
            }
            let resp = HubPushResponse {
                machine_id: item.machine_id,
                incarnation: Some(item.incarnation),
                revision: item.revision,
                sessions_total: item.sessions.len(),
                sessions_indexed: item.indexed_sessions,
                records_indexed: item.indexed_records,
                sessions_unchanged: item.unchanged,
            };
            for reply in item.replies {
                let _ = reply.send(Ok(resp.clone()));
            }
        }

        // Reclaim any superseded blobs/chunks that are neither live, reserved, nor younger than
        // ORPHAN_UPLOAD_GRACE_MS (aborting fail-closed if session metadata cannot be parsed!).
        if !superseded_shas.is_empty() {
            let check_now = super::now_ms();
            let live_and_reserved: Option<(HashSet<String>, HashSet<String>)> = {
                let conn = self.db.lock().expect("hub db");
                Self::collect_live_shas(&conn).ok().and_then(|live| {
                    Self::collect_reserved_shas(&conn, check_now)
                        .ok()
                        .map(|r| (live, r))
                })
            };
            if let Some((still_live, reserved)) = live_and_reserved {
                for sha in superseded_shas {
                    if !still_live.contains(&sha)
                        && !reserved.contains(&sha)
                        && let Ok(path) = self.blob_path(&sha)
                        && let Ok(meta) = fs::metadata(&path)
                        && let Ok(modified) = meta.modified()
                        && let Ok(dur) = modified.duration_since(std::time::UNIX_EPOCH)
                        && check_now.saturating_sub(dur.as_millis() as i64)
                            >= ORPHAN_UPLOAD_GRACE_MS
                    {
                        let _ = fs::remove_file(path);
                    }
                }
            }
        }

        // Non-blocking tiered compaction AFTER HTTP replies are sent.
        if needs_post_commit_maintenance
            && let Ok(live) = SearchIndex::open_existing(&self.index_dir)
            && live.needs_compaction().unwrap_or(false)
            && let Ok(compact) = SearchIndex::open_or_create_for_continuous_ingest(&self.index_dir)
            && compact
                .compact_small_segments(crate::index::COMPACTION_RETAINED_SEGMENTS)
                .unwrap_or(0)
                > 0
        {
            let _ = compact.publish_generation();
        }

        // Release `write_lock` BEFORE performing remote S3 mirror uploads so network I/O on the
        // shared Tokio runtime can NEVER deadlock waiting Hub requests!
        drop(_write_guard);
        if let Some(mirror) = &self.mirror {
            for (key, json) in mirror_uploads {
                let _ = mirror.put(&key, json);
            }
        }
    }
}

impl Hub {
    /// Open ONLY the SQLite token/catalog store without acquiring `serve.lock`, opening Tantivy
    /// or Analytics projections, replaying `record_log`, or spawning the commit worker. Used by
    /// `memex sync token create|list|revoke` so token management never races a live serving hub!
    pub fn open_catalog_only(paths: &Paths, auth_enabled: bool) -> Result<Self> {
        let dir = hub_dir(paths);
        let hub_paths = Paths::new(Some(dir.clone()))?;
        fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        let blobs_dir = dir.join("blobs");
        let vectors_dir = dir.join("vectors");
        let conn = open_hub_db_tokens_only(paths)?;
        let inner = Arc::new(HubInner {
            index_dir: hub_paths.index.clone(),
            hub_paths,
            blobs_dir,
            vectors_dir,
            db: Mutex::new(conn),
            write_lock: Mutex::new(()),
            worker_handle: Mutex::new(None),
            durable_record_seq: AtomicI64::new(0),
            volume_dirty: AtomicBool::new(false),
            metadata_dirty: AtomicBool::new(false),
            auth_enabled,
            mirror: None,
            _serve_lock: None,
            _ingest_lease: None,
        });
        Ok(Self {
            inner,
            push_tx: Arc::new(Mutex::new(None)),
        })
    }

    /// Open a full serving Hub: acquires BOTH the exclusive cross-process `<hub_dir>/serve.lock`
    /// AND the Hub projection directory's `IngestLease` FIRST before touching mutable projections,
    /// replaying `record_log`, or spawning the commit worker. Both locks stay held until the HTTP
    /// server and commit worker have completely exited.
    pub fn open(paths: &Paths, auth_enabled: bool, mirror: Option<RemoteStore>) -> Result<Self> {
        let dir = hub_dir(paths);
        let hub_paths = Paths::new(Some(dir.clone()))?;
        hub_paths.ensure_dirs()?;
        let lock_path = hub_paths.root.join("serve.lock");
        let serve_lock = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .with_context(|| format!("open {}", lock_path.display()))?;
        serve_lock.try_lock().with_context(|| {
            format!(
                "another `memex sync serve` instance is already holding {}",
                lock_path.display()
            )
        })?;
        // Coordinate with `memex analytics backfill` / `memex index` targeting the Hub projection
        // directory so external backfill can never race with live Hub projection updates.
        let ingest_lease =
            IngestLease::acquire(&hub_paths, "sync hub", std::time::Duration::from_secs(0))
                .context("acquire ingest lease for sync hub projections")?;

        let blobs_dir = dir.join("blobs");
        fs::create_dir_all(&blobs_dir)?;
        let vectors_dir = dir.join("vectors");
        fs::create_dir_all(&vectors_dir)?;
        let conn = open_hub_db(paths)?;
        let _ = SearchIndex::open_or_create(&hub_paths.index)?;

        let inner = Arc::new(HubInner {
            index_dir: hub_paths.index.clone(),
            hub_paths,
            blobs_dir,
            vectors_dir,
            db: Mutex::new(conn),
            write_lock: Mutex::new(()),
            worker_handle: Mutex::new(None),
            durable_record_seq: AtomicI64::new(0),
            volume_dirty: AtomicBool::new(false),
            metadata_dirty: AtomicBool::new(true),
            auth_enabled,
            mirror,
            _serve_lock: Some(serve_lock),
            _ingest_lease: Some(ingest_lease),
        });

        // Recover any committed SQLite journal entries that crashed before Tantivy/Analytics/
        // session-metadata finished publishing — strictly under the acquired exclusive locks!
        {
            let _guard = inner.write_lock.lock().expect("hub write lock");
            inner
                .catch_up_projections_locked()
                .map_err(|e| anyhow!("hub startup projection recovery failed: {}", e.message))?;
            inner
                .sync_session_metadata_projection_if_dirty()
                .map_err(|e| anyhow!("hub startup metadata projection failed: {}", e.message))?;
            inner
                .persist_volume_state()
                .map_err(|e| anyhow!("hub startup volume persistence failed: {}", e.message))?;
        }

        let (push_tx, push_rx) = std::sync::mpsc::sync_channel::<PushJob>(256);
        let worker_inner = Arc::clone(&inner);
        let worker_handle = std::thread::Builder::new()
            .name("memex-hub-writer".to_string())
            .spawn(move || {
                while let Ok(first) = push_rx.recv() {
                    let mut batch = vec![first];
                    while batch.len() < 64 {
                        match push_rx.try_recv() {
                            Ok(job) => batch.push(job),
                            Err(_) => break,
                        }
                    }
                    worker_inner.process_push_batch(batch);
                }
            })
            .context("spawn hub commit worker")?;
        *inner.worker_handle.lock().expect("worker handle") = Some(worker_handle);

        Ok(Self {
            inner,
            push_tx: Arc::new(Mutex::new(Some(push_tx))),
        })
    }

    /// Ensure at least one active token exists when auth is enabled, returning a newly
    /// bootstrapped admin token if created.
    pub fn ensure_bootstrap_token(&self) -> Result<Option<CreatedToken>> {
        if !self.inner.auth_enabled || env_bootstrap_token().is_some() {
            return Ok(None);
        }
        let created = {
            let conn = self.inner.db.lock().expect("hub db");
            if count_active_tokens(&conn)? == 0 {
                Some(create_token(
                    &conn,
                    "bootstrap-admin",
                    TokenRole::Admin,
                    None,
                    None,
                )?)
            } else {
                None
            }
        };
        if created.is_some() {
            let _guard = self.inner.write_lock.lock().expect("hub write lock");
            self.inner.volume_dirty.store(true, Ordering::Release);
            self.inner
                .persist_volume_state()
                .map_err(|e| anyhow!("bootstrap token persistence failed: {}", e.message))?;
        }
        Ok(created)
    }

    /// Checkpoint all Hub SQLite stores (`hub.sqlite`, `analytics.sqlite`,
    /// `session-metadata.sqlite`) with verified `(busy == 0, log == 0)` and trigger the
    /// synchronous volume commit hook if configured.
    pub fn checkpoint_sqlite_for_volume(&self) -> Result<()> {
        let _guard = self.inner.write_lock.lock().expect("hub write lock");
        self.inner
            .persist_volume_state()
            .map_err(|e| anyhow!("{}", e.message))
    }

    /// Stop accepting new pushes, drain and join the commit worker thread completely, and run a
    /// verified final SQLite WAL checkpoint + volume commit under `write_lock`.
    pub fn shutdown_and_drain(&self) -> Result<()> {
        self.push_tx.lock().expect("push_tx").take();
        if let Some(handle) = self
            .inner
            .worker_handle
            .lock()
            .expect("worker handle")
            .take()
            && handle.join().is_err()
        {
            bail!("hub commit worker thread panicked during shutdown");
        }
        let _guard = self.inner.write_lock.lock().expect("hub write lock");
        self.inner
            .persist_volume_state()
            .map_err(|e| anyhow!("{}", e.message))
    }

    pub fn create_token(
        &self,
        name: &str,
        role: TokenRole,
        group: Option<&str>,
        machine_id: Option<&str>,
    ) -> Result<CreatedToken> {
        self.create_token_api(name, role, group, machine_id)
            .map_err(|e| anyhow!("{}", e.message))
    }

    fn create_token_api(
        &self,
        name: &str,
        role: TokenRole,
        group: Option<&str>,
        machine_id: Option<&str>,
    ) -> Result<CreatedToken, ApiError> {
        let _guard = self.inner.write_lock.lock().expect("hub write lock");
        let created = {
            let conn = self.inner.db.lock().expect("hub db");
            create_token(&conn, name, role, group, machine_id).map_err(ApiError::bad_request)?
        };
        self.inner.volume_dirty.store(true, Ordering::Release);
        self.inner.persist_volume_state()?;
        Ok(created)
    }

    pub fn list_tokens(&self) -> Result<Vec<TokenRecord>> {
        let conn = self.inner.db.lock().expect("hub db");
        list_tokens(&conn)
    }

    pub fn revoke_token(&self, selector: &str) -> Result<usize> {
        self.revoke_token_api(selector)
            .map_err(|e| anyhow!("{}", e.message))
    }

    fn revoke_token_api(&self, selector: &str) -> Result<usize, ApiError> {
        let _guard = self.inner.write_lock.lock().expect("hub write lock");
        let count = {
            let conn = self.inner.db.lock().expect("hub db");
            revoke_token(&conn, selector).map_err(ApiError::bad_request)?
        };
        if count > 0 || self.inner.volume_dirty.load(Ordering::Acquire) {
            self.inner.volume_dirty.store(true, Ordering::Release);
            self.inner.persist_volume_state()?;
        }
        Ok(count)
    }

    fn blob_path(&self, sha256: &str) -> Result<PathBuf> {
        validate_sha256(sha256)?;
        Ok(self
            .inner
            .blobs_dir
            .join(&sha256[..2])
            .join(format!("{sha256}.zst")))
    }

    fn vector_shard_path(&self, sha256: &str) -> Result<PathBuf> {
        validate_sha256(sha256)?;
        Ok(self
            .inner
            .vectors_dir
            .join(&sha256[..2])
            .join(format!("{sha256}.zst")))
    }

    fn put_vector_shard(&self, sha256: &str, compressed: &[u8]) -> Result<(), ApiError> {
        let path = self
            .vector_shard_path(sha256)
            .map_err(ApiError::bad_request)?;
        let raw = super::decode_zstd_bounded(compressed, 64 * 1024 * 1024).map_err(|error| {
            ApiError::bad_request(anyhow!("invalid zstd vector shard: {error}"))
        })?;
        let actual = super::sha256_hex(&raw);
        if actual != sha256 {
            return Err(ApiError::bad_request(anyhow!(
                "vector shard sha256 mismatch: URL says {sha256}, content hashed to {actual}"
            )));
        }
        if !path.is_file() {
            let parent = path.parent().expect("vector shard parent");
            fs::create_dir_all(parent).map_err(|e| ApiError::internal(e.into()))?;
            let mut tmp = tempfile::NamedTempFile::new_in(parent)
                .map_err(|e| ApiError::internal(e.into()))?;
            tmp.write_all(compressed)
                .map_err(|e| ApiError::internal(e.into()))?;
            tmp.as_file()
                .sync_all()
                .map_err(|e| ApiError::internal(e.into()))?;
            if let Err(err) = tmp.persist_noclobber(&path)
                && err.error.kind() != std::io::ErrorKind::AlreadyExists
            {
                return Err(ApiError::internal(err.error.into()));
            }
        }
        Ok(())
    }

    fn get_vector_shard(&self, sha256: &str) -> Result<Vec<u8>, ApiError> {
        let path = self
            .vector_shard_path(sha256)
            .map_err(ApiError::bad_request)?;
        match fs::read(&path) {
            Ok(bytes) => Ok(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // Legacy Hub layout fallback (`<hub_dir>/r2/vectors/<sha>.zst`) for existing hubs.
                let legacy = self
                    .inner
                    .hub_paths
                    .root
                    .join("r2")
                    .join("vectors")
                    .join(format!("{sha256}.zst"));
                match fs::read(&legacy) {
                    Ok(bytes) => Ok(bytes),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(ApiError::not_found(
                        format!("vector shard {sha256} not found"),
                    )),
                    Err(e) => Err(ApiError::internal(e.into())),
                }
            }
            Err(error) => Err(ApiError::internal(error.into())),
        }
    }

    fn list_vector_shards(&self) -> Result<Vec<VectorShardRef>, ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        let mut stmt = conn
            .prepare(
                "SELECT shard_sha, model, dimensions, r2_key, vector_count, created_ms
                 FROM vector_shards ORDER BY created_ms ASC",
            )
            .map_err(|e| ApiError::internal(e.into()))?;
        let rows = stmt
            .query_map([], |row| {
                Ok(VectorShardRef {
                    shard_sha: row.get(0)?,
                    model: row.get(1)?,
                    dimensions: row.get::<_, i64>(2)?.max(0) as usize,
                    r2_key: row.get(3)?,
                    vector_count: row.get::<_, i64>(4)?.max(0) as usize,
                    created_ms: row.get(5)?,
                })
            })
            .map_err(|e| ApiError::internal(e.into()))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| ApiError::internal(e.into()))?);
        }
        Ok(out)
    }

    fn register_vector_shard(&self, shard: &VectorShardRef) -> Result<(), ApiError> {
        let path = self
            .vector_shard_path(&shard.shard_sha)
            .map_err(ApiError::bad_request)?;
        let legacy = self
            .inner
            .hub_paths
            .root
            .join("r2")
            .join("vectors")
            .join(format!("{}.zst", shard.shard_sha));
        if !path.is_file() && !legacy.is_file() {
            return Err(ApiError::conflict(format!(
                "vector shard {} is not uploaded; PUT /v1/vectors/shards/{} first",
                shard.shard_sha, shard.shard_sha
            )));
        }
        let _guard = self.inner.write_lock.lock().expect("hub write lock");
        {
            let conn = self.inner.db.lock().expect("hub db");
            conn.execute(
                "INSERT OR REPLACE INTO vector_shards
                 (shard_sha, model, dimensions, r2_key, vector_count, created_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    shard.shard_sha,
                    shard.model,
                    shard.dimensions as i64,
                    shard.r2_key,
                    shard.vector_count as i64,
                    if shard.created_ms > 0 {
                        shard.created_ms
                    } else {
                        super::now_ms()
                    },
                ],
            )
            .map_err(|e| ApiError::internal(e.into()))?;
        }
        self.inner.volume_dirty.store(true, Ordering::Release);
        self.inner.persist_volume_state()?;
        Ok(())
    }

    fn push_state(
        &self,
        machine_id: &str,
        op_id: Option<&str>,
        token: Option<&TokenRecord>,
    ) -> Result<PushStateResponse, ApiError> {
        crate::machine_identity::validate_machine_id(machine_id).map_err(ApiError::bad_request)?;
        if let Some(tok) = token
            && !tok.role.can_admin()
            && let Some(ref bound_mid) = tok.machine_id
            && bound_mid != machine_id
        {
            return Err(ApiError::forbidden(format!(
                "token {:?} is bound to machine {bound_mid}, not {machine_id}",
                tok.name
            )));
        }
        // First drain any projection backlog, pending metadata projection, OR unpersisted volume
        // writes under `write_lock`! If volume persistence is still failing (e.g. Modal lease lost),
        // fail closed instead of returning an unpersisted `op_applied` receipt!
        let analytics_db = analytics_path(&self.inner.hub_paths.state);
        let needs_drain = self.inner.volume_dirty.load(Ordering::Acquire)
            || self.inner.metadata_dirty.load(Ordering::Acquire)
            || {
                let conn = self.inner.db.lock().expect("hub db");
                let max_s: i64 = conn
                    .query_row("SELECT COALESCE(MAX(seq), 0) FROM record_log", [], |r| {
                        r.get(0)
                    })
                    .unwrap_or(0);
                let t_s: i64 = conn
                    .query_row(
                        "SELECT value FROM hub_meta WHERE key = 'tantivy_applied_seq'",
                        [],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()
                    .ok()
                    .flatten()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                let ep: String = conn
                    .query_row(
                        "SELECT value FROM hub_meta WHERE key = 'server_epoch'",
                        [],
                        |r| r.get(0),
                    )
                    .optional()
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                let a_s = AnalyticsStore::meta_i64(
                    &analytics_db,
                    &format!("hub_analytics_applied_seq:{ep}"),
                )
                .unwrap_or(0);
                t_s < max_s || a_s < max_s
            };
        if needs_drain && self.inner._serve_lock.is_some() {
            let _guard = self.inner.write_lock.lock().expect("hub write lock");
            self.inner.catch_up_projections_locked()?;
            self.inner.sync_session_metadata_projection_if_dirty()?;
            self.inner.persist_volume_state()?;
        }

        let conn = self.inner.db.lock().expect("hub db");
        let server_epoch: Option<String> = conn
            .query_row(
                "SELECT value FROM hub_meta WHERE key = 'server_epoch'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| ApiError::internal(e.into()))?;
        let max_s: i64 = conn
            .query_row("SELECT COALESCE(MAX(seq), 0) FROM record_log", [], |r| {
                r.get(0)
            })
            .unwrap_or(0);
        let t_s: i64 = conn
            .query_row(
                "SELECT value FROM hub_meta WHERE key = 'tantivy_applied_seq'",
                [],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .ok()
            .flatten()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let a_s = AnalyticsStore::meta_i64(
            &analytics_db,
            &format!(
                "hub_analytics_applied_seq:{}",
                server_epoch.as_deref().unwrap_or("")
            ),
        )
        .unwrap_or(0);
        let projections_caught_up = t_s >= max_s && a_s >= max_s;

        let machine: Option<(String, u64, bool, Option<String>)> = conn
            .query_row(
                "SELECT incarnation, revision, deleted, group_name FROM machines WHERE machine_id = ?1",
                params![machine_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?.max(0) as u64,
                        row.get::<_, i64>(2)? != 0,
                        row.get::<_, Option<String>>(3)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| ApiError::internal(e.into()))?;
        if let Some(tok) = token
            && tok.role == TokenRole::Sandbox
            && let Some((_, _, _, ref existing_group)) = machine
            && !tok.allows_push(machine_id, existing_group.as_deref())
        {
            return Err(ApiError::forbidden(format!(
                "sandbox token {:?} cannot inspect push state for machine {machine_id} (group {existing_group:?})",
                tok.name
            )));
        }
        let op_applied = if let Some(oid) = op_id.map(str::trim).filter(|s| !s.is_empty()) {
            conn.query_row(
                "SELECT response_json FROM applied_ops WHERE op_kind = 'push' AND op_id = ?1 AND machine_id = ?2",
                params![oid, machine_id],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(|e| ApiError::internal(e.into()))?
            .and_then(|json| serde_json::from_str::<HubPushResponse>(&json).ok())
        } else {
            None
        };
        let exists = machine.as_ref().is_some_and(|(_, _, del, _)| !*del);
        let deleted = machine.as_ref().is_some_and(|(_, _, del, _)| *del);
        Ok(PushStateResponse {
            server_epoch,
            exists,
            deleted,
            incarnation: machine.as_ref().map(|(inc, _, _, _)| inc.clone()),
            revision: machine.map(|(_, rev, _, _)| rev).unwrap_or(0),
            op_applied,
            projections_caught_up,
        })
    }

    fn reserve_blobs(&self, shas: &[String]) -> Result<(), ApiError> {
        if shas.is_empty() {
            return Ok(());
        }
        let now = super::now_ms();
        let expires = now.saturating_add(ORPHAN_UPLOAD_GRACE_MS);
        // Serialize SQLite writes & WAL truncation under `write_lock` when volume sync is enabled
        // so reservations can NEVER race with an in-flight Modal `volume.commit()`.
        let _vol_guard =
            volume_sync_enabled().then(|| self.inner.write_lock.lock().expect("hub write lock"));
        let mut conn = self.inner.db.lock().expect("hub db");
        let tx = conn
            .transaction()
            .map_err(|e| ApiError::internal(e.into()))?;
        tx.execute(
            "DELETE FROM blob_reservations WHERE expires_ms <= ?1",
            params![now],
        )
        .map_err(|e| ApiError::internal(e.into()))?;
        for sha in shas {
            if validate_sha256(sha).is_ok() {
                tx.execute(
                    "INSERT INTO blob_reservations (sha256, expires_ms) VALUES (?1, ?2)
                     ON CONFLICT(sha256) DO UPDATE SET expires_ms = MAX(blob_reservations.expires_ms, excluded.expires_ms)",
                    params![sha, expires],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            }
        }
        tx.commit().map_err(|e| ApiError::internal(e.into()))?;
        if volume_sync_enabled() {
            checkpoint_sqlite_conn(&conn, "hub.sqlite")?;
        }
        Ok(())
    }

    fn auth(&self, headers: &HeaderMap) -> Result<Option<TokenRecord>, ApiError> {
        if !self.inner.auth_enabled {
            return Ok(None);
        }
        let header = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or_else(|| ApiError::unauthorized("missing Bearer token"))?;
        if let Some(expected) = env_bootstrap_token()
            && constant_time_token_eq(header, &expected)
        {
            return Ok(Some(TokenRecord {
                id: "bootstrap".to_string(),
                name: "bootstrap-admin".to_string(),
                role: TokenRole::Admin,
                group: None,
                machine_id: None,
                created_ms: 0,
                last_used_ms: None,
                revoked_ms: None,
            }));
        }
        let _vol_guard =
            volume_sync_enabled().then(|| self.inner.write_lock.lock().expect("hub write lock"));
        let conn = self.inner.db.lock().expect("hub db");
        let (token, touched) = authenticate_token_with_touch(&conn, header)
            .map_err(ApiError::internal)?
            .ok_or_else(|| ApiError::unauthorized("invalid or revoked token"))?;
        if volume_sync_enabled() && touched {
            checkpoint_sqlite_conn(&conn, "hub.sqlite")?;
        }
        Ok(Some(token))
    }

    fn check_blobs(&self, sha256s: &[String]) -> Result<Vec<String>, ApiError> {
        for sha in sha256s {
            validate_sha256(sha).map_err(ApiError::bad_request)?;
        }
        // Reserve checked SHAs BEFORE checking disk so GC cannot sweep a reused blob between
        // check_blobs and commit!
        self.reserve_blobs(sha256s)?;
        let mut missing = Vec::new();
        for sha in sha256s {
            let path = self.blob_path(sha).map_err(ApiError::bad_request)?;
            if !path.is_file() {
                missing.push(sha.clone());
            }
        }
        Ok(missing)
    }

    fn put_blob(&self, sha256: &str, compressed: &[u8]) -> Result<(), ApiError> {
        let path = self.blob_path(sha256).map_err(ApiError::bad_request)?;
        // Verify decompressed SHA-256 matches the content-addressed name before persisting (with a
        // strict decompression ceiling to stop zstd bombs).
        let raw = super::decode_zstd_bounded(compressed, MAX_HUB_BODY_BYTES)
            .map_err(|error| ApiError::bad_request(anyhow!("invalid zstd blob: {error}")))?;
        let actual = super::sha256_hex(&raw);
        if actual != sha256 {
            return Err(ApiError::bad_request(anyhow!(
                "blob sha256 mismatch: URL says {sha256}, content hashed to {actual}"
            )));
        }
        self.reserve_blobs(&[sha256.to_string()])?;
        if !path.is_file() {
            let parent = path.parent().expect("blob parent");
            fs::create_dir_all(parent).map_err(|e| ApiError::internal(e.into()))?;
            let mut tmp = tempfile::NamedTempFile::new_in(parent)
                .map_err(|e| ApiError::internal(e.into()))?;
            tmp.write_all(compressed)
                .map_err(|e| ApiError::internal(e.into()))?;
            tmp.as_file()
                .sync_all()
                .map_err(|e| ApiError::internal(e.into()))?;
            if let Err(err) = tmp.persist_noclobber(&path)
                && err.error.kind() != std::io::ErrorKind::AlreadyExists
            {
                return Err(ApiError::internal(err.error.into()));
            }
        }
        if let Some(mirror) = &self.inner.mirror {
            let key = format!("hub-blobs/{sha256}.zst");
            let _ = mirror.put(&key, compressed.to_vec());
        }
        Ok(())
    }

    fn get_blob(&self, sha256: &str) -> Result<Vec<u8>, ApiError> {
        let path = self.blob_path(sha256).map_err(ApiError::bad_request)?;
        match fs::read(&path) {
            Ok(bytes) => Ok(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Err(ApiError::not_found(format!("blob {sha256} not found")))
            }
            Err(error) => Err(ApiError::internal(error.into())),
        }
    }

    async fn enqueue_push(
        &self,
        req: HubPushRequest,
        token: Option<TokenRecord>,
    ) -> Result<HubPushResponse, ApiError> {
        crate::machine_identity::validate_machine_id(&req.machine_id)
            .map_err(ApiError::bad_request)?;
        let tx_chan = self
            .push_tx
            .lock()
            .expect("push_tx")
            .clone()
            .ok_or_else(|| ApiError::service_unavailable("hub is shutting down or catalog-only"))?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            tx_chan
                .send(PushJob {
                    req,
                    token,
                    reply: tx,
                })
                .is_ok()
        })
        .await
        .map_err(|e| ApiError::internal(anyhow!("enqueue push task join: {e}")))?
        .then_some(())
        .ok_or_else(|| ApiError::service_unavailable("hub commit worker stopped"))?;
        rx.await
            .map_err(|_| ApiError::service_unavailable("hub commit worker dropped reply"))?
    }

    fn handle_rpc(&self, body: &[u8]) -> Result<Vec<u8>, ApiError> {
        let mut config = UserConfig {
            auto_index_on_search: Some(false),
            ..UserConfig::default()
        };
        config.sync.auto_federate = Some(false);
        crate::machine::handle_hub_rpc(&self.inner.hub_paths, &config, body)
            .map_err(ApiError::internal)
    }

    fn handle_search(&self, req: HubSearchRequest) -> Result<RemoteSearchReport, ApiError> {
        let machine_meta: HashMap<String, (String, Option<String>)>;
        let session_scope: Option<Vec<SessionScopeKey>>;

        {
            let conn = self.inner.db.lock().expect("hub db");
            let mut stmt = conn
                .prepare("SELECT machine_id, label, group_name FROM machines WHERE deleted = 0")
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                    ))
                })
                .map_err(|e| ApiError::internal(e.into()))?;
            let mut map = HashMap::new();
            for row in rows {
                let (id, label, group) = row.map_err(|e| ApiError::internal(e.into()))?;
                map.insert(id, (label, group));
            }
            machine_meta = map;

            if !req.machines.is_empty() || req.group.is_some() {
                let matching_machines: HashSet<String> = machine_meta
                    .iter()
                    .filter(|(id, (label, group))| {
                        if let Some(g) = &req.group
                            && group.as_deref() != Some(g.as_str())
                        {
                            return false;
                        }
                        if !req.machines.is_empty()
                            && !req.machines.iter().any(|sel| {
                                id.eq_ignore_ascii_case(sel) || label.eq_ignore_ascii_case(sel)
                            })
                        {
                            return false;
                        }
                        true
                    })
                    .map(|(id, _)| id.clone())
                    .collect();

                if matching_machines.is_empty() {
                    return Ok(RemoteSearchReport {
                        hits: Vec::new(),
                        machines: Vec::new(),
                        warnings: Vec::new(),
                    });
                }

                let mut scopes = Vec::new();
                let mut sstmt = conn
                    .prepare("SELECT machine_id, source, session_id, files_json FROM sessions")
                    .map_err(|e| ApiError::internal(e.into()))?;
                let srows = sstmt
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, String>(3)?,
                        ))
                    })
                    .map_err(|e| ApiError::internal(e.into()))?;
                for srow in srows {
                    let (mid, src, sid, files_json) =
                        srow.map_err(|e| ApiError::internal(e.into()))?;
                    if !matching_machines.contains(&mid) {
                        continue;
                    }
                    let Some(kind) = SourceKind::from_label(&src) else {
                        continue;
                    };
                    let files: Vec<ArchivedFile> =
                        serde_json::from_str(&files_json).unwrap_or_default();
                    for file in files {
                        scopes.push(SessionScopeKey {
                            source: kind,
                            session_id: sid.clone(),
                            source_path: encode_hub_path(&mid, &file.origin_path),
                        });
                    }
                }
                session_scope = Some(scopes);
            } else {
                session_scope = None;
            }
        }

        let index =
            SearchIndex::open_or_create(&self.inner.index_dir).map_err(ApiError::internal)?;
        let query_options = QueryOptions {
            query: req.query,
            project: req.project,
            roles: req.roles,
            tool: req.tool,
            session_id: req.session_id,
            session_scope,
            source: req.source,
            since: req.since,
            until: req.until,
            limit: req.limit.max(1),
        };
        let results = index.search(&query_options).map_err(ApiError::internal)?;

        let mut hit_counts: HashMap<String, usize> = HashMap::new();
        let mut hits = Vec::with_capacity(results.len());
        for (score, mut record) in results {
            let (machine_id, origin_path) = decode_hub_path(&record.source_path);
            record.source_path = origin_path;
            let (label, group) = machine_meta
                .get(&machine_id)
                .cloned()
                .unwrap_or_else(|| (machine_id.clone(), None));
            *hit_counts.entry(machine_id.clone()).or_default() += 1;
            hits.push(RemoteSearchHit {
                machine_id,
                machine_label: label,
                group,
                score,
                record,
            });
        }

        let machines: Vec<MachineSearchSummary> = hit_counts
            .into_iter()
            .map(|(machine_id, count)| {
                let (label, group) = machine_meta
                    .get(&machine_id)
                    .cloned()
                    .unwrap_or_else(|| (machine_id.clone(), None));
                MachineSearchSummary {
                    machine_id,
                    label,
                    group,
                    hits: count,
                }
            })
            .collect();

        Ok(RemoteSearchReport {
            hits,
            machines,
            warnings: Vec::new(),
        })
    }

    fn handle_sessions(
        &self,
        query: HubSessionsQuery,
    ) -> Result<Vec<RemoteSessionEntry>, ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        let mut stmt = conn
            .prepare(
                "SELECT s.machine_id, m.label, m.group_name, m.ephemeral,
                        s.source, s.session_id, s.title, s.project, s.cwd,
                        s.started_at, s.last_at, s.message_count, s.raw_bytes, s.files_json
                 FROM sessions s
                 JOIN machines m ON m.machine_id = s.machine_id
                 WHERE m.deleted = 0
                 ORDER BY s.last_at DESC, s.session_id ASC",
            )
            .map_err(|e| ApiError::internal(e.into()))?;

        let source_filter: Option<String> = query
            .source
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());
        let project_needle = query.project.as_deref().map(str::to_ascii_lowercase);
        let limit = query.limit.unwrap_or(30);

        let rows = stmt
            .query_map([], |row| {
                let files_json: String = row.get(13)?;
                let files: Vec<ArchivedFile> =
                    serde_json::from_str(&files_json).unwrap_or_default();
                Ok(RemoteSessionEntry {
                    machine_id: row.get(0)?,
                    machine_label: row.get(1)?,
                    group: row.get(2)?,
                    ephemeral: row.get::<_, i64>(3)? != 0,
                    source: row.get(4)?,
                    session_id: row.get(5)?,
                    title: row.get(6)?,
                    project: row.get(7)?,
                    cwd: row.get(8)?,
                    started_at: row.get::<_, i64>(9)?.max(0) as u64,
                    last_at: row.get::<_, i64>(10)?.max(0) as u64,
                    message_count: row.get::<_, i64>(11)?.max(0) as u64,
                    files: files.len(),
                    raw_bytes: row.get::<_, i64>(12)?.max(0) as u64,
                })
            })
            .map_err(|e| ApiError::internal(e.into()))?;

        let mut out = Vec::new();
        for row in rows {
            let entry = row.map_err(|e| ApiError::internal(e.into()))?;
            if let Some(m) = &query.machine
                && !entry.machine_id.eq_ignore_ascii_case(m)
                && !entry.machine_label.eq_ignore_ascii_case(m)
            {
                continue;
            }
            if let Some(g) = &query.group
                && entry.group.as_deref() != Some(g.as_str())
            {
                continue;
            }
            if let Some(sf) = &source_filter
                && !entry.source.eq_ignore_ascii_case(sf)
            {
                continue;
            }
            if let Some(needle) = &project_needle
                && !entry
                    .project
                    .as_deref()
                    .is_some_and(|p| p.to_ascii_lowercase().contains(needle))
            {
                continue;
            }
            out.push(entry);
            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    fn handle_machines(&self, query: HubMachinesQuery) -> Result<MachinesReport, ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        let mut stmt = conn
            .prepare(
                "SELECT m.machine_id, m.label, m.group_name, m.ephemeral, m.updated_ms,
                        COUNT(s.session_id), COALESCE(SUM(s.raw_bytes), 0)
                 FROM machines m
                 LEFT JOIN sessions s ON s.machine_id = m.machine_id
                 WHERE m.deleted = 0
                 GROUP BY m.machine_id
                 ORDER BY m.updated_ms DESC",
            )
            .map_err(|e| ApiError::internal(e.into()))?;

        let expand = query.expand.unwrap_or(false);
        let mut machines = Vec::new();
        let mut grouped: BTreeMap<String, GroupRow> = BTreeMap::new();

        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, i64>(3)? != 0,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?.max(0) as usize,
                    row.get::<_, i64>(6)?.max(0) as u64,
                ))
            })
            .map_err(|e| ApiError::internal(e.into()))?;

        for row in rows {
            let (machine_id, label, group, ephemeral, updated_ms, sessions, raw_bytes) =
                row.map_err(|e| ApiError::internal(e.into()))?;
            if let Some(g) = &query.group
                && group.as_deref() != Some(g.as_str())
            {
                continue;
            }
            if ephemeral && !expand {
                let gname = group.clone().unwrap_or_else(|| "ephemeral".to_string());
                let entry = grouped.entry(gname.clone()).or_insert(GroupRow {
                    group: gname,
                    machines: 0,
                    sessions: 0,
                    raw_bytes: 0,
                    newest_updated_ms: 0,
                });
                entry.machines += 1;
                entry.sessions += sessions;
                entry.raw_bytes += raw_bytes;
                entry.newest_updated_ms = entry.newest_updated_ms.max(updated_ms);
            } else {
                machines.push(MachineRow {
                    machine_id,
                    label,
                    group,
                    ephemeral,
                    updated_ms,
                    sessions,
                    raw_bytes,
                });
            }
        }

        Ok(MachinesReport {
            machines,
            ephemeral_groups: grouped.into_values().collect(),
        })
    }

    fn handle_session_files(
        &self,
        session_id: Option<&str>,
        machine: Option<&str>,
        group: Option<&str>,
    ) -> Result<Vec<HubSessionMatch>, ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        let mut stmt = conn
            .prepare(
                "SELECT s.machine_id, m.label, m.group_name,
                        s.source, s.session_id, s.title, s.project, s.cwd,
                        s.conversation_kind, s.parent_session_id,
                        s.started_at, s.last_at, s.message_count, s.files_json
                 FROM sessions s
                 JOIN machines m ON m.machine_id = s.machine_id
                 WHERE m.deleted = 0",
            )
            .map_err(|e| ApiError::internal(e.into()))?;

        let rows = stmt
            .query_map([], |row| {
                let files_json: String = row.get(13)?;
                let files: Vec<ArchivedFile> =
                    serde_json::from_str(&files_json).unwrap_or_default();
                Ok(HubSessionMatch {
                    machine_id: row.get(0)?,
                    machine_label: row.get(1)?,
                    group: row.get(2)?,
                    session: ArchivedSession {
                        source: row.get(3)?,
                        session_id: row.get(4)?,
                        title: row.get(5)?,
                        project: row.get(6)?,
                        repo_project: None,
                        git_root: None,
                        git_common_dir: None,
                        cwd: row.get(7)?,
                        conversation_kind: row.get(8)?,
                        parent_session_id: row.get(9)?,
                        started_at: row.get::<_, i64>(10)?.max(0) as u64,
                        last_at: row.get::<_, i64>(11)?.max(0) as u64,
                        message_count: row.get::<_, i64>(12)?.max(0) as u64,
                        files,
                    },
                })
            })
            .map_err(|e| ApiError::internal(e.into()))?;

        let mut matches = Vec::new();
        for row in rows {
            let item = row.map_err(|e| ApiError::internal(e.into()))?;
            if let Some(sid) = session_id
                && item.session.session_id != sid
            {
                continue;
            }
            if let Some(m) = machine
                && !item.machine_id.eq_ignore_ascii_case(m)
                && !item.machine_label.eq_ignore_ascii_case(m)
            {
                continue;
            }
            if let Some(g) = group
                && item.group.as_deref() != Some(g)
            {
                continue;
            }
            matches.push(item);
        }
        Ok(matches)
    }

    fn handle_prune(&self, req: HubPruneRequest) -> Result<PruneReport, ApiError> {
        if req.machine.as_deref().is_some_and(|m| m.trim().is_empty()) {
            return Err(ApiError::bad_request(anyhow!(
                "machine selector cannot be empty"
            )));
        }
        if req.group.as_deref().is_some_and(|g| g.trim().is_empty()) {
            return Err(ApiError::bad_request(anyhow!(
                "group selector cannot be empty"
            )));
        }

        let _write_guard = self.inner.write_lock.lock().expect("hub write lock");
        let op_id = match req.op_id {
            Some(ref raw) if raw.trim().is_empty() => {
                return Err(ApiError::bad_request(anyhow!(
                    "op_id cannot be blank or whitespace"
                )));
            }
            Some(raw) => Some(raw.trim().to_string()),
            None => None,
        };
        if let Some(ref oid) = op_id
            && !req.dry_run
        {
            let cached: Option<String> = {
                let conn = self.inner.db.lock().expect("hub db");
                conn.query_row(
                    "SELECT response_json FROM applied_ops WHERE op_id = ?1 AND op_kind = 'prune'",
                    params![oid],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ApiError::internal(e.into()))?
            };
            if let Some(json) = cached
                && let Ok(report) = serde_json::from_str::<PruneReport>(&json)
            {
                self.inner.catch_up_projections_locked()?;
                self.inner.sync_session_metadata_projection_if_dirty()?;
                self.inner.persist_volume_state()?;
                return Ok(report);
            }
        }

        let mut report = PruneReport {
            dry_run: req.dry_run,
            ..Default::default()
        };

        if req.sweep_orphans {
            let now = super::now_ms();
            let grace_ms = if req.force_sweep {
                0
            } else {
                ORPHAN_UPLOAD_GRACE_MS
            };
            let (live_shas, reserved_shas) = {
                let conn = self.inner.db.lock().expect("hub db");
                (
                    HubInner::collect_live_shas(&conn)?,
                    HubInner::collect_reserved_shas(&conn, now)?,
                )
            };
            let mut candidates: Vec<(String, PathBuf)> = Vec::new();
            if self.inner.blobs_dir.is_dir() {
                for entry in walkdir::WalkDir::new(&self.inner.blobs_dir)
                    .into_iter()
                    .filter_map(Result::ok)
                {
                    if !entry.file_type().is_file() {
                        continue;
                    }
                    let Some(name) = entry.file_name().to_str() else {
                        continue;
                    };
                    let Some(sha) = name.strip_suffix(".zst") else {
                        continue;
                    };
                    if live_shas.contains(sha) || (!req.force_sweep && reserved_shas.contains(sha))
                    {
                        continue;
                    }
                    if grace_ms > 0
                        && let Ok(meta) = entry.metadata()
                        && let Ok(modified) = meta.modified()
                        && let Ok(dur) = modified.duration_since(std::time::UNIX_EPOCH)
                        && now.saturating_sub(dur.as_millis() as i64) < grace_ms
                    {
                        continue;
                    }
                    candidates.push((sha.to_string(), entry.path().to_path_buf()));
                }
            }
            if !candidates.is_empty() {
                // Re-check liveness + reservations under DB lock right before unlinking!
                let check_now = super::now_ms();
                let conn = self.inner.db.lock().expect("hub db");
                let confirmed_live = HubInner::collect_live_shas(&conn)?;
                let confirmed_reserved = HubInner::collect_reserved_shas(&conn, check_now)?;
                for (sha, path) in candidates {
                    if confirmed_live.contains(&sha)
                        || (!req.force_sweep && confirmed_reserved.contains(&sha))
                    {
                        continue;
                    }
                    if !req.dry_run {
                        if fs::remove_file(&path).is_ok() {
                            report.objects_deleted += 1;
                        }
                    } else {
                        report.objects_deleted += 1;
                    }
                }
            }
            if let Some(ref oid) = op_id
                && !req.dry_run
            {
                let conn = self.inner.db.lock().expect("hub db");
                let resp_json =
                    serde_json::to_string(&report).map_err(|e| ApiError::internal(e.into()))?;
                conn.execute(
                    "INSERT OR IGNORE INTO applied_ops(op_kind, op_id, machine_id, response_json, created_ms)
                     VALUES('prune', ?1, NULL, ?2, ?3)",
                    params![oid, resp_json, super::now_ms()],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            }
            if !req.dry_run {
                self.inner.volume_dirty.store(true, Ordering::Release);
                self.inner.persist_volume_state()?;
            }
            return Ok(report);
        }

        let has_selector = req.machine.is_some()
            || req.group.is_some()
            || req.older_than_days.is_some()
            || req.ephemeral_only;
        if !has_selector {
            return Err(ApiError::bad_request(anyhow!(
                "prune requires at least one selector (--machine, --group, --older-than-days, --ephemeral-only, or --sweep-orphans)"
            )));
        }

        let now = super::now_ms();
        let cutoff_ms = match req.older_than_days {
            Some(days) => {
                let delta_ms = i64::try_from(days)
                    .ok()
                    .and_then(|d| d.checked_mul(86_400_000))
                    .ok_or_else(|| {
                        ApiError::bad_request(anyhow!("older_than_days value {days} overflows"))
                    })?;
                Some(now.saturating_sub(delta_ms))
            }
            None => None,
        };

        struct MachineCandidate {
            id: String,
            label: String,
            group: Option<String>,
            ephemeral: bool,
            deleted: bool,
            updated_ms: i64,
        }
        let passes_filters = |m: &MachineCandidate| -> bool {
            if req.ephemeral_only && !m.ephemeral {
                return false;
            }
            if let Some(g) = &req.group
                && m.group.as_deref() != Some(g.as_str())
            {
                return false;
            }
            if let Some(cutoff) = cutoff_ms
                && m.updated_ms > cutoff
            {
                return false;
            }
            true
        };

        struct PruneVictim {
            machine_id: String,
            session_count: usize,
        }
        let victims: Vec<PruneVictim> = {
            let conn = self.inner.db.lock().expect("hub db");
            // Load ALL machines (including `deleted = 1` tombstones) so exact `machine_id` lookup
            // sees already-pruned machine IDs and NEVER falls through to another machine's label!
            let mut stmt = conn
                .prepare(
                    "SELECT machine_id, label, group_name, ephemeral, deleted, updated_ms FROM machines",
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            let mrows: Vec<MachineCandidate> = stmt
                .query_map([], |row| {
                    Ok(MachineCandidate {
                        id: row.get(0)?,
                        label: row.get(1)?,
                        group: row.get(2)?,
                        ephemeral: row.get::<_, i64>(3)? != 0,
                        deleted: row.get::<_, i64>(4)? != 0,
                        updated_ms: row.get(5)?,
                    })
                })
                .map_err(|e| ApiError::internal(e.into()))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| ApiError::internal(e.into()))?;

            // Resolve exact case-sensitive `machine_id` GLOBALLY (across live AND tombstoned IDs!)
            // before label matching so an excluded or already-pruned ID never hits a label!
            let selected_ids: Vec<String> = if let Some(m) = &req.machine {
                if let Some(exact) = mrows.iter().find(|row| row.id == *m) {
                    if !exact.deleted && passes_filters(exact) {
                        vec![exact.id.clone()]
                    } else {
                        Vec::new()
                    }
                } else {
                    let matched: Vec<String> = mrows
                        .iter()
                        .filter(|row| {
                            !row.deleted
                                && passes_filters(row)
                                && (row.id.eq_ignore_ascii_case(m)
                                    || row.label.eq_ignore_ascii_case(m))
                        })
                        .map(|row| row.id.clone())
                        .collect();
                    if matched.len() > 1 {
                        return Err(ApiError::bad_request(anyhow!(
                            "ambiguous machine selector {m:?} matched {} machines ({}); specify an exact machine_id",
                            matched.len(),
                            matched.join(", ")
                        )));
                    }
                    matched
                }
            } else {
                mrows
                    .iter()
                    .filter(|row| !row.deleted && passes_filters(row))
                    .map(|row| row.id.clone())
                    .collect()
            };

            let mut out = Vec::new();
            for id in selected_ids {
                let count: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM sessions WHERE machine_id = ?1",
                        params![id],
                        |r| r.get(0),
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                out.push(PruneVictim {
                    machine_id: id,
                    session_count: count.max(0) as usize,
                });
            }
            out
        };

        for victim in &victims {
            report.objects_deleted += victim.session_count;
            report.machines_deleted.push(victim.machine_id.clone());
        }

        let mut pruned_mirror_keys: Vec<String> = Vec::new();
        if !req.dry_run {
            // Commit authoritative SQLite deletions + record_log deletion tombstones + idempotent
            // prune receipt in ONE transaction, then drive Tantivy + Analytics from the journal!
            let empty_zst =
                zstd::encode_all(&b"[]"[..], 3).map_err(|e| ApiError::internal(e.into()))?;
            {
                let mut conn = self.inner.db.lock().expect("hub db");
                let tx = conn
                    .transaction()
                    .map_err(|e| ApiError::internal(e.into()))?;
                for victim in &victims {
                    // Delete all historical `record_log` transcript payloads for the pruned
                    // machine BEFORE inserting the single deletion tombstone row so pruned
                    // transcripts are no longer readable from `GET /v1/records?since=0`!
                    tx.execute(
                        "DELETE FROM record_log WHERE machine_id = ?1",
                        params![victim.machine_id],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                    tx.execute(
                        "INSERT INTO record_log (machine_id, source, session_id, cwd, incremental, deleted, previous_paths_json, records_zst, created_ms)
                         VALUES (?1, '', '', NULL, 0, 1, '[]', ?2, ?3)",
                        params![victim.machine_id, empty_zst, now],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                    tx.execute(
                        "DELETE FROM session_projects WHERE machine_id = ?1",
                        params![victim.machine_id],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                    tx.execute(
                        "DELETE FROM session_tags WHERE machine_id = ?1",
                        params![victim.machine_id],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                    tx.execute(
                        "DELETE FROM usage_rollups WHERE machine_id = ?1",
                        params![victim.machine_id],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                    tx.execute(
                        "DELETE FROM artifacts WHERE machine_id = ?1",
                        params![victim.machine_id],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                    tx.execute(
                        "DELETE FROM sessions WHERE machine_id = ?1",
                        params![victim.machine_id],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                    // Retain a durable machine deletion tombstone (advancing `revision`) and keep
                    // historical `applied_ops` so delayed initial pushes can NEVER resurrect a
                    // pruned machine!
                    tx.execute(
                        "UPDATE machines SET deleted = 1, revision = revision + 1, deleted_at_ms = ?1, updated_ms = ?1
                         WHERE machine_id = ?2",
                        params![now, victim.machine_id],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                    pruned_mirror_keys.push(super::manifest::manifest_key(&victim.machine_id));
                }
                if let Some(ref oid) = op_id {
                    let resp_json =
                        serde_json::to_string(&report).map_err(|e| ApiError::internal(e.into()))?;
                    tx.execute(
                        "INSERT OR IGNORE INTO applied_ops(op_kind, op_id, machine_id, response_json, created_ms)
                         VALUES('prune', ?1, NULL, ?2, ?3)",
                        params![oid, resp_json, now],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                }
                tx.commit().map_err(|e| ApiError::internal(e.into()))?;
            }
            self.inner.volume_dirty.store(true, Ordering::Release);
            if !victims.is_empty() {
                self.inner.catch_up_projections_locked()?;
            }
            self.inner.sync_session_metadata_projection_if_dirty()?;
            self.inner.persist_volume_state()?;
        }

        drop(_write_guard);
        if let Some(mirror) = &self.inner.mirror {
            for key in pruned_mirror_keys {
                let _ = mirror.delete(&key);
            }
        }

        Ok(report)
    }

    fn handle_records(&self, query: HubRecordLogQuery) -> Result<HubRecordLogResponse, ApiError> {
        let limit = query.limit.unwrap_or(64).clamp(1, 256);
        // Never expose `record_log` sequences above `durable_record_seq` (which only advances AFTER
        // `persist_volume_state()` confirms WAL checkpoint + Modal volume commit!).
        let durable_max = self.inner.durable_record_seq.load(Ordering::Acquire);
        let (raw_rows, server_epoch) = {
            let conn = self.inner.db.lock().expect("hub db");
            let server_epoch: Option<String> = conn
                .query_row(
                    "SELECT value FROM hub_meta WHERE key = 'server_epoch'",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .unwrap_or(None);
            let mut stmt = conn
                .prepare(
                    "SELECT seq, machine_id, source, session_id, cwd, incremental, deleted, previous_paths_json, records_zst
                     FROM record_log
                     WHERE seq > ?1 AND seq <= ?2
                     ORDER BY seq ASC
                     LIMIT ?3",
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map(
                    params![query.since, durable_max, (limit + 1) as i64],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, String>(3)?,
                            row.get::<_, Option<String>>(4)?,
                            row.get::<_, i64>(5)? != 0,
                            row.get::<_, i64>(6)? != 0,
                            row.get::<_, String>(7)?,
                            row.get::<_, Vec<u8>>(8)?,
                        ))
                    },
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(|e| ApiError::internal(e.into()))?);
            }
            (out, server_epoch)
        };

        // Decompress outside the DB lock and cap response payload at 16 MiB.
        let mut has_more = raw_rows.len() > limit;
        let capped_rows = if has_more {
            &raw_rows[..limit]
        } else {
            &raw_rows[..]
        };

        let mut next_seq = query.since;
        let mut total_bytes = 0usize;
        let mut entries = Vec::with_capacity(capped_rows.len());
        for (
            seq,
            machine_id,
            source,
            session_id,
            cwd,
            incremental,
            deleted,
            prev_paths_json,
            zst,
        ) in capped_rows
        {
            // Exact case-sensitive comparison so distinct machines `sb_1` and `SB_1` never mask each other!
            if query
                .exclude_machine
                .as_deref()
                .is_some_and(|ex| ex == machine_id)
            {
                next_seq = next_seq.max(*seq);
                continue;
            }
            let json_bytes = super::decode_zstd_bounded(zst.as_slice(), MAX_HUB_BODY_BYTES)
                .map_err(ApiError::internal)?;
            if !entries.is_empty() && total_bytes + json_bytes.len() > 16 * 1024 * 1024 {
                has_more = true;
                break;
            }
            total_bytes += json_bytes.len();
            next_seq = next_seq.max(*seq);
            let records: Vec<Record> = if *deleted {
                Vec::new()
            } else {
                serde_json::from_slice(&json_bytes).map_err(|e| ApiError::internal(e.into()))?
            };
            let previous_paths: Vec<String> = serde_json::from_str::<Vec<String>>(prev_paths_json)
                .unwrap_or_default()
                .into_iter()
                .map(|p| decode_hub_path(&p).1)
                .collect();
            entries.push(HubRecordLogEntry {
                seq: *seq,
                machine_id: machine_id.clone(),
                source: source.clone(),
                session_id: session_id.clone(),
                cwd: cwd.clone(),
                incremental: *incremental,
                deleted: *deleted,
                previous_paths,
                records,
            });
        }

        Ok(HubRecordLogResponse {
            entries,
            next_seq,
            has_more,
            server_epoch,
            head_seq: Some(durable_max),
        })
    }

    fn handle_metadata(&self) -> Result<HubMetadataResponse, ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        let mut projects = Vec::new();
        {
            let mut stmt = conn
                .prepare("SELECT machine_id, source, session_id, project, updated_at, deleted FROM session_projects ORDER BY machine_id, source, session_id")
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(SyncedProjectOverride {
                        machine_id: row.get(0)?,
                        source: row.get(1)?,
                        session_id: row.get(2)?,
                        project: row.get(3)?,
                        updated_at: row.get(4)?,
                        deleted: row.get::<_, i64>(5)? != 0,
                    })
                })
                .map_err(|e| ApiError::internal(e.into()))?;
            for r in rows {
                projects.push(r.map_err(|e| ApiError::internal(e.into()))?);
            }
        }
        let mut tags = Vec::new();
        {
            let mut stmt = conn
                .prepare("SELECT machine_id, source, session_id, tag, created_at, deleted FROM session_tags ORDER BY machine_id, source, session_id, tag")
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(SyncedSessionTag {
                        machine_id: row.get(0)?,
                        source: row.get(1)?,
                        session_id: row.get(2)?,
                        tag: row.get(3)?,
                        created_at: row.get(4)?,
                        deleted: row.get::<_, i64>(5)? != 0,
                    })
                })
                .map_err(|e| ApiError::internal(e.into()))?;
            for r in rows {
                tags.push(r.map_err(|e| ApiError::internal(e.into()))?);
            }
        }
        let mut usage_rollups = Vec::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT source, session_id, model, provider,
                            first_ts_ms, last_ts_ms, event_count,
                            raw_input, uncached_input, cache_read, cache_write,
                            output, reasoning, cost_usd
                     FROM usage_rollups
                     ORDER BY last_ts_ms DESC",
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(UsageRollupRow {
                        source: row.get(0)?,
                        session_id: row.get(1)?,
                        model: row.get(2)?,
                        provider: row.get(3)?,
                        first_ts_ms: row.get(4)?,
                        last_ts_ms: row.get(5)?,
                        event_count: row.get(6)?,
                        raw_input: row.get(7)?,
                        uncached_input: row.get(8)?,
                        cache_read: row.get(9)?,
                        cache_write: row.get(10)?,
                        output: row.get(11)?,
                        reasoning: row.get(12)?,
                        cost_usd: row.get(13)?,
                    })
                })
                .map_err(|e| ApiError::internal(e.into()))?;
            for r in rows {
                usage_rollups.push(r.map_err(|e| ApiError::internal(e.into()))?);
            }
        }
        let mut memories = Vec::new();
        let mut dreams = Vec::new();
        {
            let mut stmt = conn
                .prepare("SELECT machine_id, kind, sha256, updated_ms, json FROM artifacts ORDER BY updated_ms DESC")
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        SyncedArtifact {
                            sha256: row.get(2)?,
                            updated_ms: row.get(3)?,
                            json: row.get(4)?,
                        },
                    ))
                })
                .map_err(|e| ApiError::internal(e.into()))?;
            for r in rows {
                let (mid, kind, art) = r.map_err(|e| ApiError::internal(e.into()))?;
                if kind == "memory" {
                    memories.push((mid, art));
                } else if kind == "dream" {
                    dreams.push((mid, art));
                }
            }
        }
        Ok(HubMetadataResponse {
            session_meta: SessionMetaBundle { projects, tags },
            usage_rollups,
            memories,
            dreams,
        })
    }

    fn health(&self) -> Result<HubHealth, ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        let machines: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM machines WHERE deleted = 0",
                [],
                |row| row.get(0),
            )
            .map_err(|e| ApiError::internal(e.into()))?;
        let sessions: i64 = conn
            .query_row("SELECT COUNT(*) FROM sessions", [], |row| row.get(0))
            .map_err(|e| ApiError::internal(e.into()))?;
        let record_log_seq: i64 = conn
            .query_row("SELECT COALESCE(MAX(seq), 0) FROM record_log", [], |row| {
                row.get(0)
            })
            .map_err(|e| ApiError::internal(e.into()))?;
        let server_epoch: Option<String> = conn
            .query_row(
                "SELECT value FROM hub_meta WHERE key = 'server_epoch'",
                [],
                |row| row.get(0),
            )
            .optional()
            .unwrap_or(None);
        Ok(HubHealth {
            ok: true,
            version: env!("CARGO_PKG_VERSION").to_string(),
            backend: Some("memex-hub".to_string()),
            server_epoch,
            machines: machines.max(0) as usize,
            sessions: sessions.max(0) as usize,
            auth_enabled: self.inner.auth_enabled,
            record_log_seq,
            cas_generation: None,
            cas_segments: None,
        })
    }
}

pub fn build_router(hub: Hub) -> Router {
    Router::new()
        .route("/v1/health", get(api_health))
        .route("/v1/push/state", get(api_push_state))
        .route("/v1/blobs/check", post(api_check_blobs))
        .route("/v1/blobs/{sha256}", put(api_put_blob).get(api_get_blob))
        .route("/v1/vectors", get(api_list_vectors))
        .route("/v1/vectors/register", post(api_register_vector_shard))
        .route(
            "/v1/vectors/shards/{sha256}",
            put(api_put_vector_shard).get(api_get_vector_shard),
        )
        .route("/v1/push", post(api_push))
        .route("/v1/records", get(api_records))
        .route("/v1/metadata", get(api_metadata))
        .route("/v1/rpc", post(api_rpc))
        .route("/v1/search", post(api_search))
        .route("/v1/sessions", get(api_sessions))
        .route("/v1/sessions/files", get(api_session_files))
        .route("/v1/machines", get(api_machines))
        .route("/v1/prune", post(api_prune))
        .route("/v1/tokens", get(api_list_tokens).post(api_create_token))
        .route("/v1/tokens/{selector}", delete(api_revoke_token))
        .layer(DefaultBodyLimit::max(MAX_HUB_BODY_BYTES))
        .with_state(hub)
}

/// Handle returned by [`spawn_background`] that shuts down the hub server on drop.
pub struct RunningHub {
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Drop for RunningHub {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Spawn the hub HTTP server in a background thread (used by `memex daemon` when
/// `[sync] serve_listen` is configured). `hub` already owns `<hub_dir>/serve.lock` on
/// `HubInner`, which stays held until both the server and commit worker thread exit.
pub fn spawn_background(hub: Hub, listen: SocketAddr) -> Result<RunningHub> {
    if hub.inner._serve_lock.is_none() {
        bail!("cannot serve a hub opened in catalog-only mode");
    }
    let std_listener = std::net::TcpListener::bind(listen)
        .with_context(|| format!("bind sync hub on {listen}"))?;
    std_listener.set_nonblocking(true)?;
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let shutdown_hub = hub.clone();
    let handle = std::thread::Builder::new()
        .name("memex-sync-hub".to_string())
        .spawn(move || {
            super::store::block_on(async move {
                let Ok(listener) = tokio::net::TcpListener::from_std(std_listener) else {
                    return;
                };
                let router = build_router(hub);
                let _ = axum::serve(listener, router)
                    .with_graceful_shutdown(async move {
                        let _ = rx.await;
                    })
                    .await;
                let _ = shutdown_hub.shutdown_and_drain();
            });
        })
        .context("spawn background sync hub")?;
    Ok(RunningHub {
        shutdown: Some(tx),
        handle: Some(handle),
    })
}

fn checkpoint_sqlite_conn(conn: &Connection, label: &str) -> Result<(), ApiError> {
    let mut last_busy = 0i64;
    let mut last_log = 0i64;
    let mut last_checkpointed = 0i64;
    for attempt in 0..10 {
        let (busy, log, checkpointed): (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(|e| {
                ApiError::internal(anyhow!("SQLite WAL checkpoint failed for {label}: {e}"))
            })?;
        last_busy = busy;
        last_log = log;
        last_checkpointed = checkpointed;
        if busy == 0 && log == 0 {
            return Ok(());
        }
        if attempt < 9 {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
    Err(ApiError::internal(anyhow!(
        "SQLite WAL checkpoint incomplete for {label}: busy={last_busy}, log={last_log}, checkpointed={last_checkpointed}"
    )))
}

impl HubInner {
    /// Synchronize authoritative `session_projects` + `session_tags` from `hub.sqlite` into
    /// `session-metadata.sqlite` whenever `metadata_dirty` is set (covering fresh pushes,
    /// cached retries, and startup recovery).
    fn sync_session_metadata_projection_if_dirty(&self) -> Result<(), ApiError> {
        if !self.metadata_dirty.load(Ordering::Acquire) {
            return Ok(());
        }
        let bundle = {
            let conn = self.db.lock().expect("hub db");
            let mut p_stmt = conn
                .prepare(
                    "SELECT machine_id, source, session_id, project, updated_at, deleted
                     FROM session_projects",
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            let projects = p_stmt
                .query_map([], |row| {
                    Ok(SyncedProjectOverride {
                        machine_id: row.get(0)?,
                        source: row.get(1)?,
                        session_id: row.get(2)?,
                        project: row.get(3)?,
                        updated_at: row.get(4)?,
                        deleted: row.get::<_, i64>(5)? != 0,
                    })
                })
                .map_err(|e| ApiError::internal(e.into()))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| ApiError::internal(e.into()))?;

            let mut t_stmt = conn
                .prepare(
                    "SELECT machine_id, source, session_id, tag, created_at, deleted
                     FROM session_tags",
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            let tags = t_stmt
                .query_map([], |row| {
                    Ok(SyncedSessionTag {
                        machine_id: row.get(0)?,
                        source: row.get(1)?,
                        session_id: row.get(2)?,
                        tag: row.get(3)?,
                        created_at: row.get(4)?,
                        deleted: row.get::<_, i64>(5)? != 0,
                    })
                })
                .map_err(|e| ApiError::internal(e.into()))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| ApiError::internal(e.into()))?;
            SessionMetaBundle { projects, tags }
        };
        if !bundle.is_empty() {
            merge_session_meta(&self.hub_paths, &bundle).map_err(ApiError::internal)?;
        }
        self.metadata_dirty.store(false, Ordering::Release);
        Ok(())
    }

    fn load_machine_sessions_for_mirror(&self, machine_id: &str) -> Result<Vec<ArchivedSession>> {
        let conn = self.db.lock().expect("hub db");
        let mut stmt = conn.prepare(
            "SELECT source, session_id, title, project, cwd, conversation_kind, parent_session_id,
                    started_at, last_at, message_count, files_json
             FROM sessions
             WHERE machine_id = ?1
             ORDER BY last_at DESC, source ASC, session_id ASC",
        )?;
        let rows = stmt.query_map(params![machine_id], |row| {
            let files_json: String = row.get(10)?;
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, i64>(7)?.max(0) as u64,
                row.get::<_, i64>(8)?.max(0) as u64,
                row.get::<_, i64>(9)?.max(0) as u64,
                files_json,
            ))
        })?;
        let mut out = Vec::new();
        for r in rows {
            let (
                source,
                session_id,
                title,
                project,
                cwd,
                conversation_kind,
                parent_session_id,
                started_at,
                last_at,
                message_count,
                files_json,
            ) = r?;
            let files: Vec<ArchivedFile> =
                serde_json::from_str(&files_json).with_context(|| {
                    format!("corrupt files_json for mirror {machine_id}/{session_id}")
                })?;
            out.push(ArchivedSession {
                source,
                session_id,
                title,
                project,
                repo_project: None,
                git_root: None,
                git_common_dir: None,
                cwd,
                conversation_kind,
                parent_session_id,
                started_at,
                last_at,
                message_count,
                files,
            });
        }
        Ok(out)
    }

    fn checkpoint_all_sqlite(&self) -> Result<(), ApiError> {
        {
            let conn = self.db.lock().expect("hub db");
            checkpoint_sqlite_conn(&conn, "hub.sqlite")?;
        }
        let an_db = analytics_path(&self.hub_paths.state);
        if an_db.exists() {
            let conn = Connection::open(&an_db).map_err(|e| {
                ApiError::internal(anyhow!("open analytics.sqlite for checkpoint: {e}"))
            })?;
            conn.busy_timeout(std::time::Duration::from_secs(1))
                .map_err(|e| ApiError::internal(e.into()))?;
            checkpoint_sqlite_conn(&conn, "analytics.sqlite")?;
        }
        let meta_db = session_meta_path(&self.hub_paths.state);
        if meta_db.exists() {
            let conn = Connection::open(&meta_db).map_err(|e| {
                ApiError::internal(anyhow!("open session-metadata.sqlite for checkpoint: {e}"))
            })?;
            conn.busy_timeout(std::time::Duration::from_secs(1))
                .map_err(|e| ApiError::internal(e.into()))?;
            checkpoint_sqlite_conn(&conn, "session-metadata.sqlite")?;
        }
        Ok(())
    }

    fn notify_volume_commit_hook(&self) -> Result<(), ApiError> {
        let Some(url) = volume_commit_url() else {
            return Ok(());
        };
        // Bounded to 8s so Modal's 14s SIGTERM wait finishes cleanly inside its 30s `@modal.exit()`.
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(std::time::Duration::from_secs(8)))
            .http_status_as_error(false)
            .build()
            .new_agent();
        let mut req = agent.post(&url);
        if let Some(secret) = volume_commit_secret() {
            req = req.header("Authorization", &format!("Bearer {secret}"));
        }
        let mut resp = req.send_empty().map_err(|e| {
            ApiError::service_unavailable(format!("modal volume commit hook failed: {e}"))
        })?;
        let status = resp.status().as_u16();
        if (200..300).contains(&status) {
            return Ok(());
        }
        let body = resp.body_mut().read_to_string().unwrap_or_default();
        if status == 503 {
            return Err(ApiError::service_unavailable(format!(
                "modal volume commit rejected (503): {body}"
            )));
        }
        Err(ApiError::internal(anyhow!(
            "modal volume commit hook returned HTTP {status}: {body}"
        )))
    }

    fn persist_volume_state(&self) -> Result<(), ApiError> {
        if volume_sync_enabled() || volume_commit_url().is_some() {
            self.checkpoint_all_sqlite()?;
            self.notify_volume_commit_hook()?;
        }
        let max_seq: i64 = {
            let conn = self.db.lock().expect("hub db");
            conn.query_row("SELECT COALESCE(MAX(seq), 0) FROM record_log", [], |r| {
                r.get(0)
            })
            .unwrap_or(0)
        };
        self.durable_record_seq.store(max_seq, Ordering::Release);
        self.volume_dirty.store(false, Ordering::Release);
        Ok(())
    }
}

fn volume_sync_enabled() -> bool {
    std::env::var("MEMEX_SYNC_VOLUME_SYNC")
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

fn volume_commit_url() -> Option<String> {
    std::env::var("MEMEX_HUB_VOLUME_COMMIT_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn volume_commit_secret() -> Option<String> {
    std::env::var("MEMEX_HUB_VOLUME_COMMIT_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_bootstrap_token() -> Option<String> {
    std::env::var("MEMEX_HUB_BOOTSTRAP_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn constant_time_token_eq(a: &str, b: &str) -> bool {
    // Hash both inputs first so length differences never leak via timing, then compare with `subtle`.
    let da = Sha256::digest(a.as_bytes());
    let db = Sha256::digest(b.as_bytes());
    da.as_slice().ct_eq(db.as_slice()).unwrap_u8() == 1
}

pub fn serve_blocking(hub: Hub, listen: SocketAddr) -> Result<()> {
    if hub.inner._serve_lock.is_none() {
        bail!("cannot serve a hub opened in catalog-only mode");
    }
    let shutdown_hub = hub.clone();
    super::store::block_on(async move {
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .with_context(|| format!("bind sync hub on {listen}"))?;
        let router = build_router(hub);
        let serve_res = axum::serve(listener, router)
            .with_graceful_shutdown(wait_for_shutdown_signal())
            .await
            .context("serve sync hub");
        // Stop push admission, drain & join commit worker, then checkpoint + commit volume cleanly.
        let shutdown_res = shutdown_hub
            .shutdown_and_drain()
            .context("drain commit worker and checkpoint SQLite on shutdown");
        serve_res?;
        shutdown_res
    })
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn unauthorized(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            message: msg.into(),
        }
    }

    fn forbidden(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            message: msg.into(),
        }
    }

    fn bad_request(error: anyhow::Error) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: error.to_string(),
        }
    }

    fn not_found(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: msg.into(),
        }
    }

    fn conflict(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            message: msg.into(),
        }
    }

    fn service_unavailable(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: msg.into(),
        }
    }

    fn internal(error: anyhow::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: error.to_string(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(serde_json::json!({ "error": self.message })),
        )
            .into_response()
    }
}

async fn run_blocking<F, T>(f: F) -> Result<T, ApiError>
where
    F: FnOnce() -> Result<T, ApiError> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ApiError::internal(anyhow!("hub worker task join: {e}")))?
}

async fn api_health(State(hub): State<Hub>) -> Result<Json<HubHealth>, ApiError> {
    Ok(Json(run_blocking(move || hub.health()).await?))
}

#[derive(Debug, Deserialize)]
struct PushStateQuery {
    machine_id: String,
    #[serde(default)]
    op_id: Option<String>,
}

async fn api_push_state(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Query(query): Query<PushStateQuery>,
) -> Result<Json<PushStateResponse>, ApiError> {
    let resp = run_blocking(move || {
        let token = hub.auth(&headers)?;
        hub.push_state(&query.machine_id, query.op_id.as_deref(), token.as_ref())
    })
    .await?;
    Ok(Json(resp))
}

async fn api_check_blobs(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(req): Json<BlobCheckRequest>,
) -> Result<Json<BlobCheckResponse>, ApiError> {
    let missing = run_blocking(move || {
        let token = hub.auth(&headers)?;
        if let Some(t) = token
            && !t.role.can_push()
        {
            return Err(ApiError::forbidden("token does not have push permission"));
        }
        hub.check_blobs(&req.sha256s)
    })
    .await?;
    Ok(Json(BlobCheckResponse { missing }))
}

async fn api_put_blob(
    State(hub): State<Hub>,
    headers: HeaderMap,
    AxumPath(sha256): AxumPath<String>,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    run_blocking(move || {
        let token = hub.auth(&headers)?;
        if let Some(t) = token
            && !t.role.can_push()
        {
            return Err(ApiError::forbidden("token does not have push permission"));
        }
        hub.put_blob(&sha256, &body)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn api_get_blob(
    State(hub): State<Hub>,
    headers: HeaderMap,
    AxumPath(sha256): AxumPath<String>,
) -> Result<Bytes, ApiError> {
    let bytes = run_blocking(move || {
        let _ = hub.auth(&headers)?;
        hub.get_blob(&sha256)
    })
    .await?;
    Ok(Bytes::from(bytes))
}

async fn api_list_vectors(
    State(hub): State<Hub>,
    headers: HeaderMap,
) -> Result<Json<Vec<VectorShardRef>>, ApiError> {
    let shards = run_blocking(move || {
        let _ = hub.auth(&headers)?;
        hub.list_vector_shards()
    })
    .await?;
    Ok(Json(shards))
}

async fn api_register_vector_shard(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(shard): Json<VectorShardRef>,
) -> Result<Json<serde_json::Value>, ApiError> {
    run_blocking(move || {
        let token = hub.auth(&headers)?;
        if let Some(t) = token
            && !t.role.can_push()
        {
            return Err(ApiError::forbidden("token does not have push permission"));
        }
        hub.register_vector_shard(&shard)
    })
    .await?;
    Ok(Json(serde_json::json!({ "ok": true })))
}

async fn api_put_vector_shard(
    State(hub): State<Hub>,
    headers: HeaderMap,
    AxumPath(sha256): AxumPath<String>,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    run_blocking(move || {
        let token = hub.auth(&headers)?;
        if let Some(t) = token
            && !t.role.can_push()
        {
            return Err(ApiError::forbidden("token does not have push permission"));
        }
        hub.put_vector_shard(&sha256, &body)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn api_get_vector_shard(
    State(hub): State<Hub>,
    headers: HeaderMap,
    AxumPath(sha256): AxumPath<String>,
) -> Result<Bytes, ApiError> {
    let bytes = run_blocking(move || {
        let _ = hub.auth(&headers)?;
        hub.get_vector_shard(&sha256)
    })
    .await?;
    Ok(Bytes::from(bytes))
}

async fn api_push(
    State(hub): State<Hub>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<HubPushResponse>, ApiError> {
    let hub_for_parse = hub.clone();
    let (req, token) = run_blocking(move || {
        let token = hub_for_parse.auth(&headers)?;
        let is_zstd = headers
            .get(axum::http::header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|enc| enc.eq_ignore_ascii_case("zstd"));
        let json_bytes = if is_zstd {
            super::decode_zstd_bounded(body.as_ref(), MAX_HUB_BODY_BYTES)
                .map_err(|e| ApiError::bad_request(anyhow!("decompress push body: {e}")))?
        } else {
            body.to_vec()
        };
        let req: HubPushRequest = serde_json::from_slice(&json_bytes)
            .map_err(|e| ApiError::bad_request(anyhow!("parse push payload: {e}")))?;
        if let Some(ref t) = token
            && !t.allows_push(&req.machine_id, req.group.as_deref())
        {
            return Err(ApiError::forbidden(format!(
                "token {:?} is not allowed to push for machine {} (group {:?})",
                t.name, req.machine_id, req.group
            )));
        }
        Ok((req, token))
    })
    .await?;
    let resp = hub.enqueue_push(req, token).await?;
    Ok(Json(resp))
}

async fn api_metadata(
    State(hub): State<Hub>,
    headers: HeaderMap,
) -> Result<Json<HubMetadataResponse>, ApiError> {
    let resp = run_blocking(move || {
        let _ = hub.auth(&headers)?;
        hub.handle_metadata()
    })
    .await?;
    Ok(Json(resp))
}

async fn api_records(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Query(query): Query<HubRecordLogQuery>,
) -> Result<Json<HubRecordLogResponse>, ApiError> {
    let resp = run_blocking(move || {
        let _ = hub.auth(&headers)?;
        hub.handle_records(query)
    })
    .await?;
    Ok(Json(resp))
}

async fn api_rpc(
    State(hub): State<Hub>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Bytes, ApiError> {
    let resp = run_blocking(move || {
        let _ = hub.auth(&headers)?;
        hub.handle_rpc(&body)
    })
    .await?;
    Ok(Bytes::from(resp))
}

async fn api_search(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(req): Json<HubSearchRequest>,
) -> Result<Json<RemoteSearchReport>, ApiError> {
    let resp = run_blocking(move || {
        let _ = hub.auth(&headers)?;
        hub.handle_search(req)
    })
    .await?;
    Ok(Json(resp))
}

async fn api_sessions(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Query(query): Query<HubSessionsQuery>,
) -> Result<Json<Vec<RemoteSessionEntry>>, ApiError> {
    let resp = run_blocking(move || {
        let _ = hub.auth(&headers)?;
        hub.handle_sessions(query)
    })
    .await?;
    Ok(Json(resp))
}

#[derive(Debug, Default, Deserialize)]
struct SessionFilesQuery {
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    machine: Option<String>,
    #[serde(default)]
    group: Option<String>,
}

async fn api_session_files(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Query(query): Query<SessionFilesQuery>,
) -> Result<Json<Vec<HubSessionMatch>>, ApiError> {
    let resp = run_blocking(move || {
        let _ = hub.auth(&headers)?;
        hub.handle_session_files(
            query.session_id.as_deref(),
            query.machine.as_deref(),
            query.group.as_deref(),
        )
    })
    .await?;
    Ok(Json(resp))
}

async fn api_machines(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Query(query): Query<HubMachinesQuery>,
) -> Result<Json<MachinesReport>, ApiError> {
    let resp = run_blocking(move || {
        let _ = hub.auth(&headers)?;
        hub.handle_machines(query)
    })
    .await?;
    Ok(Json(resp))
}

async fn api_prune(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(req): Json<HubPruneRequest>,
) -> Result<Json<PruneReport>, ApiError> {
    let resp = run_blocking(move || {
        let token = hub.auth(&headers)?;
        if let Some(t) = token
            && !t.role.can_admin()
        {
            return Err(ApiError::forbidden("prune requires an admin token"));
        }
        hub.handle_prune(req)
    })
    .await?;
    Ok(Json(resp))
}

#[derive(Debug, Deserialize)]
struct CreateTokenRequest {
    name: String,
    #[serde(default)]
    role: Option<String>,
    #[serde(default)]
    group: Option<String>,
    #[serde(default)]
    machine_id: Option<String>,
}

async fn api_list_tokens(
    State(hub): State<Hub>,
    headers: HeaderMap,
) -> Result<Json<Vec<TokenRecord>>, ApiError> {
    let tokens = run_blocking(move || {
        let token = hub.auth(&headers)?;
        if let Some(t) = token
            && !t.role.can_admin()
        {
            return Err(ApiError::forbidden(
                "listing tokens requires an admin token",
            ));
        }
        hub.list_tokens().map_err(ApiError::internal)
    })
    .await?;
    Ok(Json(tokens))
}

async fn api_create_token(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(req): Json<CreateTokenRequest>,
) -> Result<Json<CreatedToken>, ApiError> {
    let created = run_blocking(move || {
        let token = hub.auth(&headers)?;
        if let Some(t) = token
            && !t.role.can_admin()
        {
            return Err(ApiError::forbidden(
                "creating tokens requires an admin token",
            ));
        }
        let role = match req.role.as_deref() {
            Some(raw) => TokenRole::parse(raw).map_err(ApiError::bad_request)?,
            None => TokenRole::Sandbox,
        };
        hub.create_token_api(
            &req.name,
            role,
            req.group.as_deref(),
            req.machine_id.as_deref(),
        )
    })
    .await?;
    Ok(Json(created))
}

async fn api_revoke_token(
    State(hub): State<Hub>,
    headers: HeaderMap,
    AxumPath(selector): AxumPath<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let revoked = run_blocking(move || {
        let token = hub.auth(&headers)?;
        if let Some(t) = token
            && !t.role.can_admin()
        {
            return Err(ApiError::forbidden(
                "revoking tokens requires an admin token",
            ));
        }
        hub.revoke_token_api(&selector)
    })
    .await?;
    Ok(Json(serde_json::json!({ "revoked": revoked })))
}

fn validate_sha256(sha: &str) -> Result<()> {
    if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("invalid sha256 {sha:?}");
    }
    Ok(())
}

pub(crate) fn encode_hub_path(machine_id: &str, origin_path: &str) -> String {
    format!("{HUB_PATH_PREFIX}{machine_id}/{origin_path}")
}

pub(crate) fn decode_hub_path(encoded: &str) -> (String, String) {
    if let Some(rest) = encoded.strip_prefix(HUB_PATH_PREFIX)
        && let Some((machine_id, origin_path)) = rest.split_once('/')
    {
        return (machine_id.to_string(), origin_path.to_string());
    }
    ("unknown".to_string(), encoded.to_string())
}
