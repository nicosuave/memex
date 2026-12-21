//! Running Memex Sync Hub (`memex sync serve`): one lightweight process holding a single
//! unified Tantivy search index, SQLite session/token catalog + append-only `record_log`, and
//! content-addressed zstd chunk/blob store — with optional S3/`file://` backup mirroring.
//!
//! Hundreds of ephemeral sandboxes push append-only byte/record deltas directly to this process
//! and search one global corpus in < 15 ms with per-sandbox revocable bearer tokens; persistent
//! workstations can additionally pull `GET /v1/records?since=<seq>` for offline search.

use super::cas::{CasIndexManifest, CasSegmentEntry, CasTombstone, RetiredSegment};
use super::manifest::{ArchivedFile, ArchivedSession};
use super::meta::{
    MetadataSyncPayload, SessionMetaBundle, SyncedArtifact, SyncedProjectOverride,
    SyncedSessionTag, UsageRollupRow, merge_session_meta,
};
use super::store::RemoteStore;
use super::tokens::{
    CreatedToken, TokenRecord, TokenRole, authenticate_token, count_active_tokens, create_token,
    init_tokens_table, list_tokens, revoke_token,
};
use super::vectors::VectorShardRef;
use crate::analytics::{AnalyticsStore, AnalyticsWriter, analytics_path};
use crate::config::{Paths, UserConfig};
use crate::index::{QueryOptions, SearchIndex, SessionScopeKey};
use crate::types::{Record, SourceFilter, SourceKind};
use anyhow::{Context, Result, anyhow, bail};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

/// Maximum HTTP request body size accepted by the hub (256 MiB for large compressed pushes/blobs).
const MAX_HUB_BODY_BYTES: usize = 256 * 1024 * 1024;
pub(crate) const HUB_PATH_PREFIX: &str = "hub://";

/// Shared wire types exchanged between `HubClient` and `memex sync serve`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubHealth {
    pub ok: bool,
    #[serde(default)]
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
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
    pub machine_id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default)]
    pub ephemeral: bool,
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

/// Request payload for `POST /v1/cloud/compact/commit`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloudCompactCommitRequest {
    pub peer_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged_segment: Option<CasSegmentEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gc_grace_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CloudCompactCommitResponse {
    pub peers_merged: usize,
    pub retired_segments_deleted: usize,
    pub retired_objects_deleted: usize,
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
    pub machine_id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default)]
    pub ephemeral: bool,
    pub sessions: Vec<ArchivedSession>,
    /// Parsed records keyed by `(source, session_id)` for sessions whose fingerprint changed.
    #[serde(default)]
    pub session_records: Vec<HubSessionRecords>,
    /// Optional SQLite metadata bundle (`session-metadata.sqlite` tags/project overrides,
    /// `usage-cache.sqlite3` rollups, memory snapshots, and dream generations).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<MetadataSyncPayload>,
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
    /// When `true`, `records` contains only newly appended turns since the last push; the hub
    /// appends them to Tantivy + Analytics + `record_log` without deleting prior docs.
    #[serde(default)]
    pub incremental: bool,
    pub records: Vec<Record>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubPushResponse {
    pub machine_id: String,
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
    pub records: Vec<Record>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubRecordLogResponse {
    pub entries: Vec<HubRecordLogEntry>,
    pub next_seq: i64,
    pub has_more: bool,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubPruneRequest {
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
    let conn = Connection::open(&db_path).with_context(|| format!("open {}", db_path.display()))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.busy_timeout(std::time::Duration::from_secs(10))?;
    init_hub_schema(&conn)?;
    Ok(conn)
}

fn init_hub_schema(conn: &Connection) -> Result<()> {
    init_tokens_table(conn)?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS hub_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS machines (
            machine_id TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            group_name TEXT,
            ephemeral INTEGER NOT NULL DEFAULT 0,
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
            records_zst BLOB NOT NULL,
            created_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_record_log_machine ON record_log(machine_id);
        CREATE TABLE IF NOT EXISTS session_projects (
            source TEXT NOT NULL,
            session_id TEXT NOT NULL,
            project TEXT NOT NULL,
            updated_at INTEGER NOT NULL,
            PRIMARY KEY (source, session_id)
        );
        CREATE TABLE IF NOT EXISTS session_tags (
            source TEXT NOT NULL,
            session_id TEXT NOT NULL,
            tag TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (source, session_id, tag)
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
        CREATE TABLE IF NOT EXISTS cas_meta (
            id INTEGER PRIMARY KEY CHECK(id = 1),
            generation INTEGER NOT NULL DEFAULT 0,
            schema_fingerprint TEXT NOT NULL DEFAULT '',
            updated_ms INTEGER NOT NULL DEFAULT 0
        );
        INSERT OR IGNORE INTO cas_meta (id, generation, schema_fingerprint, updated_ms) VALUES (1, 0, '', 0);
        CREATE TABLE IF NOT EXISTS cas_segments (
            segment_id TEXT PRIMARY KEY,
            segment_meta_json TEXT NOT NULL,
            max_doc INTEGER NOT NULL,
            total_bytes INTEGER NOT NULL,
            added_gen INTEGER NOT NULL,
            added_ms INTEGER NOT NULL,
            files_json TEXT NOT NULL,
            hotcache_key TEXT NOT NULL,
            hotcache_bytes INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS cas_tombstones (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            machine_id TEXT NOT NULL,
            source TEXT NOT NULL,
            session_id TEXT NOT NULL,
            replaced_at_gen INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS cas_retired_segments (
            segment_id TEXT PRIMARY KEY,
            files_json TEXT NOT NULL,
            hotcache_key TEXT NOT NULL,
            retired_ms INTEGER NOT NULL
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
    Ok(())
}

/// Core stateful hub engine shared across Axum handlers and CLI token management.
#[derive(Clone)]
pub struct Hub {
    inner: Arc<HubInner>,
}

struct PushJob {
    req: HubPushRequest,
    reply: tokio::sync::oneshot::Sender<Result<HubPushResponse, ApiError>>,
}

struct HubInner {
    hub_paths: Paths,
    blobs_dir: PathBuf,
    index_dir: PathBuf,
    db: Mutex<Connection>,
    write_lock: Mutex<()>,
    push_tx: std::sync::mpsc::SyncSender<PushJob>,
    auth_enabled: bool,
    mirror: Option<RemoteStore>,
}

impl Hub {
    pub fn open(paths: &Paths, auth_enabled: bool, mirror: Option<RemoteStore>) -> Result<Self> {
        let dir = hub_dir(paths);
        let hub_paths = Paths::new(Some(dir.clone()))?;
        hub_paths.ensure_dirs()?;
        let blobs_dir = dir.join("blobs");
        fs::create_dir_all(&blobs_dir)?;
        let conn = open_hub_db(paths)?;
        // Ensure unified index & analytics store exist on startup so readers/RPCs succeed immediately.
        let _ = SearchIndex::open_or_create(&hub_paths.index)?;
        let analytics = AnalyticsStore::open(analytics_path(&hub_paths.state))?;
        analytics.mark_complete()?;

        let (push_tx, push_rx) = std::sync::mpsc::sync_channel::<PushJob>(256);
        let inner = Arc::new(HubInner {
            index_dir: hub_paths.index.clone(),
            hub_paths,
            blobs_dir,
            db: Mutex::new(conn),
            write_lock: Mutex::new(()),
            push_tx,
            auth_enabled,
            mirror,
        });

        // Dedicated batched commit worker: coalesces concurrent sandbox pushes into ONE
        // Tantivy commit + generation publish + AnalyticsWriter flush instead of N serial commits.
        let worker_hub = Self {
            inner: Arc::clone(&inner),
        };
        std::thread::Builder::new()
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
                    worker_hub.process_push_batch(batch);
                }
            })
            .context("spawn hub commit worker")?;

        Ok(Self { inner })
    }

    /// Ensure at least one active token exists when auth is enabled, returning a newly
    /// bootstrapped admin token if created.
    pub fn ensure_bootstrap_token(&self) -> Result<Option<CreatedToken>> {
        if !self.inner.auth_enabled {
            return Ok(None);
        }
        let conn = self.inner.db.lock().expect("hub db");
        if count_active_tokens(&conn)? == 0 {
            let created = create_token(&conn, "bootstrap-admin", TokenRole::Admin, None, None)?;
            return Ok(Some(created));
        }
        Ok(None)
    }

    pub fn create_token(
        &self,
        name: &str,
        role: TokenRole,
        group: Option<&str>,
        machine_id: Option<&str>,
    ) -> Result<CreatedToken> {
        let conn = self.inner.db.lock().expect("hub db");
        create_token(&conn, name, role, group, machine_id)
    }

    pub fn list_tokens(&self) -> Result<Vec<TokenRecord>> {
        let conn = self.inner.db.lock().expect("hub db");
        list_tokens(&conn)
    }

    pub fn revoke_token(&self, selector: &str) -> Result<usize> {
        let conn = self.inner.db.lock().expect("hub db");
        revoke_token(&conn, selector)
    }

    fn blob_path(&self, sha256: &str) -> Result<PathBuf> {
        validate_sha256(sha256)?;
        Ok(self
            .inner
            .blobs_dir
            .join(&sha256[..2])
            .join(format!("{sha256}.zst")))
    }

    fn next_doc_id(&self, conn: &Connection, count: u64) -> Result<u64> {
        let current: u64 = conn
            .query_row(
                "SELECT value FROM hub_meta WHERE key = 'next_doc_id'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .and_then(|v| v.parse().ok())
            .unwrap_or(1);
        let next = current.saturating_add(count);
        conn.execute(
            "INSERT INTO hub_meta (key, value) VALUES ('next_doc_id', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![next.to_string()],
        )?;
        Ok(current)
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
        let conn = self.inner.db.lock().expect("hub db");
        let token = authenticate_token(&conn, header)
            .map_err(ApiError::internal)?
            .ok_or_else(|| ApiError::unauthorized("invalid or revoked token"))?;
        Ok(Some(token))
    }

    fn check_blobs(&self, sha256s: &[String]) -> Result<Vec<String>, ApiError> {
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
        // Verify decompressed SHA-256 matches the content-addressed name before persisting.
        let raw = zstd::decode_all(compressed)
            .map_err(|error| ApiError::bad_request(anyhow!("invalid zstd blob: {error}")))?;
        let actual = super::sha256_hex(&raw);
        if actual != sha256 {
            return Err(ApiError::bad_request(anyhow!(
                "blob sha256 mismatch: URL says {sha256}, content hashed to {actual}"
            )));
        }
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
            let _ = tmp.persist_noclobber(&path);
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

    async fn enqueue_push(&self, req: HubPushRequest) -> Result<HubPushResponse, ApiError> {
        crate::machine_identity::validate_machine_id(&req.machine_id)
            .map_err(ApiError::bad_request)?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.inner
            .push_tx
            .send(PushJob { req, reply: tx })
            .map_err(|_| ApiError::internal(anyhow!("hub commit worker stopped")))?;
        rx.await
            .map_err(|_| ApiError::internal(anyhow!("hub commit worker dropped reply")))?
    }

    /// Process a coalesced batch of concurrent pushes in ONE Tantivy commit + generation publish
    /// + AnalyticsWriter flush so burst sandbox exits do not serialize N separate commits.
    fn process_push_batch(&self, batch: Vec<PushJob>) {
        let _write_guard = self.inner.write_lock.lock().expect("hub write lock");

        struct IndexItem {
            source: String,
            session_id: String,
            cwd: Option<String>,
            incremental: bool,
            records: Vec<Record>,
        }

        struct PreparedPush {
            machine_id: String,
            label: String,
            group: Option<String>,
            ephemeral: bool,
            sessions: Vec<ArchivedSession>,
            to_index: Vec<IndexItem>,
            unchanged: usize,
            reply: tokio::sync::oneshot::Sender<Result<HubPushResponse, ApiError>>,
        }

        let now = super::now_ms();
        let mut prepared = Vec::with_capacity(batch.len());

        let mut superseded_shas: HashSet<String> = HashSet::new();

        for job in batch {
            let HubPushRequest {
                machine_id,
                label,
                group,
                ephemeral,
                sessions,
                session_records,
                metadata,
            } = job.req;

            let mut records_by_session: HashMap<(String, String), HubSessionRecords> =
                session_records
                    .into_iter()
                    .map(|b| ((b.source.clone(), b.session_id.clone()), b))
                    .collect();
            let mut to_index = Vec::new();
            let mut unchanged = 0usize;

            let db_res: Result<(), ApiError> = (|| {
                let conn = self.inner.db.lock().expect("hub db");
                conn.execute(
                    "INSERT INTO machines (machine_id, label, group_name, ephemeral, updated_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(machine_id) DO UPDATE SET
                       label = excluded.label,
                       group_name = excluded.group_name,
                       ephemeral = excluded.ephemeral,
                       updated_ms = excluded.updated_ms",
                    params![machine_id, label, group, i64::from(ephemeral), now],
                )
                .map_err(|e| ApiError::internal(e.into()))?;

                struct ExistingSessionRow {
                    record_fingerprint: Option<String>,
                    files_json: String,
                    last_at: i64,
                    message_count: i64,
                    title: Option<String>,
                    project: Option<String>,
                }

                for session in &sessions {
                    let existing_row: Option<ExistingSessionRow> = conn
                        .query_row(
                            "SELECT record_fingerprint, files_json, last_at, message_count, title, project FROM sessions
                             WHERE machine_id = ?1 AND source = ?2 AND session_id = ?3",
                            params![machine_id, session.source, session.session_id],
                            |row| {
                                Ok(ExistingSessionRow {
                                    record_fingerprint: row.get(0)?,
                                    files_json: row.get(1)?,
                                    last_at: row.get(2)?,
                                    message_count: row.get(3)?,
                                    title: row.get(4)?,
                                    project: row.get(5)?,
                                })
                            },
                        )
                        .optional()
                        .map_err(|e| ApiError::internal(e.into()))?;

                    let existing_fp = existing_row
                        .as_ref()
                        .and_then(|r| r.record_fingerprint.clone());
                    let raw_bytes: u64 = session.files.iter().map(|f| f.raw_size).sum();
                    let files_json = serde_json::to_string(&session.files)
                        .map_err(|e| ApiError::internal(e.into()))?;

                    // Collect any blob/chunk sha256 superseded by this updated session push so we
                    // can auto-reclaim unreferenced blobs without accumulating orphans on disk.
                    if let Some(old) = &existing_row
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
                    let new_fp = if let Some(rec_batch) = records_by_session.remove(&key) {
                        if existing_fp.as_deref() == Some(rec_batch.fingerprint.as_str()) {
                            unchanged += 1;
                            existing_fp
                        } else {
                            let fp = rec_batch.fingerprint.clone();
                            // Only apply as incremental append when this session already exists on
                            // the hub; otherwise perform a clean scope replacement.
                            let incremental = rec_batch.incremental && existing_fp.is_some();
                            to_index.push(IndexItem {
                                source: session.source.clone(),
                                session_id: session.session_id.clone(),
                                cwd: session.cwd.clone(),
                                incremental,
                                records: rec_batch.records,
                            });
                            Some(fp)
                        }
                    } else {
                        unchanged += 1;
                        existing_fp
                    };

                    // Skip redundant SQLite writes when the session row is completely unchanged.
                    if let Some(old) = &existing_row
                        && old.record_fingerprint == new_fp
                        && old.files_json == files_json
                        && old.last_at == session.last_at as i64
                        && old.message_count == session.message_count as i64
                        && old.title == session.title
                        && old.project == session.project
                    {
                        continue;
                    }

                    conn.execute(
                        "INSERT INTO sessions (
                            machine_id, source, session_id, title, project, cwd,
                            conversation_kind, parent_session_id, started_at, last_at,
                            message_count, raw_bytes, files_json, record_fingerprint
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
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
                            record_fingerprint = excluded.record_fingerprint",
                        params![
                            machine_id,
                            session.source,
                            session.session_id,
                            session.title,
                            session.project,
                            session.cwd,
                            session.conversation_kind,
                            session.parent_session_id,
                            session.started_at as i64,
                            session.last_at as i64,
                            session.message_count as i64,
                            raw_bytes as i64,
                            files_json,
                            new_fp,
                        ],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                }

                if let Some(meta) = &metadata {
                    for p in &meta.session_meta.projects {
                        conn.execute(
                            "INSERT INTO session_projects(source, session_id, project, updated_at)
                             VALUES(?1, ?2, ?3, ?4)
                             ON CONFLICT(source, session_id) DO UPDATE SET
                                project = excluded.project,
                                updated_at = excluded.updated_at
                             WHERE excluded.updated_at > session_projects.updated_at",
                            params![p.source, p.session_id, p.project, p.updated_at],
                        )
                        .map_err(|e| ApiError::internal(e.into()))?;
                    }
                    for t in &meta.session_meta.tags {
                        conn.execute(
                            "INSERT OR IGNORE INTO session_tags(source, session_id, tag, created_at)
                             VALUES(?1, ?2, ?3, ?4)",
                            params![t.source, t.session_id, t.tag, t.created_at],
                        )
                        .map_err(|e| ApiError::internal(e.into()))?;
                    }
                    for u in &meta.usage_rollups {
                        conn.execute(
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
                                machine_id,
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
                        conn.execute(
                            "INSERT INTO artifacts(machine_id, kind, sha256, updated_ms, json)
                             VALUES(?1, 'memory', ?2, ?3, ?4)
                             ON CONFLICT(machine_id, kind) DO UPDATE SET
                                sha256 = excluded.sha256,
                                updated_ms = excluded.updated_ms,
                                json = excluded.json",
                            params![machine_id, mem.sha256, mem.updated_ms, mem.json],
                        )
                        .map_err(|e| ApiError::internal(e.into()))?;
                    }
                    if let Some(dream) = &meta.dream_snapshot {
                        conn.execute(
                            "INSERT INTO artifacts(machine_id, kind, sha256, updated_ms, json)
                             VALUES(?1, 'dream', ?2, ?3, ?4)
                             ON CONFLICT(machine_id, kind) DO UPDATE SET
                                sha256 = excluded.sha256,
                                updated_ms = excluded.updated_ms,
                                json = excluded.json",
                            params![machine_id, dream.sha256, dream.updated_ms, dream.json],
                        )
                        .map_err(|e| ApiError::internal(e.into()))?;
                    }
                }
                Ok(())
            })();

            // Also merge user project overrides & tags into the hub's own `session-metadata.sqlite`
            // so federated `memex sessions --tag` / project grouping queries see them immediately!
            if db_res.is_ok()
                && let Some(meta) = &metadata
                && !meta.session_meta.is_empty()
            {
                let _ = merge_session_meta(&self.inner.hub_paths, &meta.session_meta);
            }

            match db_res {
                Ok(()) => prepared.push(PreparedPush {
                    machine_id,
                    label,
                    group,
                    ephemeral,
                    sessions,
                    to_index,
                    unchanged,
                    reply: job.reply,
                }),
                Err(err) => {
                    let _ = job.reply.send(Err(err));
                }
            }
        }

        let total_records: u64 = prepared
            .iter()
            .flat_map(|p| p.to_index.iter())
            .map(|item| item.records.len() as u64)
            .sum();

        let mut indexed_counts: Vec<usize> = vec![0; prepared.len()];
        struct PendingLogEntry {
            machine_id: String,
            source: String,
            session_id: String,
            cwd: Option<String>,
            incremental: bool,
            records_zst: Vec<u8>,
        }
        let mut log_entries: Vec<PendingLogEntry> = Vec::new();
        let index_res: Result<(), ApiError> = if total_records > 0 {
            (|| {
                let mut next_doc_id = {
                    let conn = self.inner.db.lock().expect("hub db");
                    self.next_doc_id(&conn, total_records)
                        .map_err(ApiError::internal)?
                };
                let index =
                    SearchIndex::open_or_create_for_continuous_ingest(&self.inner.index_dir)
                        .map_err(ApiError::internal)?;
                let mut writer = index.writer().map_err(ApiError::internal)?;
                let mut analytics =
                    AnalyticsWriter::open(analytics_path(&self.inner.hub_paths.state))
                        .map_err(ApiError::internal)?;

                for (p_idx, item) in prepared.iter_mut().enumerate() {
                    for IndexItem {
                        source: source_label,
                        session_id,
                        cwd,
                        incremental,
                        records,
                    } in item.to_index.drain(..)
                    {
                        let Some(source_kind) = SourceKind::from_label(&source_label) else {
                            continue;
                        };
                        let existing_paths: HashSet<String> = records
                            .iter()
                            .map(|r| encode_hub_path(&item.machine_id, &r.source_path))
                            .collect();
                        for path in &existing_paths {
                            if !incremental {
                                let scope = crate::state::SessionScope {
                                    session_id: session_id.clone(),
                                    source_path: path.clone(),
                                };
                                index
                                    .delete_by_source_scope(&mut writer, &scope)
                                    .map_err(ApiError::internal)?;
                                analytics
                                    .delete_session_scope(&scope)
                                    .map_err(ApiError::internal)?;
                            }
                            if let Some(cwd_str) = &cwd {
                                analytics.set_session_cwd(source_kind, path, &session_id, cwd_str);
                            }
                        }

                        let mut seen_ids = HashSet::with_capacity(records.len());
                        let mut deduped_for_log = Vec::with_capacity(records.len());
                        for mut record in records {
                            let cid = crate::retrieval::canonical_record_id(&record);
                            if !seen_ids.insert(cid) {
                                continue;
                            }
                            deduped_for_log.push(record.clone());
                            record.doc_id = next_doc_id;
                            next_doc_id += 1;
                            record.source_path =
                                encode_hub_path(&item.machine_id, &record.source_path);
                            analytics.record(&record).map_err(ApiError::internal)?;
                            index
                                .add_record_owned(&mut writer, record)
                                .map_err(ApiError::internal)?;
                            indexed_counts[p_idx] += 1;
                        }
                        if !deduped_for_log.is_empty()
                            && let Ok(raw_json) = serde_json::to_vec(&deduped_for_log)
                            && let Ok(zst) = zstd::encode_all(raw_json.as_slice(), 3)
                        {
                            log_entries.push(PendingLogEntry {
                                machine_id: item.machine_id.clone(),
                                source: source_label,
                                session_id,
                                cwd,
                                incremental,
                                records_zst: zst,
                            });
                        }
                    }
                }
                writer.commit().map_err(|e| ApiError::internal(e.into()))?;
                index.publish_generation().map_err(ApiError::internal)?;
                analytics.flush().map_err(ApiError::internal)?;
                let store = AnalyticsStore::open(analytics_path(&self.inner.hub_paths.state))
                    .map_err(ApiError::internal)?;
                store.mark_complete().map_err(ApiError::internal)?;
                if !log_entries.is_empty() {
                    let conn = self.inner.db.lock().expect("hub db");
                    for entry in log_entries {
                        let _ = conn.execute(
                            "INSERT INTO record_log (machine_id, source, session_id, cwd, incremental, records_zst, created_ms)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                            params![
                                entry.machine_id,
                                entry.source,
                                entry.session_id,
                                entry.cwd,
                                i64::from(entry.incremental),
                                entry.records_zst,
                                now
                            ],
                        );
                    }
                }
                Ok(())
            })()
        } else {
            Ok(())
        };

        // Reply to all waiting push clients BEFORE running blob reclamation or tiered segment
        // compaction so sandbox HTTP pushes never block on background maintenance!
        let mut needs_post_commit_maintenance = false;
        for (p_idx, item) in prepared.into_iter().enumerate() {
            if let Err(err) = &index_res {
                let _ = item.reply.send(Err(ApiError {
                    status: err.status,
                    message: err.message.clone(),
                }));
                continue;
            }
            if indexed_counts[p_idx] > 0 {
                needs_post_commit_maintenance = true;
            }
            if let Some(mirror) = &self.inner.mirror {
                let mirror_manifest = super::manifest::MachineManifest {
                    format: super::manifest::MANIFEST_FORMAT,
                    encoding: super::manifest::ENCODING_ZSTD.to_string(),
                    machine_id: item.machine_id.clone(),
                    label: item.label.clone(),
                    group: item.group.clone(),
                    ephemeral: item.ephemeral,
                    updated_ms: now,
                    sessions: item.sessions.clone(),
                };
                if let Ok(json) = serde_json::to_vec(&mirror_manifest) {
                    let _ = mirror.put(&super::manifest::manifest_key(&item.machine_id), json);
                }
            }
            let sessions_indexed = usize::from(indexed_counts[p_idx] > 0);
            let _ = item.reply.send(Ok(HubPushResponse {
                machine_id: item.machine_id,
                sessions_total: item.sessions.len(),
                sessions_indexed,
                records_indexed: indexed_counts[p_idx],
                sessions_unchanged: item.unchanged,
            }));
        }

        // Reclaim any superseded blobs/chunks that no remaining session references.
        if !superseded_shas.is_empty() {
            let still_live: HashSet<String> = {
                let conn = self.inner.db.lock().expect("hub db");
                let mut set = HashSet::new();
                if let Ok(mut stmt) = conn.prepare("SELECT files_json FROM sessions")
                    && let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(0))
                {
                    for json in rows.flatten() {
                        if let Ok(files) = serde_json::from_str::<Vec<ArchivedFile>>(&json) {
                            for file in &files {
                                for sha in file.referenced_shas() {
                                    if superseded_shas.contains(sha) {
                                        set.insert(sha.to_string());
                                    }
                                }
                            }
                        }
                    }
                }
                set
            };
            for sha in superseded_shas {
                if !still_live.contains(&sha)
                    && let Ok(path) = self.blob_path(&sha)
                {
                    let _ = fs::remove_file(path);
                }
            }
        }

        // Non-blocking tiered compaction: runs AFTER HTTP replies are sent, folding only
        // small factor-of-2 size peers once > 8 accumulate and never touching the 3 largest.
        if needs_post_commit_maintenance
            && let Ok(live) = SearchIndex::open_existing(&self.inner.index_dir)
            && live.needs_compaction().unwrap_or(false)
            && let Ok(compact) =
                SearchIndex::open_or_create_for_continuous_ingest(&self.inner.index_dir)
            && compact
                .compact_small_segments(crate::index::COMPACTION_RETAINED_SEGMENTS)
                .unwrap_or(0)
                > 0
        {
            let _ = compact.publish_generation();
        }
    }

    fn handle_rpc(&self, body: &[u8]) -> Result<Vec<u8>, ApiError> {
        if std::env::var("MEMEX_HUB_BACKEND").ok().as_deref() == Some("cloudflare-do-r2") {
            return Err(ApiError::not_found("not found: /v1/rpc"));
        }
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
                .prepare("SELECT machine_id, label, group_name FROM machines")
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
                 JOIN machines m ON m.machine_id = s.machine_id",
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
        let _write_guard = self.inner.write_lock.lock().expect("hub write lock");
        let mut report = PruneReport {
            dry_run: req.dry_run,
            ..Default::default()
        };

        if req.sweep_orphans {
            let live_shas: HashSet<String> = {
                let conn = self.inner.db.lock().expect("hub db");
                let mut stmt = conn
                    .prepare("SELECT files_json FROM sessions")
                    .map_err(|e| ApiError::internal(e.into()))?;
                let rows = stmt
                    .query_map([], |row| row.get::<_, String>(0))
                    .map_err(|e| ApiError::internal(e.into()))?;
                let mut set = HashSet::new();
                for row in rows {
                    let json = row.map_err(|e| ApiError::internal(e.into()))?;
                    let files: Vec<ArchivedFile> = serde_json::from_str(&json).unwrap_or_default();
                    for file in &files {
                        for sha in file.referenced_shas() {
                            set.insert(sha.to_string());
                        }
                    }
                }
                set
            };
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
                    if !live_shas.contains(sha) {
                        if !req.dry_run {
                            let _ = fs::remove_file(entry.path());
                        }
                        report.objects_deleted += 1;
                    }
                }
            }
            return Ok(report);
        }

        let cutoff_ms = req
            .older_than_days
            .map(|days| super::now_ms().saturating_sub((days as i64).saturating_mul(86_400_000)));

        struct PruneVictim {
            machine_id: String,
            scopes: Vec<(String, String)>,
        }
        let victims: Vec<PruneVictim> = {
            let conn = self.inner.db.lock().expect("hub db");
            let mut stmt = conn
                .prepare(
                    "SELECT machine_id, label, group_name, ephemeral, updated_ms FROM machines",
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            let mrows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, i64>(3)? != 0,
                        row.get::<_, i64>(4)?,
                    ))
                })
                .map_err(|e| ApiError::internal(e.into()))?;

            let mut selected_ids = Vec::new();
            for row in mrows {
                let (id, label, group, ephemeral, updated_ms) =
                    row.map_err(|e| ApiError::internal(e.into()))?;
                if req.ephemeral_only && !ephemeral {
                    continue;
                }
                if let Some(m) = &req.machine
                    && !id.eq_ignore_ascii_case(m)
                    && !label.eq_ignore_ascii_case(m)
                {
                    continue;
                }
                if let Some(g) = &req.group
                    && group.as_deref() != Some(g.as_str())
                {
                    continue;
                }
                if let Some(cutoff) = cutoff_ms
                    && updated_ms > cutoff
                {
                    continue;
                }
                selected_ids.push(id);
            }

            let mut out = Vec::new();
            for id in selected_ids {
                let mut sstmt = conn
                    .prepare(
                        "SELECT source, session_id, files_json FROM sessions WHERE machine_id = ?1",
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                let srows = sstmt
                    .query_map(params![id], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    })
                    .map_err(|e| ApiError::internal(e.into()))?;
                let mut scopes = Vec::new();
                for srow in srows {
                    let (src, sid, files_json) = srow.map_err(|e| ApiError::internal(e.into()))?;
                    if SourceKind::from_label(&src).is_some() {
                        let files: Vec<ArchivedFile> =
                            serde_json::from_str(&files_json).unwrap_or_default();
                        for file in files {
                            scopes.push((sid.clone(), encode_hub_path(&id, &file.origin_path)));
                        }
                    }
                }
                out.push(PruneVictim {
                    machine_id: id,
                    scopes,
                });
            }
            out
        };

        if victims.is_empty() {
            return Ok(report);
        }

        if !req.dry_run {
            let index = SearchIndex::open_or_create_for_ingest(&self.inner.index_dir)
                .map_err(ApiError::internal)?;
            let mut writer = index.writer().map_err(ApiError::internal)?;
            let analytics = AnalyticsWriter::open(analytics_path(&self.inner.hub_paths.state))
                .map_err(ApiError::internal)?;
            let conn = self.inner.db.lock().expect("hub db");
            for victim in &victims {
                for (sid, hub_path) in &victim.scopes {
                    let scope = crate::state::SessionScope {
                        session_id: sid.clone(),
                        source_path: hub_path.clone(),
                    };
                    index
                        .delete_by_source_scope(&mut writer, &scope)
                        .map_err(ApiError::internal)?;
                    analytics
                        .delete_session_scope(&scope)
                        .map_err(ApiError::internal)?;
                }
                conn.execute(
                    "DELETE FROM record_log WHERE machine_id = ?1",
                    params![victim.machine_id],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
                conn.execute(
                    "DELETE FROM sessions WHERE machine_id = ?1",
                    params![victim.machine_id],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
                conn.execute(
                    "DELETE FROM machines WHERE machine_id = ?1",
                    params![victim.machine_id],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            }
            writer.commit().map_err(|e| ApiError::internal(e.into()))?;
            index.publish_generation().map_err(ApiError::internal)?;
        }

        for victim in victims {
            report.objects_deleted += victim.scopes.len();
            report.machines_deleted.push(victim.machine_id);
        }

        Ok(report)
    }

    fn handle_records(&self, query: HubRecordLogQuery) -> Result<HubRecordLogResponse, ApiError> {
        let limit = query.limit.unwrap_or(64).clamp(1, 256);
        let conn = self.inner.db.lock().expect("hub db");
        let mut stmt = conn
            .prepare(
                "SELECT seq, machine_id, source, session_id, cwd, incremental, records_zst
                 FROM record_log
                 WHERE seq > ?1
                 ORDER BY seq ASC
                 LIMIT ?2",
            )
            .map_err(|e| ApiError::internal(e.into()))?;

        // Fetch limit + 1 to accurately report `has_more` without an extra COUNT query.
        let rows = stmt
            .query_map(params![query.since, (limit + 1) as i64], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, i64>(5)? != 0,
                    row.get::<_, Vec<u8>>(6)?,
                ))
            })
            .map_err(|e| ApiError::internal(e.into()))?;

        let mut raw_rows = Vec::new();
        for row in rows {
            raw_rows.push(row.map_err(|e| ApiError::internal(e.into()))?);
        }
        let has_more = raw_rows.len() > limit;
        if has_more {
            raw_rows.truncate(limit);
        }

        let mut next_seq = query.since;
        let mut entries = Vec::with_capacity(raw_rows.len());
        for (seq, machine_id, source, session_id, cwd, incremental, zst) in raw_rows {
            next_seq = next_seq.max(seq);
            if query
                .exclude_machine
                .as_deref()
                .is_some_and(|ex| ex.eq_ignore_ascii_case(&machine_id))
            {
                continue;
            }
            let json_bytes =
                zstd::decode_all(zst.as_slice()).map_err(|e| ApiError::internal(e.into()))?;
            let records: Vec<Record> =
                serde_json::from_slice(&json_bytes).map_err(|e| ApiError::internal(e.into()))?;
            entries.push(HubRecordLogEntry {
                seq,
                machine_id,
                source,
                session_id,
                cwd,
                incremental,
                records,
            });
        }

        Ok(HubRecordLogResponse {
            entries,
            next_seq,
            has_more,
        })
    }

    fn handle_metadata(&self) -> Result<HubMetadataResponse, ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        let mut projects = Vec::new();
        {
            let mut stmt = conn
                .prepare("SELECT source, session_id, project, updated_at FROM session_projects ORDER BY source, session_id")
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(SyncedProjectOverride {
                        source: row.get(0)?,
                        session_id: row.get(1)?,
                        project: row.get(2)?,
                        updated_at: row.get(3)?,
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
                .prepare("SELECT source, session_id, tag, created_at FROM session_tags ORDER BY source, session_id, tag")
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(SyncedSessionTag {
                        source: row.get(0)?,
                        session_id: row.get(1)?,
                        tag: row.get(2)?,
                        created_at: row.get(3)?,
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

    fn r2_path(&self, key: &str) -> Result<PathBuf, ApiError> {
        let trimmed = key.trim_start_matches('/');
        if trimmed.is_empty() || trimmed.contains("..") {
            return Err(ApiError::bad_request(anyhow!("invalid r2 key {key:?}")));
        }
        let mut out = self.inner.hub_paths.root.join("r2");
        for part in trimmed.split('/') {
            if part.is_empty() || part == "." || part == ".." {
                return Err(ApiError::bad_request(anyhow!("invalid r2 key {key:?}")));
            }
            out.push(part);
        }
        Ok(out)
    }

    fn put_r2_object(&self, key: &str, bytes: &[u8]) -> Result<(), ApiError> {
        let path = self.r2_path(key)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| ApiError::internal(e.into()))?;
        }
        let mut tmp = tempfile::NamedTempFile::new_in(path.parent().expect("r2 parent"))
            .map_err(|e| ApiError::internal(e.into()))?;
        tmp.write_all(bytes)
            .map_err(|e| ApiError::internal(e.into()))?;
        let _ = tmp.persist(&path);
        Ok(())
    }

    fn handle_cloud_push(&self, req: CloudPushRequest) -> Result<HubPushResponse, ApiError> {
        crate::machine_identity::validate_machine_id(&req.machine_id)
            .map_err(ApiError::bad_request)?;
        let now = super::now_ms();
        let conn = self.inner.db.lock().expect("hub db");
        conn.execute(
            "INSERT INTO machines (machine_id, label, group_name, ephemeral, updated_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(machine_id) DO UPDATE SET
                label = excluded.label,
                group_name = excluded.group_name,
                ephemeral = excluded.ephemeral,
                updated_ms = excluded.updated_ms",
            params![
                req.machine_id,
                req.label,
                req.group,
                i64::from(req.ephemeral),
                now
            ],
        )
        .map_err(|e| ApiError::internal(e.into()))?;

        for session in &req.sessions {
            let raw_bytes: u64 = session.files.iter().map(|f| f.raw_size).sum();
            let files_json =
                serde_json::to_string(&session.files).map_err(|e| ApiError::internal(e.into()))?;
            conn.execute(
                "INSERT INTO sessions (
                    machine_id, source, session_id, title, project, cwd,
                    conversation_kind, parent_session_id, started_at, last_at,
                    message_count, raw_bytes, files_json, record_fingerprint
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, NULL)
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
                    files_json = excluded.files_json",
                params![
                    req.machine_id,
                    session.source,
                    session.session_id,
                    session.title,
                    session.project,
                    session.cwd,
                    session.conversation_kind,
                    session.parent_session_id,
                    session.started_at as i64,
                    session.last_at as i64,
                    session.message_count as i64,
                    raw_bytes as i64,
                    files_json,
                ],
            )
            .map_err(|e| ApiError::internal(e.into()))?;
        }

        if let Some(meta) = &req.metadata {
            for p in &meta.session_meta.projects {
                conn.execute(
                    "INSERT INTO session_projects(source, session_id, project, updated_at)
                     VALUES(?1, ?2, ?3, ?4)
                     ON CONFLICT(source, session_id) DO UPDATE SET
                        project = excluded.project,
                        updated_at = excluded.updated_at
                     WHERE excluded.updated_at > session_projects.updated_at",
                    params![p.source, p.session_id, p.project, p.updated_at],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            }
            for t in &meta.session_meta.tags {
                conn.execute(
                    "INSERT OR IGNORE INTO session_tags(source, session_id, tag, created_at)
                     VALUES(?1, ?2, ?3, ?4)",
                    params![t.source, t.session_id, t.tag, t.created_at],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            }
            for u in &meta.usage_rollups {
                conn.execute(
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
                        req.machine_id,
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
                conn.execute(
                    "INSERT INTO artifacts(machine_id, kind, sha256, updated_ms, json)
                     VALUES(?1, 'memory', ?2, ?3, ?4)
                     ON CONFLICT(machine_id, kind) DO UPDATE SET
                        sha256 = excluded.sha256,
                        updated_ms = excluded.updated_ms,
                        json = excluded.json",
                    params![req.machine_id, mem.sha256, mem.updated_ms, mem.json],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            }
            if let Some(dream) = &meta.dream_snapshot {
                conn.execute(
                    "INSERT INTO artifacts(machine_id, kind, sha256, updated_ms, json)
                     VALUES(?1, 'dream', ?2, ?3, ?4)
                     ON CONFLICT(machine_id, kind) DO UPDATE SET
                        sha256 = excluded.sha256,
                        updated_ms = excluded.updated_ms,
                        json = excluded.json",
                    params![req.machine_id, dream.sha256, dream.updated_ms, dream.json],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            }
        }

        let mut records_indexed = 0usize;
        if req.segment.is_some() || !req.rewritten_scopes.is_empty() {
            let next_gen: i64 = conn
                .query_row(
                    "SELECT generation + 1 FROM cas_meta WHERE id = 1",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            conn.execute(
                "UPDATE cas_meta SET generation = ?1,
                    schema_fingerprint = COALESCE(NULLIF(?2, ''), schema_fingerprint),
                    updated_ms = ?3
                 WHERE id = 1",
                params![
                    next_gen,
                    req.schema_fingerprint.as_deref().unwrap_or(""),
                    now
                ],
            )
            .map_err(|e| ApiError::internal(e.into()))?;
            for (src, sid) in &req.rewritten_scopes {
                conn.execute(
                    "INSERT INTO cas_tombstones (machine_id, source, session_id, replaced_at_gen)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![req.machine_id, src, sid, next_gen],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            }
            if let Some(seg) = &req.segment {
                let seg_meta_json = serde_json::to_string(&seg.segment_meta)
                    .map_err(|e| ApiError::internal(e.into()))?;
                let files_json =
                    serde_json::to_string(&seg.files).map_err(|e| ApiError::internal(e.into()))?;
                conn.execute(
                    "INSERT OR REPLACE INTO cas_segments
                     (segment_id, segment_meta_json, max_doc, total_bytes, added_gen, added_ms, files_json, hotcache_key, hotcache_bytes)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    params![
                        seg.segment_id,
                        seg_meta_json,
                        seg.max_doc as i64,
                        seg.total_bytes as i64,
                        next_gen,
                        now,
                        files_json,
                        seg.hotcache_key,
                        seg.hotcache_bytes as i64,
                    ],
                )
                .map_err(|e| ApiError::internal(e.into()))?;
                records_indexed += seg.max_doc as usize;
            }
        }

        if let Some(vs) = &req.vector_shard {
            conn.execute(
                "INSERT OR REPLACE INTO vector_shards (shard_sha, model, dimensions, r2_key, vector_count, created_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    vs.shard_sha,
                    vs.model,
                    vs.dimensions as i64,
                    vs.r2_key,
                    vs.vector_count as i64,
                    vs.created_ms,
                ],
            )
            .map_err(|e| ApiError::internal(e.into()))?;
        }

        for batch in &req.session_records {
            if batch.records.is_empty() {
                continue;
            }
            if let Ok(raw_json) = serde_json::to_vec(&batch.records)
                && let Ok(zst) = zstd::encode_all(raw_json.as_slice(), 3)
            {
                let _ = conn.execute(
                    "INSERT INTO record_log (machine_id, source, session_id, cwd, incremental, records_zst, created_ms)
                     VALUES (?1, ?2, ?3, NULL, ?4, ?5, ?6)",
                    params![
                        req.machine_id,
                        batch.source,
                        batch.session_id,
                        i64::from(batch.incremental),
                        zst,
                        now,
                    ],
                );
            }
        }

        Ok(HubPushResponse {
            machine_id: req.machine_id,
            sessions_total: req.sessions.len(),
            sessions_indexed: usize::from(records_indexed > 0),
            records_indexed,
            sessions_unchanged: 0,
        })
    }

    fn handle_cloud_index(&self) -> Result<CasIndexManifest, ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        let (generation, schema_fingerprint, updated_ms): (i64, String, i64) = conn
            .query_row(
                "SELECT generation, schema_fingerprint, updated_ms FROM cas_meta WHERE id = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(|e| ApiError::internal(e.into()))?;

        let mut segments = Vec::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT segment_id, segment_meta_json, max_doc, total_bytes, added_gen, added_ms, files_json, hotcache_key, hotcache_bytes
                     FROM cas_segments ORDER BY added_gen ASC",
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, i64>(5)?,
                        r.get::<_, String>(6)?,
                        r.get::<_, String>(7)?,
                        r.get::<_, i64>(8)?,
                    ))
                })
                .map_err(|e| ApiError::internal(e.into()))?;
            for row in rows {
                let (
                    sid,
                    meta_j,
                    max_doc,
                    total_bytes,
                    added_gen,
                    added_ms,
                    files_j,
                    hc_key,
                    hc_bytes,
                ) = row.map_err(|e| ApiError::internal(e.into()))?;
                segments.push(CasSegmentEntry {
                    segment_id: sid,
                    segment_meta: serde_json::from_str(&meta_j).unwrap_or_default(),
                    max_doc: max_doc.max(0) as u32,
                    total_bytes: total_bytes.max(0) as u64,
                    added_gen: added_gen.max(0) as u64,
                    added_ms,
                    files: serde_json::from_str(&files_j).unwrap_or_default(),
                    hotcache_key: hc_key,
                    hotcache_bytes: hc_bytes.max(0) as u64,
                });
            }
        }

        let mut tombstones = Vec::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT machine_id, source, session_id, replaced_at_gen FROM cas_tombstones",
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map([], |r| {
                    Ok(CasTombstone {
                        machine_id: r.get(0)?,
                        source: r.get(1)?,
                        session_id: r.get(2)?,
                        replaced_at_gen: r.get::<_, i64>(3)?.max(0) as u64,
                    })
                })
                .map_err(|e| ApiError::internal(e.into()))?;
            for row in rows {
                tombstones.push(row.map_err(|e| ApiError::internal(e.into()))?);
            }
        }

        let mut retired_segments = Vec::new();
        {
            let mut stmt = conn
                .prepare("SELECT segment_id, files_json, hotcache_key, retired_ms FROM cas_retired_segments")
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map([], |r| {
                    let files_j: String = r.get(1)?;
                    Ok(RetiredSegment {
                        segment_id: r.get(0)?,
                        files: serde_json::from_str(&files_j).unwrap_or_default(),
                        hotcache_key: r.get(2)?,
                        retired_ms: r.get(3)?,
                    })
                })
                .map_err(|e| ApiError::internal(e.into()))?;
            for row in rows {
                retired_segments.push(row.map_err(|e| ApiError::internal(e.into()))?);
            }
        }

        Ok(CasIndexManifest {
            format: 1,
            generation: generation.max(0) as u64,
            memex_version: env!("CARGO_PKG_VERSION").to_string(),
            schema_fingerprint,
            updated_ms,
            segments,
            tombstones,
            retired_segments,
        })
    }

    fn handle_cloud_compact_commit(
        &self,
        req: CloudCompactCommitRequest,
    ) -> Result<CloudCompactCommitResponse, ApiError> {
        let now = super::now_ms();
        let grace_ms = req.gc_grace_ms.unwrap_or(super::cas::DEFAULT_GC_GRACE_MS);
        let conn = self.inner.db.lock().expect("hub db");

        let mut peers_merged = 0usize;
        if !req.peer_ids.is_empty() {
            let mut live_map: HashMap<String, (String, String)> = HashMap::new();
            {
                let mut stmt = conn
                    .prepare("SELECT segment_id, files_json, hotcache_key FROM cas_segments")
                    .map_err(|e| ApiError::internal(e.into()))?;
                let rows = stmt
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                        ))
                    })
                    .map_err(|e| ApiError::internal(e.into()))?;
                for r in rows {
                    let (sid, fj, hc) = r.map_err(|e| ApiError::internal(e.into()))?;
                    live_map.insert(sid, (fj, hc));
                }
            }
            if req.peer_ids.iter().all(|pid| live_map.contains_key(pid)) {
                let next_gen: i64 = conn
                    .query_row(
                        "SELECT generation + 1 FROM cas_meta WHERE id = 1",
                        [],
                        |r| r.get(0),
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                conn.execute(
                    "UPDATE cas_meta SET generation = ?1, updated_ms = ?2 WHERE id = 1",
                    params![next_gen, now],
                )
                .map_err(|e| ApiError::internal(e.into()))?;

                for pid in &req.peer_ids {
                    let (files_j, hc_key) = &live_map[pid];
                    let file_names: Vec<String> =
                        serde_json::from_str::<BTreeMap<String, u64>>(files_j)
                            .map(|m| m.into_keys().collect())
                            .unwrap_or_default();
                    let retired_files_j = serde_json::to_string(&file_names).unwrap_or_default();
                    conn.execute(
                        "DELETE FROM cas_segments WHERE segment_id = ?1",
                        params![pid],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                    conn.execute(
                        "INSERT OR REPLACE INTO cas_retired_segments (segment_id, files_json, hotcache_key, retired_ms)
                         VALUES (?1, ?2, ?3, ?4)",
                        params![pid, retired_files_j, hc_key, now],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                    peers_merged += 1;
                }
                if let Some(seg) = &req.merged_segment {
                    let meta_j = serde_json::to_string(&seg.segment_meta)
                        .map_err(|e| ApiError::internal(e.into()))?;
                    let files_j = serde_json::to_string(&seg.files)
                        .map_err(|e| ApiError::internal(e.into()))?;
                    conn.execute(
                        "INSERT INTO cas_segments
                         (segment_id, segment_meta_json, max_doc, total_bytes, added_gen, added_ms, files_json, hotcache_key, hotcache_bytes)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                        params![
                            seg.segment_id,
                            meta_j,
                            seg.max_doc as i64,
                            seg.total_bytes as i64,
                            next_gen,
                            now,
                            files_j,
                            seg.hotcache_key,
                            seg.hotcache_bytes as i64,
                        ],
                    )
                    .map_err(|e| ApiError::internal(e.into()))?;
                }
            }
        }

        let mut expired = Vec::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT segment_id, files_json, hotcache_key FROM cas_retired_segments
                     WHERE (?1 - retired_ms) >= ?2",
                )
                .map_err(|e| ApiError::internal(e.into()))?;
            let rows = stmt
                .query_map(params![now, grace_ms], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })
                .map_err(|e| ApiError::internal(e.into()))?;
            for r in rows {
                expired.push(r.map_err(|e| ApiError::internal(e.into()))?);
            }
        }
        let mut objects_deleted = 0usize;
        for (sid, files_j, hc_key) in &expired {
            let files: Vec<String> = serde_json::from_str(files_j).unwrap_or_default();
            for fname in files {
                if let Ok(path) = self.r2_path(&super::cas::segment_file_key(sid, &fname))
                    && fs::remove_file(path).is_ok()
                {
                    objects_deleted += 1;
                }
            }
            if let Ok(path) = self.r2_path(hc_key)
                && fs::remove_file(path).is_ok()
            {
                objects_deleted += 1;
            }
            let _ = conn.execute(
                "DELETE FROM cas_retired_segments WHERE segment_id = ?1",
                params![sid],
            );
        }

        Ok(CloudCompactCommitResponse {
            peers_merged,
            retired_segments_deleted: expired.len(),
            retired_objects_deleted: objects_deleted,
        })
    }

    fn handle_vectors(&self) -> Result<Vec<VectorShardRef>, ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        let mut stmt = conn
            .prepare(
                "SELECT shard_sha, model, dimensions, r2_key, vector_count, created_ms
                 FROM vector_shards ORDER BY created_ms ASC",
            )
            .map_err(|e| ApiError::internal(e.into()))?;
        let rows = stmt
            .query_map([], |r| {
                Ok(VectorShardRef {
                    shard_sha: r.get(0)?,
                    model: r.get(1)?,
                    dimensions: r.get::<_, i64>(2)?.max(0) as usize,
                    r2_key: r.get(3)?,
                    vector_count: r.get::<_, i64>(4)?.max(0) as usize,
                    created_ms: r.get(5)?,
                })
            })
            .map_err(|e| ApiError::internal(e.into()))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| ApiError::internal(e.into()))?);
        }
        Ok(out)
    }

    fn handle_register_vector_shard(&self, shard: VectorShardRef) -> Result<(), ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        conn.execute(
            "INSERT OR REPLACE INTO vector_shards (shard_sha, model, dimensions, r2_key, vector_count, created_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                shard.shard_sha,
                shard.model,
                shard.dimensions as i64,
                shard.r2_key,
                shard.vector_count as i64,
                shard.created_ms,
            ],
        )
        .map_err(|e| ApiError::internal(e.into()))?;
        Ok(())
    }

    fn health(&self) -> Result<HubHealth, ApiError> {
        let conn = self.inner.db.lock().expect("hub db");
        let machines: i64 = conn
            .query_row("SELECT COUNT(*) FROM machines", [], |row| row.get(0))
            .map_err(|e| ApiError::internal(e.into()))?;
        let sessions: i64 = conn
            .query_row("SELECT COUNT(*) FROM sessions", [], |row| row.get(0))
            .map_err(|e| ApiError::internal(e.into()))?;
        let record_log_seq: i64 = conn
            .query_row("SELECT COALESCE(MAX(seq), 0) FROM record_log", [], |row| {
                row.get(0)
            })
            .map_err(|e| ApiError::internal(e.into()))?;
        let cas_generation: i64 = conn
            .query_row("SELECT generation FROM cas_meta WHERE id = 1", [], |row| {
                row.get(0)
            })
            .unwrap_or(0);
        let cas_segments: i64 = conn
            .query_row("SELECT COUNT(*) FROM cas_segments", [], |row| row.get(0))
            .unwrap_or(0);
        let backend_name = std::env::var("MEMEX_HUB_BACKEND")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| "memex-hub".to_string());
        Ok(HubHealth {
            ok: true,
            version: env!("CARGO_PKG_VERSION").to_string(),
            backend: Some(backend_name),
            machines: machines.max(0) as usize,
            sessions: sessions.max(0) as usize,
            auth_enabled: self.inner.auth_enabled,
            record_log_seq,
            cas_generation: (cas_generation > 0).then_some(cas_generation as u64),
            cas_segments: (cas_segments > 0).then_some(cas_segments as usize),
        })
    }
}

pub fn build_router(hub: Hub) -> Router {
    Router::new()
        .route("/v1/health", get(api_health))
        .route("/v1/blobs/check", post(api_check_blobs))
        .route("/v1/blobs/{sha256}", put(api_put_blob).get(api_get_blob))
        .route("/v1/r2/{*key}", put(api_put_r2).get(api_get_r2))
        .route("/v1/push", post(api_push))
        .route("/v1/cloud/push", post(api_cloud_push))
        .route("/v1/cloud/index", get(api_cloud_index))
        .route("/v1/cloud/compact/commit", post(api_cloud_compact_commit))
        .route("/v1/vectors", get(api_vectors))
        .route("/v1/vectors/register", post(api_register_vector_shard))
        .route("/v1/records", get(api_records))
        .route("/v1/metadata", get(api_metadata))
        .route("/v1/rpc", post(api_rpc))
        .route("/v1/search", post(api_search))
        .route("/v1/sessions", get(api_sessions))
        .route("/v1/sessions/files", get(api_session_files))
        .route("/v1/machines", get(api_machines))
        .route("/v1/prune", post(api_prune))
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
/// `[sync] serve_listen` is configured).
pub fn spawn_background(hub: Hub, listen: SocketAddr) -> Result<RunningHub> {
    let std_listener = std::net::TcpListener::bind(listen)
        .with_context(|| format!("bind sync hub on {listen}"))?;
    std_listener.set_nonblocking(true)?;
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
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
            });
        })
        .context("spawn background sync hub")?;
    Ok(RunningHub {
        shutdown: Some(tx),
        handle: Some(handle),
    })
}

/// Bind and serve the Memex Sync Hub until Ctrl-C / SIGTERM.
pub fn serve_blocking(hub: Hub, listen: SocketAddr) -> Result<()> {
    super::store::block_on(async move {
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .with_context(|| format!("bind sync hub on {listen}"))?;
        let router = build_router(hub);
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await
            .context("serve sync hub")
    })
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

async fn api_health(State(hub): State<Hub>) -> Result<Json<HubHealth>, ApiError> {
    Ok(Json(hub.health()?))
}

async fn api_check_blobs(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(req): Json<BlobCheckRequest>,
) -> Result<Json<BlobCheckResponse>, ApiError> {
    let token = hub.auth(&headers)?;
    if let Some(t) = token
        && !t.role.can_push()
    {
        return Err(ApiError::forbidden("token does not have push permission"));
    }
    let missing = hub.check_blobs(&req.sha256s)?;
    Ok(Json(BlobCheckResponse { missing }))
}

async fn api_put_blob(
    State(hub): State<Hub>,
    headers: HeaderMap,
    AxumPath(sha256): AxumPath<String>,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    let token = hub.auth(&headers)?;
    if let Some(t) = token
        && !t.role.can_push()
    {
        return Err(ApiError::forbidden("token does not have push permission"));
    }
    hub.put_blob(&sha256, &body)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn api_get_blob(
    State(hub): State<Hub>,
    headers: HeaderMap,
    AxumPath(sha256): AxumPath<String>,
) -> Result<Bytes, ApiError> {
    let _ = hub.auth(&headers)?;
    let bytes = hub.get_blob(&sha256)?;
    Ok(Bytes::from(bytes))
}

async fn api_push(
    State(hub): State<Hub>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<HubPushResponse>, ApiError> {
    let token = hub.auth(&headers)?;
    let is_zstd = headers
        .get(axum::http::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|enc| enc.eq_ignore_ascii_case("zstd"));
    let json_bytes = if is_zstd {
        zstd::decode_all(body.as_ref())
            .map_err(|e| ApiError::bad_request(anyhow!("decompress push body: {e}")))?
    } else {
        body.to_vec()
    };
    let req: HubPushRequest = serde_json::from_slice(&json_bytes)
        .map_err(|e| ApiError::bad_request(anyhow!("parse push payload: {e}")))?;
    if let Some(t) = token
        && !t.allows_push(&req.machine_id, req.group.as_deref())
    {
        return Err(ApiError::forbidden(format!(
            "token {:?} is not allowed to push for machine {} (group {:?})",
            t.name, req.machine_id, req.group
        )));
    }
    let resp = hub.enqueue_push(req).await?;
    Ok(Json(resp))
}

async fn api_put_r2(
    State(hub): State<Hub>,
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    let token = hub.auth(&headers)?;
    if let Some(t) = token
        && !t.role.can_push()
    {
        return Err(ApiError::forbidden("token does not have push permission"));
    }
    hub.put_r2_object(&key, &body)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn api_get_r2(
    State(hub): State<Hub>,
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
) -> Result<Response, ApiError> {
    let _ = hub.auth(&headers)?;
    let path = hub.r2_path(&key)?;
    let data = match fs::read(&path) {
        Ok(b) => b,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(ApiError::not_found(format!("r2 key {key} not found")));
        }
        Err(err) => return Err(ApiError::internal(err.into())),
    };
    if let Some(range_val) = headers
        .get(axum::http::header::RANGE)
        .and_then(|v| v.to_str().ok())
        && let Some(rest) = range_val.trim().strip_prefix("bytes=")
        && let Some((s, e)) = rest.split_once('-')
        && let (Ok(start), Ok(end)) = (s.parse::<usize>(), e.parse::<usize>())
        && start <= end
        && start < data.len()
    {
        let clamped_end = end.min(data.len() - 1);
        let slice = data[start..=clamped_end].to_vec();
        let content_range = format!("bytes {start}-{clamped_end}/{}", data.len());
        return Ok((
            StatusCode::PARTIAL_CONTENT,
            [
                (axum::http::header::ACCEPT_RANGES, "bytes".to_string()),
                (axum::http::header::CONTENT_RANGE, content_range),
            ],
            Bytes::from(slice),
        )
            .into_response());
    }
    Ok((
        StatusCode::OK,
        [(axum::http::header::ACCEPT_RANGES, "bytes".to_string())],
        Bytes::from(data),
    )
        .into_response())
}

async fn api_cloud_push(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(req): Json<CloudPushRequest>,
) -> Result<Json<HubPushResponse>, ApiError> {
    let token = hub.auth(&headers)?;
    if let Some(t) = token
        && !t.allows_push(&req.machine_id, req.group.as_deref())
    {
        return Err(ApiError::forbidden("token scope mismatch"));
    }
    Ok(Json(hub.handle_cloud_push(req)?))
}

async fn api_cloud_index(
    State(hub): State<Hub>,
    headers: HeaderMap,
) -> Result<Json<CasIndexManifest>, ApiError> {
    let _ = hub.auth(&headers)?;
    Ok(Json(hub.handle_cloud_index()?))
}

async fn api_cloud_compact_commit(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(req): Json<CloudCompactCommitRequest>,
) -> Result<Json<CloudCompactCommitResponse>, ApiError> {
    let token = hub.auth(&headers)?;
    if let Some(t) = token
        && !t.role.can_push()
    {
        return Err(ApiError::forbidden(
            "compact commit requires write permission",
        ));
    }
    Ok(Json(hub.handle_cloud_compact_commit(req)?))
}

async fn api_vectors(
    State(hub): State<Hub>,
    headers: HeaderMap,
) -> Result<Json<Vec<VectorShardRef>>, ApiError> {
    let _ = hub.auth(&headers)?;
    Ok(Json(hub.handle_vectors()?))
}

async fn api_register_vector_shard(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(shard): Json<VectorShardRef>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let token = hub.auth(&headers)?;
    if let Some(t) = token
        && !t.role.can_push()
    {
        return Err(ApiError::forbidden(
            "register vector shard requires write permission",
        ));
    }
    hub.handle_register_vector_shard(shard)?;
    Ok(Json(serde_json::json!({ "ok": true })))
}

async fn api_metadata(
    State(hub): State<Hub>,
    headers: HeaderMap,
) -> Result<Json<HubMetadataResponse>, ApiError> {
    let _ = hub.auth(&headers)?;
    Ok(Json(hub.handle_metadata()?))
}

async fn api_records(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Query(query): Query<HubRecordLogQuery>,
) -> Result<Json<HubRecordLogResponse>, ApiError> {
    let _ = hub.auth(&headers)?;
    Ok(Json(hub.handle_records(query)?))
}

async fn api_rpc(
    State(hub): State<Hub>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Bytes, ApiError> {
    let _ = hub.auth(&headers)?;
    let resp = tokio::task::spawn_blocking(move || hub.handle_rpc(&body))
        .await
        .map_err(|e| ApiError::internal(anyhow!("rpc task join: {e}")))??;
    Ok(Bytes::from(resp))
}

async fn api_search(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(req): Json<HubSearchRequest>,
) -> Result<Json<RemoteSearchReport>, ApiError> {
    let _ = hub.auth(&headers)?;
    Ok(Json(hub.handle_search(req)?))
}

async fn api_sessions(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Query(query): Query<HubSessionsQuery>,
) -> Result<Json<Vec<RemoteSessionEntry>>, ApiError> {
    let _ = hub.auth(&headers)?;
    Ok(Json(hub.handle_sessions(query)?))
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
    let _ = hub.auth(&headers)?;
    Ok(Json(hub.handle_session_files(
        query.session_id.as_deref(),
        query.machine.as_deref(),
        query.group.as_deref(),
    )?))
}

async fn api_machines(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Query(query): Query<HubMachinesQuery>,
) -> Result<Json<MachinesReport>, ApiError> {
    let _ = hub.auth(&headers)?;
    Ok(Json(hub.handle_machines(query)?))
}

async fn api_prune(
    State(hub): State<Hub>,
    headers: HeaderMap,
    Json(req): Json<HubPruneRequest>,
) -> Result<Json<PruneReport>, ApiError> {
    let token = hub.auth(&headers)?;
    if let Some(t) = token
        && !t.role.can_admin()
    {
        return Err(ApiError::forbidden("prune requires an admin token"));
    }
    Ok(Json(hub.handle_prune(req)?))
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
