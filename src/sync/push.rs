//! Push local sessions and incremental parsed records to a running `memex sync serve` hub.
//!
//! Efficiency & SSD hygiene:
//! - Local advisory file lock (`<root>/sync/push.lock`) prevents concurrent push races.
//! - Zero-write, zero-HTTP idle ticks: when the local corpus + metadata digest matches
//!   `last_hub_corpus_digest`, `push_to_hub` returns immediately without hitting the network or
//!   rewriting `push-state.json`.
//! - Append-only byte-chunk deltas for `.jsonl`/`.ndjson` transcripts: O(1) tail-hash check
//!   verifies pure appends and uploads ONLY appended bytes as a new content-addressed chunk
//!   (auto-compacting back to 1 blob after 64 chunks).
//! - Incremental record deltas: when a session grows by pure append, only newly added parsed
//!   records are sent (`incremental: true`) so the hub appends to Tantivy + Analytics without
//!   deleting or re-indexing prior turns.
//! - Stat-cached SQLite snapshots (`db + -wal + -shm`) via `rusqlite::backup::Backup`: untouched
//!   SQLite databases perform 0 `/tmp` backups.
//! - Daemon settle window (`settle_secs: 60` in `memex daemon`, `0` in explicit CLI pushes)
//!   defers actively streaming transcripts until quiet.

use super::client::HubClient;
use super::hub::{HUB_PATH_PREFIX, HubPushRequest, HubSessionRecords};
use super::manifest::{ArchivedChunk, ArchivedFile, ArchivedSession};
use super::vectors::{VectorShardRef, export_shard_for_records, vector_shard_key};
use crate::analytics::{AnalyticsStore, SessionKindFilter, analytics_path};
use crate::config::{Paths, UserConfig};
use crate::index::SearchIndex;
use crate::ingest::PathExcluder;
use crate::machine_identity::MachineIdentity;
use crate::types::Record;
use anyhow::{Context, Result};
use bytes::Bytes;
use rayon::prelude::*;
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

/// Compact an append-only file back into a single blob once it accumulates this many chunks.
const MAX_APPEND_CHUNKS: usize = 64;

#[derive(Debug, Clone, Default)]
pub struct PushOptions {
    pub label: Option<String>,
    pub group: Option<String>,
    pub ephemeral: bool,
    pub raw_only: bool,
    pub dry_run: bool,
    /// Defer actively-written files whose mtime is newer than `now - settle_secs` (used by
    /// background daemon ticks to avoid churning streaming transcripts). `0` for explicit CLI push.
    pub settle_secs: u64,
    /// When `true` (e.g. CLI `--no-index`), do not advance `hub_session_fingerprints` /
    /// `hub_session_pushed_ids` because local indexed records may lag behind the file on disk.
    pub skip_fingerprint_advance: bool,
    /// Optional pre-resolved identity (used by `memex daemon` so ephemeral daemon mode keeps ONE
    /// stable machine ID across push and pull ticks for the process lifetime).
    pub identity_override: Option<MachineIdentity>,
}

impl PushOptions {
    pub fn resolve_identity(&self, paths: &Paths) -> Result<MachineIdentity> {
        if let Some(id) = &self.identity_override {
            return Ok(id.clone());
        }
        MachineIdentity::resolve(paths, self.ephemeral, self.label.as_deref())
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PushReport {
    pub machine_id: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub ephemeral: bool,
    pub dry_run: bool,
    pub sessions_total: usize,
    pub files_total: usize,
    pub files_uploaded: usize,
    pub files_reused: usize,
    pub delta_chunks_uploaded: usize,
    pub bytes_uploaded: u64,
    pub sqlite_snapshots_captured: usize,
    pub non_file_sessions_skipped: usize,
    pub index_published: bool,
    pub index_unchanged: bool,
    pub records_indexed: usize,
    pub incremental_sessions: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct PushState {
    #[serde(default)]
    pub(super) targets: HashMap<String, TargetPushState>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct CachedRawFile {
    pub(super) stat_size: u64,
    pub(super) mtime_ms: i64,
    pub(super) sha256: String,
    /// Exact serialized backup length (for SQLite this is the online backup length, NOT `db+wal+shm` stat_size).
    pub(super) raw_size: u64,
    pub(super) compressed_size: u64,
    /// Set only when upgraded from a legacy 4-tuple entry where SQLite `raw_size` was not stored separately.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) legacy_raw_size_unverified: bool,
}

fn deserialize_raw_files<'de, D>(
    deserializer: D,
) -> std::result::Result<HashMap<String, CachedRawFile>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Entry {
        V2(CachedRawFile),
        Legacy(u64, i64, String, u64),
    }
    let raw = HashMap::<String, Entry>::deserialize(deserializer)?;
    Ok(raw
        .into_iter()
        .map(|(k, v)| {
            let entry = match v {
                Entry::V2(c) => c,
                Entry::Legacy(stat_size, mtime_ms, sha256, compressed_size) => CachedRawFile {
                    stat_size,
                    mtime_ms,
                    sha256,
                    raw_size: stat_size,
                    compressed_size,
                    legacy_raw_size_unverified: true,
                },
            };
            (k, entry)
        })
        .collect())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct AppendFileState {
    pub(super) tracked_size: u64,
    pub(super) mtime_ms: i64,
    /// Full SHA-256 of bytes `0..tracked_size` (verified before emitting any delta chunk so
    /// equal-length edits anywhere in the prefix can never corrupt the backup chain).
    #[serde(default)]
    pub(super) prefix_sha256: String,
    pub(super) chunks: Vec<ArchivedChunk>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct PendingOpState {
    pub(super) op_id: String,
    pub(super) corpus_digest: String,
    #[serde(default)]
    pub(super) new_fingerprints: Vec<(String, String, Vec<String>)>,
    #[serde(default)]
    pub(super) new_session_files: Vec<(String, Vec<String>)>,
    #[serde(default)]
    pub(super) new_session_counts: Vec<(String, u64)>,
}

fn deserialize_pending_op<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<PendingOpState>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Entry {
        V2(PendingOpState),
        Legacy(String, String),
    }
    let raw = Option::<Entry>::deserialize(deserializer)?;
    Ok(raw.map(|e| match e {
        Entry::V2(p) => p,
        Entry::Legacy(corpus_digest, op_id) => PendingOpState {
            op_id,
            corpus_digest,
            new_fingerprints: Vec::new(),
            new_session_files: Vec::new(),
            new_session_counts: Vec::new(),
        },
    }))
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct TargetPushState {
    /// Remote server epoch (`PushStateResponse.server_epoch`).
    /// When the remote changes epoch (wiped/recreated), local push state is automatically reset.
    #[serde(default)]
    pub(super) server_epoch: Option<String>,
    /// Server-assigned incarnation ID for this publisher; changes whenever the machine is pruned
    /// and recreated so stale/in-flight incremental pushes are rejected instead of corrupting state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) machine_incarnation: Option<String>,
    /// Monotonic server-committed revision for this publisher's current incarnation.
    #[serde(default)]
    pub(super) machine_revision: u64,
    /// Cached whole-file & SQLite snapshot descriptors keyed by `origin_path`.
    #[serde(default, deserialize_with = "deserialize_raw_files")]
    pub(super) raw_files: HashMap<String, CachedRawFile>,
    /// Cached append-only chunk state for `.jsonl`/`.ndjson` transcripts.
    #[serde(default)]
    pub(super) append_files: HashMap<String, AppendFileState>,
    /// Cached `("source:session_id" -> record_fingerprint)` last pushed to the remote target.
    #[serde(default)]
    pub(super) hub_session_fingerprints: HashMap<String, String>,
    /// Cached `("source:session_id" -> content-aware pushed record revisions)` for incremental delta pushes.
    #[serde(default)]
    pub(super) hub_session_pushed_ids: HashMap<String, Vec<String>>,
    /// Previously acknowledged file paths per logical session (`"source:session_id"` -> sorted
    /// `origin_path`s), preventing partial analytics inventories (e.g. missing subagent child row
    /// while the child file still exists on disk) from shrinking a complete remote archive.
    #[serde(default)]
    pub(super) session_files: HashMap<String, Vec<String>>,
    /// Previously acknowledged message counts per logical session (`"source:session_id"` -> count),
    /// ensuring newly imported or modified sessions inside a shared active SQLite DB never reuse a
    /// stale cached physical DB snapshot (clock-independent).
    #[serde(default)]
    pub(super) session_msg_counts: HashMap<String, u64>,
    /// Digest of the last corpus + metadata pushed to this target; when unchanged, idle ticks do
    /// 0 network writes and 0 writes to `push-state.json`.
    #[serde(default)]
    pub(super) last_hub_corpus_digest: Option<String>,
    /// In-flight operation persisted BEFORE sending HTTP push so ambiguous completions (lost ack)
    /// are reconciled via `GET /v1/push/state` before ANY idle shortcut or new transition!
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_pending_op"
    )]
    pub(super) pending_op: Option<PendingOpState>,
}

/// Reconcile local `TargetPushState` against authoritative remote `GET /v1/push/state` BEFORE
/// checking idle digests or preparing deltas:
/// Lightweight lexical index freshness watermark (reads `<index>/CURRENT` generation pointer
/// when present, without opening Tantivy) so daemon ticks immediately notice newly ingested
/// in-place rewrites even when session message counts and timestamps did not change.
pub(super) fn local_index_watermark(paths: &Paths) -> String {
    let current = paths.index.join("CURRENT");
    if let Ok(text) = fs::read_to_string(&current) {
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    let meta = paths.index.join("meta.json");
    if let Ok(m) = fs::metadata(&meta) {
        return format!("meta:{}:{}", m.len(), meta_mtime_ms(&m));
    }
    "none".to_string()
}

/// Reconcile local `push-state.json` against `GET /v1/push/state` BEFORE any idle short-circuit:
/// - Resets cached state if `server_epoch` changed.
/// - Reconciles any ambiguous `pending_op` ONLY when the applied receipt's `(incarnation, revision)`
///   exactly matches the current remote head (never trusting superseded fingerprints!).
/// - Detects remote machine prune / incarnation / revision mismatch and invalidates stale baselines!
pub(super) fn reconcile_remote_push_state(
    paths: &Paths,
    state: &mut PushState,
    target_key: &str,
    client: &HubClient,
    machine_id: &str,
) -> Result<(super::hub::PushStateResponse, bool)> {
    let pending_op_id = state
        .targets
        .get(target_key)
        .and_then(|t| t.pending_op.as_ref())
        .map(|p| p.op_id.clone());
    let remote = client.push_state(machine_id, pending_op_id.as_deref())?;

    let target = state.targets.entry(target_key.to_string()).or_default();
    let mut state_dirty = false;
    let mut had_baseline_reset = false;

    // 1. Server epoch check (wiped/replaced server or DO).
    if let Some(ref ep) = remote.server_epoch
        && target.server_epoch.as_deref() != Some(ep.as_str())
    {
        target.last_hub_corpus_digest = None;
        target.pending_op = None;
        target.hub_session_fingerprints.clear();
        target.hub_session_pushed_ids.clear();
        target.session_files.clear();
        target.session_msg_counts.clear();
        target.machine_incarnation = None;
        target.machine_revision = 0;
        target.server_epoch = Some(ep.clone());
        state_dirty = true;
        had_baseline_reset = true;
    }

    // 2. Reconcile any ambiguous `pending_op` (lost acknowledgement) BEFORE idle short-circuit!
    //    Adopt pending fingerprints & session membership ONLY if the applied receipt's incarnation
    //    & revision EXACTLY match the current live remote head and server projections are caught
    //    up. If another writer advanced the machine or it was pruned, invalidate local baseline!
    if let Some(pending) = target.pending_op.clone() {
        if let Some(ref applied) = remote.op_applied {
            let exact_head_match = remote.exists
                && remote.projections_caught_up
                && applied.incarnation.is_some()
                && applied.incarnation == remote.incarnation
                && applied.revision == remote.revision;
            if exact_head_match {
                target.last_hub_corpus_digest = Some(pending.corpus_digest);
                for (k, fp, ids) in pending.new_fingerprints {
                    target.hub_session_fingerprints.insert(k.clone(), fp);
                    target.hub_session_pushed_ids.insert(k, ids);
                }
                for (k, file_paths) in pending.new_session_files {
                    if !file_paths.is_empty() {
                        target.session_files.insert(k, file_paths);
                    }
                }
                for (k, cnt) in pending.new_session_counts {
                    target.session_msg_counts.insert(k, cnt);
                }
                target.machine_incarnation = remote.incarnation.clone();
                target.machine_revision = remote.revision;
            } else {
                target.last_hub_corpus_digest = None;
                target.hub_session_fingerprints.clear();
                target.hub_session_pushed_ids.clear();
                target.session_files.clear();
                target.session_msg_counts.clear();
                had_baseline_reset = true;
            }
            target.pending_op = None;
            state_dirty = true;
        } else if !remote.exists {
            target.pending_op = None;
            state_dirty = true;
        }
    }

    // 3. Detect remote prune (including machine tombstone) or incarnation/revision drift!
    if !remote.exists {
        let want_inc = if remote.deleted {
            remote.incarnation.clone()
        } else {
            None
        };
        let want_rev = if remote.deleted { remote.revision } else { 0 };
        if target.last_hub_corpus_digest.is_some()
            || !target.hub_session_fingerprints.is_empty()
            || !target.session_files.is_empty()
            || target.machine_incarnation != want_inc
            || target.machine_revision != want_rev
        {
            target.last_hub_corpus_digest = None;
            target.pending_op = None;
            target.hub_session_fingerprints.clear();
            target.hub_session_pushed_ids.clear();
            target.session_files.clear();
            target.session_msg_counts.clear();
            target.machine_incarnation = want_inc;
            target.machine_revision = want_rev;
            state_dirty = true;
            had_baseline_reset = true;
        }
    } else {
        let inc_mismatch = target.machine_incarnation.is_some()
            && target.machine_incarnation != remote.incarnation;
        let rev_mismatch =
            target.machine_incarnation.is_some() && target.machine_revision != remote.revision;
        if inc_mismatch || rev_mismatch {
            target.last_hub_corpus_digest = None;
            target.pending_op = None;
            target.hub_session_fingerprints.clear();
            target.hub_session_pushed_ids.clear();
            target.session_files.clear();
            target.session_msg_counts.clear();
            had_baseline_reset = true;
            state_dirty = true;
        }
        if target.machine_incarnation != remote.incarnation
            || target.machine_revision != remote.revision
        {
            target.machine_incarnation = remote.incarnation.clone();
            target.machine_revision = remote.revision;
            state_dirty = true;
        }
    }

    if state_dirty {
        save_push_state(paths, state)?;
    }

    Ok((remote, had_baseline_reset))
}

/// Return the existing `op_id` if retrying an uncommitted push for `corpus_digest`, or mint
/// a fresh unique UUIDv7 `op_id` for a new state transition (supporting `A -> B -> A`).
pub(super) fn next_or_reuse_op_id(
    target_state: &mut TargetPushState,
    corpus_digest: &str,
    new_fingerprints: &[(String, String, Vec<String>)],
    new_session_files: &[(String, Vec<String>)],
    new_session_counts: &[(String, u64)],
) -> String {
    if let Some(ref mut pending) = target_state.pending_op
        && pending.corpus_digest == corpus_digest
    {
        if pending.new_fingerprints.is_empty() && !new_fingerprints.is_empty() {
            pending.new_fingerprints = new_fingerprints.to_vec();
        }
        if pending.new_session_files.is_empty() && !new_session_files.is_empty() {
            pending.new_session_files = new_session_files.to_vec();
        }
        if pending.new_session_counts.is_empty() && !new_session_counts.is_empty() {
            pending.new_session_counts = new_session_counts.to_vec();
        }
        return pending.op_id.clone();
    }
    let op_id = format!("op_{}", uuid::Uuid::now_v7().simple());
    target_state.pending_op = Some(PendingOpState {
        op_id: op_id.clone(),
        corpus_digest: corpus_digest.to_string(),
        new_fingerprints: new_fingerprints.to_vec(),
        new_session_files: new_session_files.to_vec(),
        new_session_counts: new_session_counts.to_vec(),
    });
    op_id
}

pub(super) struct PushLock {
    _file: File,
}

impl PushLock {
    pub(super) fn acquire(paths: &Paths) -> Result<Self> {
        let sync_dir = paths.root.join("sync");
        fs::create_dir_all(&sync_dir)?;
        let lock_path = sync_dir.join("push.lock");
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .with_context(|| format!("open {}", lock_path.display()))?;
        file.lock()
            .with_context(|| format!("lock {}", lock_path.display()))?;
        Ok(Self { _file: file })
    }
}

pub(super) fn load_push_state(paths: &Paths) -> PushState {
    let path = paths.root.join("sync").join("push-state.json");
    fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

pub(super) fn save_push_state(paths: &Paths, state: &PushState) -> Result<()> {
    let sync_dir = paths.root.join("sync");
    fs::create_dir_all(&sync_dir).with_context(|| format!("create {}", sync_dir.display()))?;
    let target = sync_dir.join("push-state.json");
    let json = serde_json::to_vec(state)?;
    let mut tmp = tempfile::NamedTempFile::new_in(&sync_dir)?;
    tmp.write_all(&json)?;
    tmp.as_file().sync_all()?;
    tmp.persist(&target)
        .map_err(|e| e.error)
        .with_context(|| format!("persist {}", target.display()))?;
    Ok(())
}

/// Prepared local transcript/database file ready for upload (cached, delta-chunked, or full).
pub(super) struct CollectedFile {
    pub(super) session_key: (String, String),
    pub(super) origin_path: String,
    pub(super) rel_hint: Option<String>,
    pub(super) raw_size: u64,
    pub(super) stat_size: u64,
    pub(super) mtime_ms: i64,
    pub(super) compressed_origin: bool,
    /// Whole-file SHA-256 (when `chunks` is empty) or chunk-chain digest (when chunked).
    pub(super) sha256: String,
    /// Existing immutable chunks already committed for this file (for append-only transcripts).
    pub(super) existing_chunks: Vec<ArchivedChunk>,
    /// Optional newly appended byte chunk `(chunk_sha256, raw_delta_bytes)` to upload.
    pub(super) new_delta: Option<(String, Vec<u8>)>,
    /// Optional full raw payload already in memory (used for newly read / snapshotted files).
    pub(super) full_raw: Option<std::sync::Arc<Vec<u8>>>,
    /// New tail hash at `raw_size` for append-only files so the next push can verify in O(1).
    pub(super) new_tail_sha256: Option<String>,
    pub(super) cached_compressed_size: Option<u64>,
    pub(super) pinned_streaming: bool,
    pub(super) snapshotted_sqlite: bool,
    pub(super) is_append_only: bool,
}

/// Shared delta-chunk + whole-blob upload pipeline across `memex sync serve` Hub and
/// Cloudflare DO+R2. Deduplicates existence checks, handles wiped-remote whole-file fallbacks,
/// compresses in parallel, uploads missing blobs/chunks, updates `target_state`, and returns
/// sorted `ArchivedSession`s.
pub(super) fn upload_and_record_files(
    client: &HubClient,
    collected_files: Vec<CollectedFile>,
    mut sessions_by_key: BTreeMap<(String, String), ArchivedSession>,
    target_state: &mut TargetPushState,
    dry_run: bool,
    report: &mut PushReport,
) -> Result<Vec<ArchivedSession>> {
    let mut unique_shas: HashSet<String> = HashSet::new();
    for file in &collected_files {
        if let Some((delta_sha, _)) = &file.new_delta {
            for c in &file.existing_chunks {
                unique_shas.insert(c.sha256.clone());
            }
            unique_shas.insert(delta_sha.clone());
        } else if !file.existing_chunks.is_empty() {
            for c in &file.existing_chunks {
                unique_shas.insert(c.sha256.clone());
            }
        } else {
            unique_shas.insert(file.sha256.clone());
        }
    }

    let missing_set: HashSet<String> = if dry_run {
        unique_shas
    } else {
        client
            .check_blobs(unique_shas.into_iter().collect())?
            .into_iter()
            .collect()
    };

    enum UploadSource {
        InMemory(std::sync::Arc<Vec<u8>>),
        ReadFile(String),
    }
    let mut blobs_to_upload: HashMap<String, UploadSource> = HashMap::new();
    let mut reupload_whole_paths: HashSet<String> = HashSet::new();
    for file in &collected_files {
        if file
            .existing_chunks
            .iter()
            .any(|c| missing_set.contains(&c.sha256))
        {
            reupload_whole_paths.insert(file.origin_path.clone());
            continue;
        }
        if let Some((delta_sha, delta_bytes)) = &file.new_delta {
            if missing_set.contains(delta_sha) {
                blobs_to_upload.entry(delta_sha.clone()).or_insert_with(|| {
                    UploadSource::InMemory(std::sync::Arc::new(delta_bytes.clone()))
                });
            }
        } else if file.existing_chunks.is_empty() && missing_set.contains(&file.sha256) {
            blobs_to_upload
                .entry(file.sha256.clone())
                .or_insert_with(|| match &file.full_raw {
                    Some(raw) => UploadSource::InMemory(std::sync::Arc::clone(raw)),
                    None => UploadSource::ReadFile(file.origin_path.clone()),
                });
        }
    }

    struct ReuploadedWhole {
        origin: String,
        sha: String,
        raw_len: u64,
        comp_bytes: Bytes,
        tail_sha: String,
    }
    let mut reuploaded_whole: HashMap<String, (String, u64, u64, String)> = HashMap::new();

    if !reupload_whole_paths.is_empty() {
        let items: Vec<String> = reupload_whole_paths.into_iter().collect();
        let rebuilt: Result<Vec<ReuploadedWhole>> = items
            .into_par_iter()
            .map(|origin| -> Result<ReuploadedWhole> {
                let raw = read_or_snapshot_source(Path::new(&origin))?;
                let raw_len = raw.len() as u64;
                let sha = super::sha256_hex(&raw);
                let prefix_sha = sha.clone();
                let compressed = zstd::encode_all(raw.as_slice(), 3)
                    .with_context(|| format!("compress {origin}"))?;
                if !dry_run {
                    client.put_blob(&sha, &compressed)?;
                }
                Ok(ReuploadedWhole {
                    origin,
                    sha,
                    raw_len,
                    comp_bytes: Bytes::from(compressed),
                    tail_sha: prefix_sha,
                })
            })
            .collect();
        for item in rebuilt? {
            let comp_len = item.comp_bytes.len() as u64;
            reuploaded_whole.insert(
                item.origin,
                (item.sha, item.raw_len, comp_len, item.tail_sha),
            );
        }
    }

    let compressed_items: Result<Vec<(String, Bytes)>> = blobs_to_upload
        .into_par_iter()
        .map(|(sha, src)| -> Result<(String, Bytes)> {
            let raw = match src {
                UploadSource::InMemory(bytes) => bytes,
                UploadSource::ReadFile(origin) => {
                    let bytes = read_or_snapshot_source(Path::new(&origin))?;
                    let actual_sha = super::sha256_hex(&bytes);
                    if actual_sha != sha {
                        anyhow::bail!(
                            "file {origin} changed during push (expected {sha}, got {actual_sha}); retry push"
                        );
                    }
                    std::sync::Arc::new(bytes)
                }
            };
            let compressed =
                zstd::encode_all(raw.as_slice(), 3).with_context(|| format!("compress {sha}"))?;
            if !dry_run {
                client.put_blob(&sha, &compressed)?;
            }
            Ok((sha, Bytes::from(compressed)))
        })
        .collect();
    let mut uploaded_sizes: HashMap<String, u64> = HashMap::new();
    for (sha, bytes) in compressed_items? {
        uploaded_sizes.insert(sha.clone(), bytes.len() as u64);
    }

    for file in collected_files {
        report.files_total += 1;

        if let Some((sha, raw_len, comp_len, tail_sha)) = reuploaded_whole.get(&file.origin_path) {
            report.files_uploaded += 1;
            report.bytes_uploaded += *comp_len;
            let chunk0 = ArchivedChunk {
                blob_key: format!("blobs/{sha}.zst"),
                sha256: sha.clone(),
                raw_size: *raw_len,
                compressed_size: *comp_len,
            };
            if file.is_append_only {
                target_state.append_files.insert(
                    file.origin_path.clone(),
                    AppendFileState {
                        tracked_size: *raw_len,
                        mtime_ms: file.mtime_ms,
                        prefix_sha256: tail_sha.clone(),
                        chunks: vec![chunk0],
                    },
                );
            }
            target_state.raw_files.insert(
                file.origin_path.clone(),
                CachedRawFile {
                    stat_size: file.stat_size,
                    mtime_ms: file.mtime_ms,
                    sha256: sha.clone(),
                    raw_size: *raw_len,
                    compressed_size: *comp_len,
                    legacy_raw_size_unverified: false,
                },
            );
            if let Some(session) = sessions_by_key.get_mut(&file.session_key) {
                session.files.push(ArchivedFile {
                    origin_path: file.origin_path,
                    rel_hint: file.rel_hint,
                    blob_key: format!("blobs/{sha}.zst"),
                    sha256: sha.clone(),
                    raw_size: *raw_len,
                    compressed_size: *comp_len,
                    mtime_ms: file.mtime_ms,
                    compressed_origin: file.compressed_origin,
                    chunks: Vec::new(),
                });
            }
            continue;
        }

        if let Some((delta_sha, delta_bytes)) = file.new_delta {
            let delta_comp_size = if let Some(&size) = uploaded_sizes.get(&delta_sha) {
                report.files_uploaded += 1;
                report.delta_chunks_uploaded += 1;
                report.bytes_uploaded += size;
                size
            } else {
                report.files_reused += 1;
                delta_bytes.len() as u64
            };
            let mut chunks = file.existing_chunks;
            chunks.push(ArchivedChunk {
                blob_key: format!("blobs/{delta_sha}.zst"),
                sha256: delta_sha,
                raw_size: delta_bytes.len() as u64,
                compressed_size: delta_comp_size,
            });
            let chain_sha = chunk_chain_digest(&chunks);
            let total_comp: u64 = chunks.iter().map(|c| c.compressed_size).sum();
            let prefix_sha = file.new_tail_sha256.unwrap_or_default();
            target_state.append_files.insert(
                file.origin_path.clone(),
                AppendFileState {
                    tracked_size: file.raw_size,
                    mtime_ms: file.mtime_ms,
                    prefix_sha256: prefix_sha,
                    chunks: chunks.clone(),
                },
            );
            target_state.raw_files.insert(
                file.origin_path.clone(),
                CachedRawFile {
                    stat_size: file.stat_size,
                    mtime_ms: file.mtime_ms,
                    sha256: chain_sha.clone(),
                    raw_size: file.raw_size,
                    compressed_size: total_comp,
                    legacy_raw_size_unverified: false,
                },
            );
            if let Some(session) = sessions_by_key.get_mut(&file.session_key) {
                session.files.push(ArchivedFile {
                    origin_path: file.origin_path,
                    rel_hint: file.rel_hint,
                    blob_key: format!("blobs/{chain_sha}.zst"),
                    sha256: chain_sha,
                    raw_size: file.raw_size,
                    compressed_size: total_comp,
                    mtime_ms: file.mtime_ms,
                    compressed_origin: file.compressed_origin,
                    chunks,
                });
            }
            continue;
        }

        if !file.existing_chunks.is_empty() {
            report.files_reused += 1;
            let total_comp: u64 = file.existing_chunks.iter().map(|c| c.compressed_size).sum();
            let (bkey, chunks) = if file.existing_chunks.len() == 1 {
                (file.existing_chunks[0].blob_key.clone(), Vec::new())
            } else {
                (format!("blobs/{}.zst", file.sha256), file.existing_chunks)
            };
            if let Some(session) = sessions_by_key.get_mut(&file.session_key) {
                session.files.push(ArchivedFile {
                    origin_path: file.origin_path,
                    rel_hint: file.rel_hint,
                    blob_key: bkey,
                    sha256: file.sha256,
                    raw_size: file.raw_size,
                    compressed_size: total_comp,
                    mtime_ms: file.mtime_ms,
                    compressed_origin: file.compressed_origin,
                    chunks,
                });
            }
            continue;
        }

        let compressed_size = if let Some(&size) = uploaded_sizes.get(&file.sha256) {
            report.files_uploaded += 1;
            report.bytes_uploaded += size;
            size
        } else {
            report.files_reused += 1;
            file.cached_compressed_size.unwrap_or(file.raw_size)
        };
        target_state.raw_files.insert(
            file.origin_path.clone(),
            CachedRawFile {
                stat_size: file.stat_size,
                mtime_ms: file.mtime_ms,
                sha256: file.sha256.clone(),
                raw_size: file.raw_size,
                compressed_size,
                legacy_raw_size_unverified: false,
            },
        );
        if file.is_append_only
            && let Some(prefix_sha) = file.new_tail_sha256
        {
            target_state.append_files.insert(
                file.origin_path.clone(),
                AppendFileState {
                    tracked_size: file.raw_size,
                    mtime_ms: file.mtime_ms,
                    prefix_sha256: prefix_sha,
                    chunks: vec![ArchivedChunk {
                        blob_key: format!("blobs/{}.zst", file.sha256),
                        sha256: file.sha256.clone(),
                        raw_size: file.raw_size,
                        compressed_size,
                    }],
                },
            );
        } else {
            target_state.append_files.remove(&file.origin_path);
        }
        if let Some(session) = sessions_by_key.get_mut(&file.session_key) {
            session.files.push(ArchivedFile {
                origin_path: file.origin_path,
                rel_hint: file.rel_hint,
                blob_key: format!("blobs/{}.zst", file.sha256),
                sha256: file.sha256,
                raw_size: file.raw_size,
                compressed_size,
                mtime_ms: file.mtime_ms,
                compressed_origin: file.compressed_origin,
                chunks: Vec::new(),
            });
        }
    }

    let mut sessions: Vec<ArchivedSession> = sessions_by_key.into_values().collect();
    sessions.sort_by(|a, b| {
        b.last_at
            .cmp(&a.last_at)
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    report.sessions_total = sessions.len();
    Ok(sessions)
}

#[derive(Default)]
pub(super) struct ExtractedSessionDelta {
    pub session_records: Vec<HubSessionRecords>,
    pub raw_records: Vec<Record>,
    pub rewritten_scopes: Vec<(String, String)>,
    pub new_fingerprints: Vec<(String, String, Vec<String>)>,
}

fn record_content_revision(rec: &Record) -> String {
    let cid = crate::retrieval::canonical_record_id(rec);
    let mut hasher = Sha256::new();
    hasher.update(rec.ts.to_le_bytes());
    hasher.update(rec.turn_id.to_le_bytes());
    hasher.update(rec.role.as_bytes());
    hasher.update(b"\0");
    hasher.update(rec.project.as_bytes());
    hasher.update(b"\0");
    hasher.update(rec.source_path.as_bytes());
    hasher.update(b"\0");
    hasher.update(rec.text.as_bytes());
    if let Some(t) = &rec.tool_name {
        hasher.update(b"\0t:");
        hasher.update(t.as_bytes());
    }
    if let Some(i) = &rec.tool_input {
        hasher.update(b"\0i:");
        hasher.update(i.as_bytes());
    }
    if let Some(o) = &rec.tool_output {
        hasher.update(b"\0o:");
        hasher.update(o.as_bytes());
    }
    if let Some(ev) = &rec.links.event_id {
        hasher.update(b"\0e:");
        hasher.update(ev.as_bytes());
    }
    if let Some(pt) = &rec.links.parent_tool_use_id {
        hasher.update(b"\0p:");
        hasher.update(pt.as_bytes());
    }
    let hex = format!("{:x}", hasher.finalize());
    format!("{cid}:{}", &hex[..16])
}

/// Shared incremental record extraction across self-hosted Hub and Cloudflare DO+R2.
/// Computes `record_fingerprint` strictly from the **actual extracted indexed records** (never
/// from the raw archive file hash!), so `--no-index` or daemon lag can never poison server
/// fingerprints with unindexed file bytes or suppress future indexed pushes!
pub(super) fn extract_changed_session_records(
    paths: &Paths,
    sessions: &[ArchivedSession],
    target_state: &TargetPushState,
    remote_machine_exists: bool,
    report: &mut PushReport,
) -> Result<ExtractedSessionDelta> {
    let mut out = ExtractedSessionDelta::default();
    if !SearchIndex::exists(&paths.index) {
        return Ok(out);
    }
    let index = SearchIndex::open_existing(&paths.index)?;
    for session in sessions {
        let mut records = index.records_by_session_id(&session.session_id)?;
        records.retain(|r| {
            r.source.storage_label() == session.source
                && !r.source_path.starts_with(HUB_PATH_PREFIX)
        });
        if records.is_empty() {
            continue;
        }
        records.sort_by(|a, b| {
            a.turn_id
                .cmp(&b.turn_id)
                .then_with(|| a.ts.cmp(&b.ts))
                .then_with(|| a.doc_id.cmp(&b.doc_id))
        });
        let mut current_ids: Vec<String> = Vec::with_capacity(records.len());
        let mut current_set: HashSet<String> = HashSet::with_capacity(records.len());
        let mut deduped_records: Vec<Record> = Vec::with_capacity(records.len());
        for rec in records {
            let rev = record_content_revision(&rec);
            if current_set.insert(rev.clone()) {
                current_ids.push(rev);
                deduped_records.push(rec);
            }
        }
        // Derive `record_fingerprint` purely from the ordered extracted record revisions!
        let mut fp_hasher = Sha256::new();
        for rev in &current_ids {
            fp_hasher.update(rev.as_bytes());
            fp_hasher.update(b"\n");
        }
        let fingerprint = format!("{:x}", fp_hasher.finalize());
        let fp_key = format!("{}:{}", session.source, session.session_id);
        if target_state.hub_session_fingerprints.get(&fp_key) == Some(&fingerprint) {
            continue;
        }

        // Strict ordered-prefix check: only treat as incremental append if `current_ids` starts
        // with the exact previously pushed revision sequence (reordering triggers full replace!).
        let (incremental, selected) = if remote_machine_exists
            && let Some(prev_ids) = target_state.hub_session_pushed_ids.get(&fp_key)
            && !prev_ids.is_empty()
            && current_ids.len() >= prev_ids.len()
            && current_ids[..prev_ids.len()] == prev_ids[..]
        {
            let delta = deduped_records.split_off(prev_ids.len());
            (true, delta)
        } else {
            // Emit rewrite tombstone whenever the remote already has prior data for this machine
            // (including after local state reset/upgrade so old segments are cleanly superseded!).
            if remote_machine_exists || target_state.hub_session_fingerprints.contains_key(&fp_key)
            {
                out.rewritten_scopes
                    .push((session.source.clone(), session.session_id.clone()));
            }
            (false, deduped_records)
        };
        if !selected.is_empty() {
            if incremental {
                report.incremental_sessions += 1;
            }
            out.raw_records.extend(selected.iter().cloned());
            out.session_records.push(HubSessionRecords {
                source: session.source.clone(),
                session_id: session.session_id.clone(),
                fingerprint: fingerprint.clone(),
                cwd: session.cwd.clone(),
                incremental,
                records: selected,
            });
        }
        out.new_fingerprints
            .push((fp_key, fingerprint, current_ids));
    }
    Ok(out)
}

/// Push local sessions + incremental parsed records to a running `memex sync serve` hub.
pub fn push_to_hub(
    paths: &Paths,
    config: &UserConfig,
    client: &HubClient,
    options: &PushOptions,
) -> Result<PushReport> {
    let _lock = PushLock::acquire(paths)?;
    let identity = options.resolve_identity(paths)?;
    let mut state = load_push_state(paths);
    let target_key = format!("hub:{}:{}", client.base_url(), identity.uuid);

    let mut report = PushReport {
        machine_id: identity.uuid.clone(),
        label: identity.label.clone(),
        group: options.group.clone(),
        ephemeral: options.ephemeral,
        dry_run: options.dry_run,
        ..Default::default()
    };

    // Reconcile server_epoch, pending_op (ambiguous lost-ack completion), and publisher
    // incarnation/revision BEFORE any idle short-circuit!
    let (remote_state, _reset) =
        reconcile_remote_push_state(paths, &mut state, &target_key, client, &identity.uuid)?;
    let target_state = state.targets.entry(target_key.clone()).or_default();

    let (sessions_by_key, collected_files) = collect_local_corpus(
        paths,
        config,
        target_state,
        options.settle_secs,
        &mut report,
    )?;
    let local_meta = super::meta::collect_local_metadata(paths, &identity.uuid)?;
    let meta_digest = local_meta.digest();
    let idx_watermark = local_index_watermark(paths);

    let corpus_digest = compute_corpus_digest(
        &identity,
        options,
        &format!(
            "{}:{}:{idx_watermark}:{meta_digest}",
            client.token_fingerprint(),
            target_state.server_epoch.as_deref().unwrap_or(""),
        ),
        &sessions_by_key,
        &collected_files,
    );
    if remote_state.exists
        && remote_state.projections_caught_up
        && target_state.last_hub_corpus_digest.as_deref() == Some(corpus_digest.as_str())
    {
        report.sessions_total = sessions_by_key.len();
        report.files_total = collected_files.len();
        report.files_reused = collected_files.len();
        report.index_unchanged = true;
        return Ok(report);
    }

    let sessions = upload_and_record_files(
        client,
        collected_files,
        sessions_by_key,
        target_state,
        options.dry_run,
        &mut report,
    )?;

    let extracted = if options.raw_only {
        ExtractedSessionDelta::default()
    } else {
        extract_changed_session_records(
            paths,
            &sessions,
            target_state,
            remote_state.exists,
            &mut report,
        )?
    };

    if !options.dry_run {
        let vector_shard =
            if let Some(shard) = export_shard_for_records(paths, &extracted.raw_records)? {
                let (zst, shard_sha) = shard.encode_zst()?;
                client.put_vector_shard(&shard_sha, &zst)?;
                Some(VectorShardRef {
                    shard_sha: shard_sha.clone(),
                    model: shard.model,
                    dimensions: shard.dimensions,
                    r2_key: vector_shard_key(&shard_sha),
                    vector_count: shard.entries.len(),
                    created_ms: super::now_ms(),
                })
            } else {
                None
            };

        // Always send an explicit predecessor precondition:
        // - Brand-new machine: `expected_incarnation = None, expected_revision = Some(0)`
        // - Pruned tombstone or live machine: exact `(incarnation, revision)` from `/v1/push/state`!
        let (expected_incarnation, expected_revision) =
            if remote_state.exists || remote_state.deleted {
                (
                    target_state.machine_incarnation.clone(),
                    Some(target_state.machine_revision),
                )
            } else {
                (None, Some(0))
            };
        let sessions_for_state: Vec<(String, Vec<String>)> = sessions
            .iter()
            .map(|s| {
                let mut paths: Vec<String> =
                    s.files.iter().map(|f| f.origin_path.clone()).collect();
                paths.sort();
                paths.dedup();
                (format!("{}:{}", s.source, s.session_id), paths)
            })
            .collect();
        let session_counts_for_state: Vec<(String, u64)> = sessions
            .iter()
            .map(|s| (format!("{}:{}", s.source, s.session_id), s.message_count))
            .collect();
        let op_id = next_or_reuse_op_id(
            target_state,
            &corpus_digest,
            if options.raw_only {
                &[]
            } else {
                &extracted.new_fingerprints
            },
            &sessions_for_state,
            &session_counts_for_state,
        );
        // Persist `pending_op` (including session membership & counts) BEFORE sending so an
        // interrupted retry or lost-ack reconciliation restores complete archive protection!
        save_push_state(paths, &state)?;

        let resp = client.push(&HubPushRequest {
            op_id: Some(op_id),
            machine_id: identity.uuid,
            label: identity.label,
            group: options.group.clone(),
            ephemeral: options.ephemeral,
            expected_incarnation,
            expected_revision,
            sessions,
            session_records: extracted.session_records,
            metadata: (!local_meta.is_empty()).then_some(local_meta),
            vector_shard,
        })?;
        report.records_indexed = resp.records_indexed;
        report.index_published = resp.records_indexed > 0;
        report.index_unchanged = resp.records_indexed == 0 && resp.sessions_unchanged > 0;
        let target_state = state.targets.entry(target_key).or_default();
        for (k, file_paths) in sessions_for_state {
            if !file_paths.is_empty() {
                target_state.session_files.insert(k, file_paths);
            }
        }
        for (k, cnt) in session_counts_for_state {
            target_state.session_msg_counts.insert(k, cnt);
        }
        if !options.raw_only {
            for (k, fp, ids) in extracted.new_fingerprints {
                target_state.hub_session_fingerprints.insert(k.clone(), fp);
                target_state.hub_session_pushed_ids.insert(k, ids);
            }
        }
        if let Some(inc) = resp.incarnation {
            target_state.machine_incarnation = Some(inc);
        }
        if resp.revision > 0 {
            target_state.machine_revision = resp.revision;
        }
        target_state.pending_op = None;
        target_state.last_hub_corpus_digest = Some(corpus_digest);
        save_push_state(paths, &state)?;
    }

    Ok(report)
}

type CollectedCorpus = (
    BTreeMap<(String, String), ArchivedSession>,
    Vec<CollectedFile>,
);

fn meta_mtime_ms(meta: &fs::Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn is_append_only_transcript(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "jsonl" | "ndjson" | "log"
            )
        })
}

pub(super) fn chunk_chain_digest(chunks: &[ArchivedChunk]) -> String {
    if chunks.len() == 1 {
        return chunks[0].sha256.clone();
    }
    let mut hasher = Sha256::new();
    for chunk in chunks {
        hasher.update(chunk.sha256.as_bytes());
        hasher.update(b":");
        hasher.update(chunk.raw_size.to_le_bytes());
        hasher.update(b"\n");
    }
    format!("{:x}", hasher.finalize())
}

/// Stream-verify the ENTIRE previous prefix `[0 .. prev.tracked_size)` against `prev.prefix_sha256`
/// so equal-length edits anywhere earlier in a large file can never corrupt the chunk chain.
/// When the prefix is intact, read ONLY the newly appended bytes `[prev.tracked_size .. new_size)`
/// and return `(delta_bytes, new_full_prefix_sha256)`.
fn try_read_append_delta(
    path: &Path,
    new_size: u64,
    prev: &AppendFileState,
) -> Result<Option<(Vec<u8>, String)>> {
    if new_size <= prev.tracked_size
        || prev.chunks.len() >= MAX_APPEND_CHUNKS
        || prev.prefix_sha256.is_empty()
    {
        return Ok(None);
    }
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut remaining = prev.tracked_size;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let want = (remaining as usize).min(buf.len());
        file.read_exact(&mut buf[..want])?;
        hasher.update(&buf[..want]);
        remaining -= want as u64;
    }
    let prefix_hex = format!("{:x}", hasher.clone().finalize());
    if prefix_hex != prev.prefix_sha256 {
        return Ok(None);
    }

    let delta_len = (new_size - prev.tracked_size) as usize;
    let mut delta = vec![0u8; delta_len];
    file.read_exact(&mut delta)?;
    hasher.update(&delta);
    let new_prefix_sha = format!("{:x}", hasher.finalize());

    Ok(Some((delta, new_prefix_sha)))
}

/// Combined stat stamp for a SQLite database including its `-wal` and `-shm` sidecar files.
/// Whenever any of the three files grows or changes mtime, the stamp changes; when all three
/// are untouched, we skip opening SQLite and avoid writing a `/tmp` online backup.
fn sqlite_stat_stamp(db_path: &Path, main_meta: &fs::Metadata) -> (u64, i64) {
    let mut total_size = main_meta.len();
    let mut max_mtime = meta_mtime_ms(main_meta);
    let base = db_path.as_os_str();
    for suffix in ["-wal", "-shm"] {
        let mut sidecar = base.to_os_string();
        sidecar.push(suffix);
        if let Ok(meta) = fs::metadata(Path::new(&sidecar)) {
            total_size = total_size.saturating_add(meta.len());
            max_mtime = max_mtime.max(meta_mtime_ms(&meta));
        }
    }
    (total_size, max_mtime)
}

/// Compute a deterministic digest of the exact payload that `push_to_hub` would send.
/// If this equals `target_state.last_hub_corpus_digest`, an idle tick does 0 HTTP calls
/// and 0 writes to `push-state.json`.
pub(super) fn compute_corpus_digest(
    identity: &MachineIdentity,
    options: &PushOptions,
    token_fingerprint: &str,
    sessions_by_key: &BTreeMap<(String, String), ArchivedSession>,
    collected_files: &[CollectedFile],
) -> String {
    let mut files_by_session: HashMap<&(String, String), Vec<&CollectedFile>> = HashMap::new();
    for f in collected_files {
        files_by_session.entry(&f.session_key).or_default().push(f);
    }
    let mut hasher = Sha256::new();
    hasher.update(identity.uuid.as_bytes());
    hasher.update(b"\0");
    hasher.update(identity.label.as_bytes());
    hasher.update(b"\0");
    hasher.update(options.group.as_deref().unwrap_or("").as_bytes());
    hasher.update(b"\0");
    hasher.update([
        options.ephemeral as u8,
        options.raw_only as u8,
        options.skip_fingerprint_advance as u8,
    ]);
    hasher.update(token_fingerprint.as_bytes());
    hasher.update(b"\n");

    for (key, session) in sessions_by_key {
        let mut files = files_by_session.remove(key).unwrap_or_default();
        files.sort_by(|a, b| a.origin_path.cmp(&b.origin_path));
        let any_pinned = files.iter().any(|f| f.pinned_streaming);

        hasher.update(session.source.as_bytes());
        hasher.update(b":");
        hasher.update(session.session_id.as_bytes());
        hasher.update(b"|");
        hasher.update(session.title.as_deref().unwrap_or("").as_bytes());
        hasher.update(b"|");
        hasher.update(session.project.as_deref().unwrap_or("").as_bytes());
        hasher.update(b"|");
        hasher.update(session.cwd.as_deref().unwrap_or("").as_bytes());
        hasher.update(b"|");
        if !any_pinned {
            hasher.update(session.last_at.to_le_bytes());
            hasher.update(session.message_count.to_le_bytes());
        }
        let fp_input: String = files
            .iter()
            .map(|f| format!("{}:{}", f.origin_path, f.sha256))
            .collect::<Vec<_>>()
            .join("|");
        let fp = super::sha256_hex(fp_input.as_bytes());
        hasher.update(fp.as_bytes());
        hasher.update(b"\n");
    }

    format!("{:x}", hasher.finalize())
}

/// Collect local sessions and hash/delta/snapshot changed files (skipping replicated `hub://` rows).
pub(super) fn collect_local_corpus(
    paths: &Paths,
    config: &UserConfig,
    target_state: &TargetPushState,
    settle_secs: u64,
    report: &mut PushReport,
) -> Result<CollectedCorpus> {
    let expanded_excludes =
        crate::config::expand_exclude_patterns(config.exclude_paths.clone().unwrap_or_default());
    let excluder = PathExcluder::build(&expanded_excludes)?;

    let rows = load_session_rows(paths)?;
    let mut sessions_by_key: BTreeMap<(String, String), ArchivedSession> = BTreeMap::new();
    let mut seen_paths: HashMap<(String, String), HashSet<String>> = HashMap::new();

    struct PendingFile {
        session_key: (String, String),
        source: crate::types::SourceKind,
        disk_path: PathBuf,
        origin_path: String,
        is_sqlite: bool,
        stat_size: u64,
        mtime_ms: i64,
        pinned_append: Option<AppendFileState>,
        pinned_raw: Option<CachedRawFile>,
    }

    let now_ms = super::now_ms();
    let settle_ms = (settle_secs as i64).saturating_mul(1000);
    let mut pending = Vec::new();
    // Track sessions where at least one indexed source file was temporarily unavailable or
    // actively streaming without a cached snapshot — NEVER replace a session's remote archive
    // with a truncated partial file list (P0.1)!
    let mut incomplete_sessions: HashSet<(String, String)> = HashSet::new();

    for row in rows {
        // Never re-push sessions pulled from the hub replica back to the hub!
        if row.source_path.starts_with(HUB_PATH_PREFIX) {
            continue;
        }
        let source_path = Path::new(&row.source_path);
        if excluder.is_excluded(source_path) {
            continue;
        }

        let source_label = row.source.storage_label().to_string();
        let group_key = (source_label.clone(), row.session_id.clone());
        // Fold ONLY Claude subagent transcripts into their parent session; never fold Claude
        // fork sessions (which have their own distinct session_id and transcript records).
        let is_claude_subagent = row.source == crate::types::SourceKind::Claude
            && (row
                .conversation_kind
                .as_deref()
                .is_some_and(|k| k.eq_ignore_ascii_case("subagent"))
                || row.source_path.contains("/subagents/")
                || row.source_path.contains("\\subagents\\"));
        let effective_session_id = row
            .parent_session_id
            .as_deref()
            .filter(|_| is_claude_subagent)
            .map(ToString::to_string)
            .unwrap_or_else(|| row.session_id.clone());
        let session_key = (source_label.clone(), effective_session_id.clone());

        // Resolve either a regular transcript file OR an underlying SQLite store behind a virtual path.
        let (disk_path, is_sqlite) = if let Ok(meta) = fs::metadata(source_path)
            && meta.is_file()
        {
            (source_path.to_path_buf(), is_sqlite_file(source_path))
        } else if let Some(db_path) = extract_backing_sqlite_path(&row.source_path)
            && !excluder.is_excluded(&db_path)
            && db_path.is_file()
        {
            (db_path, true)
        } else {
            report.non_file_sessions_skipped += 1;
            incomplete_sessions.insert(session_key);
            continue;
        };

        let Ok(meta) = fs::metadata(&disk_path) else {
            report.non_file_sessions_skipped += 1;
            incomplete_sessions.insert(session_key);
            continue;
        };

        let (stat_size, mtime_ms) = if is_sqlite {
            sqlite_stat_stamp(&disk_path, &meta)
        } else {
            (meta.len(), meta_mtime_ms(&meta))
        };

        let origin_str = disk_path.to_string_lossy().into_owned();
        let cached_append = target_state.append_files.get(&origin_str).cloned();
        let skey_for_pin = format!("{}:{}", session_key.0, session_key.1);
        // Never pin a legacy 4-tuple SQLite entry whose exact backup `raw_size` is unverified!
        // For shared active SQLite stores (e.g. OpenClaw/OpenCode), ONLY reuse a cached physical
        // snapshot if THIS logical session was ALREADY committed in a prior snapshot AND its
        // message_count has not changed (clock-independent: protects newly imported historical
        // sessions and edited older sessions too!).
        let cached_raw = target_state
            .raw_files
            .get(&origin_str)
            .filter(|c| !(is_sqlite && c.legacy_raw_size_unverified))
            .filter(|_| {
                !is_sqlite
                    || (target_state.session_files.contains_key(&skey_for_pin)
                        && target_state.session_msg_counts.get(&skey_for_pin)
                            == Some(&row.message_count))
            })
            .cloned();
        let is_actively_streaming =
            settle_ms > 0 && mtime_ms > 0 && now_ms.saturating_sub(mtime_ms) < settle_ms;

        if is_actively_streaming && cached_append.is_none() && cached_raw.is_none() {
            incomplete_sessions.insert(session_key);
            continue;
        }
        let (pinned_append, pinned_raw) = if is_actively_streaming {
            (cached_append, cached_raw)
        } else {
            (None, None)
        };

        let entry = sessions_by_key
            .entry(session_key.clone())
            .or_insert_with(|| ArchivedSession {
                source: source_label.clone(),
                session_id: effective_session_id.clone(),
                title: row.label.clone(),
                project: row
                    .assigned_project
                    .clone()
                    .or_else(|| row.repo_project.clone())
                    .or_else(|| (!row.project.is_empty()).then(|| row.project.clone())),
                repo_project: row.repo_project.clone(),
                git_root: row.git_root.clone(),
                git_common_dir: None,
                cwd: row.cwd.clone(),
                conversation_kind: row.conversation_kind.clone(),
                parent_session_id: row.parent_session_id.clone(),
                started_at: row.started_at,
                last_at: row.last_at,
                message_count: row.message_count,
                files: Vec::new(),
            });

        if row.started_at > 0 && (entry.started_at == 0 || row.started_at < entry.started_at) {
            entry.started_at = row.started_at;
        }
        if row.last_at > entry.last_at {
            entry.last_at = row.last_at;
        }
        if entry.title.is_none() && row.label.is_some() {
            entry.title = row.label.clone();
        }
        if entry.cwd.is_none() && row.cwd.is_some() {
            entry.cwd = row.cwd.clone();
        }
        if group_key != session_key {
            entry.message_count = entry.message_count.saturating_add(row.message_count);
        }

        if !seen_paths
            .entry(session_key.clone())
            .or_default()
            .insert(origin_str.clone())
        {
            continue;
        }

        pending.push(PendingFile {
            session_key,
            source: row.source,
            disk_path,
            origin_path: origin_str,
            is_sqlite,
            stat_size,
            mtime_ms,
            pinned_append,
            pinned_raw,
        });
    }

    // Guard against incomplete analytics inventories: if a logical session previously pushed
    // additional files (e.g. parent + subagent child files) and any omitted file STILL exists
    // on disk — OR fails `fs::metadata` with a non-NotFound error (e.g. temporary unmount/EACCES) —
    // fail closed and defer this session instead of shrinking its remote archive!
    for (session_key, cur_paths) in &seen_paths {
        let skey = format!("{}:{}", session_key.0, session_key.1);
        if let Some(prev_paths) = target_state.session_files.get(&skey) {
            let missing_live_file = prev_paths.iter().any(|prev| {
                if cur_paths.contains(prev) || excluder.is_excluded(Path::new(prev)) {
                    return false;
                }
                match fs::metadata(prev) {
                    Ok(m) => m.is_file(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                    Err(_) => true,
                }
            });
            if missing_live_file {
                incomplete_sessions.insert(session_key.clone());
            }
        }
    }

    if !incomplete_sessions.is_empty() {
        sessions_by_key.retain(|k, _| !incomplete_sessions.contains(k));
        pending.retain(|item| !incomplete_sessions.contains(&item.session_key));
    }

    // Deduplicate SQLite online-backup snapshots per physical `disk_path` BEFORE fanning out
    // across logical sessions (so 100+ Cursor/OpenCode/OpenClaw sessions sharing a single DB
    // trigger exactly ONE online backup + SHA-256 pass instead of N redundant backups!).
    let mut sqlite_paths_to_snapshot: HashSet<PathBuf> = HashSet::new();
    for item in &pending {
        if !item.is_sqlite || item.pinned_append.is_some() || item.pinned_raw.is_some() {
            continue;
        }
        let stat_hit = target_state
            .raw_files
            .get(&item.origin_path)
            .is_some_and(|cached| {
                cached.stat_size == item.stat_size
                    && cached.mtime_ms == item.mtime_ms
                    && !cached.legacy_raw_size_unverified
            });
        if !stat_hit {
            sqlite_paths_to_snapshot.insert(item.disk_path.clone());
        }
    }
    type SqliteSnapshotOutcome = std::result::Result<(std::sync::Arc<Vec<u8>>, String), String>;
    let sqlite_snapshots: HashMap<PathBuf, SqliteSnapshotOutcome> = sqlite_paths_to_snapshot
        .into_par_iter()
        .map(|path| {
            let res = snapshot_sqlite_bytes(&path)
                .map(|raw| {
                    let sha = super::sha256_hex(&raw);
                    (std::sync::Arc::new(raw), sha)
                })
                .map_err(|err| format!("{err:#}"));
            (path, res)
        })
        .collect();

    type FileCollectOutcome = std::result::Result<CollectedFile, ((String, String), String)>;
    let collected_results: Vec<FileCollectOutcome> = pending
        .into_par_iter()
        .map(|item| -> FileCollectOutcome {
            let compressed_origin = item
                .disk_path
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| ext.eq_ignore_ascii_case("zst"));
            let is_append_only =
                !item.is_sqlite && !compressed_origin && is_append_only_transcript(&item.disk_path);
            let rel_hint = compute_rel_hint(item.source, &item.disk_path);

            // Pinned streaming file (settle window active): reuse previous quiet state.
            if let Some(prev) = item.pinned_append {
                let sha256 = chunk_chain_digest(&prev.chunks);
                return Ok(CollectedFile {
                    session_key: item.session_key,
                    origin_path: item.origin_path,
                    rel_hint,
                    raw_size: prev.tracked_size,
                    stat_size: prev.tracked_size,
                    mtime_ms: prev.mtime_ms,
                    compressed_origin,
                    sha256,
                    existing_chunks: prev.chunks,
                    new_delta: None,
                    full_raw: None,
                    new_tail_sha256: Some(prev.prefix_sha256),
                    cached_compressed_size: None,
                    pinned_streaming: true,
                    snapshotted_sqlite: false,
                    is_append_only,
                });
            }
            if let Some(cached) = item.pinned_raw {
                return Ok(CollectedFile {
                    session_key: item.session_key,
                    origin_path: item.origin_path,
                    rel_hint,
                    raw_size: cached.raw_size,
                    stat_size: cached.stat_size,
                    mtime_ms: cached.mtime_ms,
                    compressed_origin,
                    sha256: cached.sha256,
                    existing_chunks: Vec::new(),
                    new_delta: None,
                    full_raw: None,
                    new_tail_sha256: None,
                    cached_compressed_size: Some(cached.compressed_size),
                    pinned_streaming: true,
                    snapshotted_sqlite: false,
                    is_append_only,
                });
            }

            // Append-only transcript fast paths: unchanged OR prefix-verified pure-append delta!
            if is_append_only && let Some(prev) = target_state.append_files.get(&item.origin_path) {
                if prev.tracked_size == item.stat_size && prev.mtime_ms == item.mtime_ms {
                    let sha256 = chunk_chain_digest(&prev.chunks);
                    return Ok(CollectedFile {
                        session_key: item.session_key,
                        origin_path: item.origin_path,
                        rel_hint,
                        raw_size: prev.tracked_size,
                        stat_size: item.stat_size,
                        mtime_ms: item.mtime_ms,
                        compressed_origin,
                        sha256,
                        existing_chunks: prev.chunks.clone(),
                        new_delta: None,
                        full_raw: None,
                        new_tail_sha256: Some(prev.prefix_sha256.clone()),
                        cached_compressed_size: None,
                        pinned_streaming: false,
                        snapshotted_sqlite: false,
                        is_append_only: true,
                    });
                }

                match try_read_append_delta(&item.disk_path, item.stat_size, prev) {
                    Ok(Some((delta_bytes, new_prefix_sha))) => {
                        let delta_sha = super::sha256_hex(&delta_bytes);
                        let mut preview_chunks = prev.chunks.clone();
                        preview_chunks.push(ArchivedChunk {
                            blob_key: format!("blobs/{delta_sha}.zst"),
                            sha256: delta_sha.clone(),
                            raw_size: delta_bytes.len() as u64,
                            compressed_size: 0,
                        });
                        let chain_sha = chunk_chain_digest(&preview_chunks);
                        return Ok(CollectedFile {
                            session_key: item.session_key,
                            origin_path: item.origin_path,
                            rel_hint,
                            raw_size: item.stat_size,
                            stat_size: item.stat_size,
                            mtime_ms: item.mtime_ms,
                            compressed_origin,
                            sha256: chain_sha,
                            existing_chunks: prev.chunks.clone(),
                            new_delta: Some((delta_sha, delta_bytes)),
                            full_raw: None,
                            new_tail_sha256: Some(new_prefix_sha),
                            cached_compressed_size: None,
                            pinned_streaming: false,
                            snapshotted_sqlite: false,
                            is_append_only: true,
                        });
                    }
                    Ok(None) => {}
                    Err(err) => {
                        return Err((
                            item.session_key,
                            format!("read append delta {}: {err:#}", item.disk_path.display()),
                        ));
                    }
                }
            }

            // Stat-cache hit for unchanged non-chunked files (including SQLite via main + -wal + -shm).
            // Crucially uses `cached.raw_size` (exact serialized backup length), NOT `stat_size`!
            // If upgraded from a legacy 4-tuple entry on a SQLite file, take one fresh snapshot
            // so `raw_size` is populated accurately.
            if let Some(cached) = target_state.raw_files.get(&item.origin_path)
                && cached.stat_size == item.stat_size
                && cached.mtime_ms == item.mtime_ms
                && !(item.is_sqlite && cached.legacy_raw_size_unverified)
            {
                return Ok(CollectedFile {
                    session_key: item.session_key,
                    origin_path: item.origin_path,
                    rel_hint,
                    raw_size: cached.raw_size,
                    stat_size: item.stat_size,
                    mtime_ms: item.mtime_ms,
                    compressed_origin,
                    sha256: cached.sha256.clone(),
                    existing_chunks: Vec::new(),
                    new_delta: None,
                    full_raw: None,
                    new_tail_sha256: None,
                    cached_compressed_size: Some(cached.compressed_size),
                    pinned_streaming: false,
                    snapshotted_sqlite: false,
                    is_append_only,
                });
            }

            // Full read / deduplicated SQLite online backup snapshot (isolated per session on error).
            let (raw, sha256) = if item.is_sqlite {
                match sqlite_snapshots.get(&item.disk_path) {
                    Some(Ok((bytes, sha))) => (std::sync::Arc::clone(bytes), sha.clone()),
                    Some(Err(err)) => return Err((item.session_key, err.clone())),
                    None => match snapshot_sqlite_bytes(&item.disk_path) {
                        Ok(bytes) => {
                            let sha = super::sha256_hex(&bytes);
                            (std::sync::Arc::new(bytes), sha)
                        }
                        Err(err) => return Err((item.session_key, format!("{err:#}"))),
                    },
                }
            } else {
                match fs::read(&item.disk_path) {
                    Ok(bytes) => {
                        let sha = super::sha256_hex(&bytes);
                        (std::sync::Arc::new(bytes), sha)
                    }
                    Err(err) => {
                        return Err((
                            item.session_key,
                            format!("read transcript {}: {err}", item.disk_path.display()),
                        ));
                    }
                }
            };
            let raw_size = raw.len() as u64;
            let new_tail_sha256 = is_append_only.then(|| sha256.clone());
            Ok(CollectedFile {
                session_key: item.session_key,
                origin_path: item.origin_path,
                rel_hint,
                raw_size,
                stat_size: item.stat_size,
                mtime_ms: item.mtime_ms,
                compressed_origin,
                sha256,
                existing_chunks: Vec::new(),
                new_delta: None,
                full_raw: Some(raw),
                new_tail_sha256,
                cached_compressed_size: None,
                pinned_streaming: false,
                snapshotted_sqlite: item.is_sqlite,
                is_append_only,
            })
        })
        .collect();

    let mut failed_sessions: HashSet<(String, String)> = HashSet::new();
    let mut collected = Vec::with_capacity(collected_results.len());
    for res in collected_results {
        match res {
            Ok(file) => collected.push(file),
            Err((session_key, err)) => {
                eprintln!(
                    "memex sync push: skipping session {}:{} due to unreadable source file: {err}",
                    session_key.0, session_key.1
                );
                failed_sessions.insert(session_key);
            }
        }
    }
    if !failed_sessions.is_empty() {
        report.non_file_sessions_skipped += failed_sessions.len();
        sessions_by_key.retain(|k, _| !failed_sessions.contains(k));
        collected.retain(|f| !failed_sessions.contains(&f.session_key));
    }

    let unique_snapshotted_dbs: HashSet<&str> = collected
        .iter()
        .filter(|f| f.snapshotted_sqlite)
        .map(|f| f.origin_path.as_str())
        .collect();
    report.sqlite_snapshots_captured = unique_snapshotted_dbs.len();

    Ok((sessions_by_key, collected))
}

pub(super) fn read_or_snapshot_source(path: &Path) -> Result<Vec<u8>> {
    if is_sqlite_file(path) {
        snapshot_sqlite_bytes(path)
    } else {
        fs::read(path).with_context(|| format!("read {}", path.display()))
    }
}

fn is_sqlite_file(path: &Path) -> bool {
    if let Some(ext) = path.extension().and_then(|e| e.to_str())
        && matches!(
            ext.to_ascii_lowercase().as_str(),
            "db" | "sqlite" | "sqlite3" | "vscdb"
        )
    {
        return true;
    }
    if let Ok(mut f) = File::open(path) {
        let mut header = [0u8; 16];
        if f.read_exact(&mut header).is_ok() && &header == b"SQLite format 3\0" {
            return true;
        }
    }
    false
}

/// Extract a real SQLite database file path from a virtual record path like
/// `/path/to/opencode.db/ses_123` or `sqlite:///path/to/store.sqlite#session`.
fn extract_backing_sqlite_path(virtual_path: &str) -> Option<PathBuf> {
    let stripped = virtual_path
        .strip_prefix("sqlite://")
        .unwrap_or(virtual_path);
    let before_fragment = stripped.split('#').next().unwrap_or(stripped);
    let mut current = PathBuf::from(before_fragment);
    loop {
        if current.is_file() && is_sqlite_file(&current) {
            return Some(current);
        }
        if !current.pop() {
            return None;
        }
    }
}

/// Take a consistent read-only snapshot of a live SQLite database using SQLite's online
/// backup API into a temporary file, never modifying or locking out the owning harness.
fn snapshot_sqlite_bytes(source: &Path) -> Result<Vec<u8>> {
    let src = Connection::open_with_flags(
        source,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .with_context(|| format!("open SQLite source {}", source.display()))?;
    src.busy_timeout(std::time::Duration::from_secs(2))?;

    let tmp = tempfile::NamedTempFile::new()?;
    {
        let mut dst = Connection::open(tmp.path())?;
        let backup = rusqlite::backup::Backup::new(&src, &mut dst)
            .with_context(|| format!("start SQLite backup of {}", source.display()))?;
        backup
            .run_to_completion(256, std::time::Duration::from_millis(5), None)
            .with_context(|| format!("backup SQLite {}", source.display()))?;
    }
    fs::read(tmp.path()).with_context(|| format!("read SQLite snapshot of {}", source.display()))
}

fn load_session_rows(paths: &Paths) -> Result<Vec<crate::analytics::SessionDetailRow>> {
    let db_path = analytics_path(&paths.state);
    if !db_path.exists() {
        return Ok(Vec::new());
    }
    let analytics = AnalyticsStore::open_read_only(&db_path)?;
    analytics.query_sessions_detailed_filtered(
        None,
        None,
        None,
        None,
        Some(SessionKindFilter::All),
        None,
    )
}

fn compute_rel_hint(source: crate::types::SourceKind, path: &Path) -> Option<String> {
    let text = path.to_string_lossy();
    match source {
        crate::types::SourceKind::Claude => {
            if let Some((_, rest)) = text.rsplit_once("/projects/") {
                return Some(rest.to_string());
            }
        }
        crate::types::SourceKind::Codex => {
            if let Some((_, rest)) = text.rsplit_once("/sessions/") {
                return Some(format!("sessions/{rest}"));
            }
            if let Some((_, rest)) = text.rsplit_once("/archived_sessions/") {
                return Some(format!("archived_sessions/{rest}"));
            }
        }
        _ => {}
    }
    path.file_name()
        .map(|name| PathBuf::from(name).to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_stat_stamp_tracks_wal_and_shm_changes() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("state.sqlite");
        fs::write(&db, b"SQLite format 3\0main").unwrap();
        let meta = fs::metadata(&db).unwrap();
        let stamp1 = sqlite_stat_stamp(&db, &meta);
        let stamp2 = sqlite_stat_stamp(&db, &meta);
        assert_eq!(stamp1, stamp2);

        // Appending a -wal sidecar changes the combined stat stamp without touching main db.
        let wal = dir.path().join("state.sqlite-wal");
        fs::write(&wal, b"wal-frame-bytes-1234").unwrap();
        let stamp3 = sqlite_stat_stamp(&db, &meta);
        assert_ne!(stamp1, stamp3);
        assert_eq!(stamp3.0, stamp1.0 + 20);
    }

    #[test]
    fn append_delta_detects_pure_append_and_rejects_rewrite() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        // Make initial prefix > 8 KiB so we prove edits at byte 0 (far before the tail) are caught!
        let mut initial = Vec::new();
        for i in 0..400 {
            initial
                .extend_from_slice(format!("{{\"line\":{i},\"pad\":\"abcdefghij\"}}\n").as_bytes());
        }
        fs::write(&path, &initial).unwrap();
        let prev = AppendFileState {
            tracked_size: initial.len() as u64,
            mtime_ms: 1,
            prefix_sha256: super::super::sha256_hex(&initial),
            chunks: vec![ArchivedChunk {
                blob_key: "blobs/a.zst".to_string(),
                sha256: super::super::sha256_hex(&initial),
                raw_size: initial.len() as u64,
                compressed_size: 10,
            }],
        };

        // Pure append: returns ONLY the newly appended bytes!
        let appended = b"{\"line\":999}\n";
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(appended).unwrap();
        }
        let new_size = fs::metadata(&path).unwrap().len();
        let (delta, new_prefix) = try_read_append_delta(&path, new_size, &prev)
            .unwrap()
            .expect("pure append must yield delta");
        assert_eq!(delta, appended);
        let full = fs::read(&path).unwrap();
        assert_eq!(new_prefix, super::super::sha256_hex(&full));

        // Equal-length edit at byte 0 (far before the last 4 KiB!) + append must be REJECTED!
        let mut mutated = full.clone();
        mutated[10] = b'X';
        fs::write(&path, &mutated).unwrap();
        let rewritten_size = fs::metadata(&path).unwrap().len();
        assert!(
            try_read_append_delta(&path, rewritten_size, &prev)
                .unwrap()
                .is_none(),
            "equal-length edit in earlier prefix must reject append delta"
        );
    }

    #[test]
    fn push_state_deserializes_legacy_four_tuple_raw_files() {
        let legacy_json = r#"{
            "targets": {
                "hub:http://127.0.0.1:7742:mid": {
                    "raw_files": {
                        "/tmp/a.jsonl": [1234, 1700000000000, "abcdef", 512]
                    },
                    "last_hub_corpus_digest": "deadbeef"
                }
            }
        }"#;
        let state: PushState = serde_json::from_str(legacy_json).expect("parse legacy push-state");
        let target = state
            .targets
            .get("hub:http://127.0.0.1:7742:mid")
            .expect("target present");
        let entry = target.raw_files.get("/tmp/a.jsonl").expect("entry present");
        assert_eq!(entry.stat_size, 1234);
        assert_eq!(entry.raw_size, 1234);
        assert_eq!(entry.mtime_ms, 1700000000000);
        assert_eq!(entry.sha256, "abcdef");
        assert_eq!(entry.compressed_size, 512);
        assert!(entry.legacy_raw_size_unverified);
    }
}
