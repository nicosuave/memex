//! Zero-server S3/R2/file CAS Unified Tantivy Index + Byte-Size-Tiered Compaction + Range-Read Search.
//!
//! # Architecture
//!
//! ```text
//! index/CURRENT.json                      CAS-protected pointer (If-Match: <etag> / If-None-Match: *)
//! index/segments/<seg_id>/<filename>      immutable Tantivy segment files (exact raw bytes w/ footers)
//! index/hotcache/<seg_id>.zst             immutable per-segment recorded Tantivy open slices (cached forever locally)
//! blobs/<sha256>.zst                      content-addressed zstd transcript chunks & SQLite snapshots
//! sessions/<machine_id>.json              per-machine session catalog (machine-owned, zero CAS contention)
//! ```
//!
//! - **Multi-writer without a server:** Any sandbox builds ONE tiny standalone Tantivy segment
//!   for ONLY its new records, uploads its immutable `<seg_id>/*` + hotcache, and appends the
//!   segment metadata into `index/CURRENT.json` via conditional S3/R2 `If-Match` CAS.
//! - **Fast single-index Range-read search:** Fresh sandboxes fetch `index/CURRENT.json`, load any
//!   uncached per-segment hotcaches in parallel (cached permanently on local disk by immutable
//!   `seg_id`), synthesize `meta.json` in memory, and open **ONE unified Tantivy index** over
//!   bounded LRU-cached HTTP Range GETs.
//! - **Tiered, lock-free compaction + grace-window GC:** Uses Memex's byte-size-tiered peer
//!   selection (never touches the 3 largest segments or segments ≥ 5% of total corpus bytes; merges
//!   4–32 similarly-sized factor-of-2 peers into 1 segment; drops tombstoned docs; CAS-swaps the
//!   peers while preserving any concurrent appends; retires replaced segments for a 15-minute
//!   grace window before physical deletion so in-flight Range-read queries never see a 404).

use super::client::HubClient;
use super::hub::{
    CloudCompactCommitRequest, CloudPushRequest, GroupRow, HUB_PATH_PREFIX, HubPruneRequest,
    HubSearchRequest, HubSessionRecords, MachineRow, MachineSearchSummary, MachinesReport,
    PruneReport, RemoteSearchHit, RemoteSearchReport, RemoteSessionEntry, decode_hub_path,
    encode_hub_path,
};
use super::manifest::{
    ArchivedChunk, ArchivedFile, ArchivedSession, ENCODING_ZSTD, MANIFEST_FORMAT, MachineManifest,
};
use super::push::{
    AppendFileState, PushLock, PushOptions, PushReport, chunk_chain_digest, collect_local_corpus,
    compute_corpus_digest, load_push_state, read_or_snapshot_source, save_push_state,
    tail_sha256_from_slice,
};
use super::restore::{
    PullOptions, PullReport, RestoreOptions, RestoreReport, pull_matched_with, restore_items_with,
};
use super::store::{CasResult, DEFAULT_RANGE_CONCURRENCY, RemoteStore, VersionedObject};
use super::vectors::{VectorShardRef, export_shard_for_records, vector_shard_key};
use crate::config::{Paths, UserConfig};
use crate::index::{QueryOptions, SearchIndex};
use crate::machine_identity::MachineIdentity;
use crate::types::{Record, SourceFilter};
use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tantivy::HasLen;
use tantivy::directory::error::{DeleteError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, MmapDirectory, OwnedBytes, WatchCallback,
    WatchHandle, WritePtr,
};

pub const CAS_INDEX_KEY: &str = "index/CURRENT.json";
const CAS_FORMAT: u32 = 1;
const CAS_MAX_RETRIES: usize = 24;

/// Keep the 3 largest segments untouched during background tiered compaction (mirrors `src/index/compaction.rs`).
pub const CAS_KEEP_LARGEST_SEGMENTS: usize = 3;
/// Segments holding at least 5% of total corpus bytes are never folded by background compaction.
const CAS_COMPACTION_SMALL_SHARE: f64 = 0.05;
/// Small-segment count above which background compaction triggers.
const CAS_COMPACTION_TRIGGER_SMALL: usize = 8;
/// Minimum similarly-sized factor-of-2 peers required for background compaction.
const CAS_COMPACTION_MIN_BG_PEERS: usize = 4;
/// Maximum peers merged in a single compaction pass to keep temp disk & memory bounded.
const CAS_COMPACTION_MAX_PEERS: usize = 32;
/// Maximum total bytes downloaded/merged in one compaction pass (128 MiB).
const CAS_COMPACTION_MAX_MERGE_BYTES: u64 = 128 * 1024 * 1024;
/// Default grace period (15 min) before physically deleting retired segments so active readers
/// never encounter a 404 mid-query.
pub const DEFAULT_GC_GRACE_MS: i64 = 15 * 60 * 1000;

/// Small segment files stored whole inside a segment's immutable hotcache.
const HOTCACHE_WHOLE_FILE_MAX: u64 = 256 * 1024;
/// Tail bytes always captured into the hotcache for every larger segment file (Tantivy footers).
const HOTCACHE_TAIL_BYTES: u64 = 64 * 1024;
/// Aligned HTTP Range page size (128 KiB).
const PAGE_SIZE: u64 = 128 * 1024;
/// Bounded LRU page cache capacity per query (~32 MiB max).
const PAGE_CACHE_MAX_PAGES: usize = 256;

pub fn blob_key(sha256: &str) -> String {
    format!("blobs/{sha256}.zst")
}

pub fn session_catalog_key(machine_id: &str) -> String {
    format!("sessions/{machine_id}.json")
}

pub fn segment_file_key(seg_id: &str, filename: &str) -> String {
    format!("index/segments/{seg_id}/{filename}")
}

pub fn segment_hotcache_key(seg_id: &str) -> String {
    format!("index/hotcache/{seg_id}.zst")
}

/// Unified CAS-protected global index manifest stored at `index/CURRENT.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CasIndexManifest {
    pub format: u32,
    pub generation: u64,
    pub memex_version: String,
    pub schema_fingerprint: String,
    pub updated_ms: i64,
    #[serde(default)]
    pub segments: Vec<CasSegmentEntry>,
    #[serde(default)]
    pub tombstones: Vec<CasTombstone>,
    #[serde(default)]
    pub retired_segments: Vec<RetiredSegment>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CasSegmentEntry {
    pub segment_id: String,
    /// Exact Tantivy `SegmentMeta` JSON object from `meta.json` (`segment_id`, `max_doc`, `deletes`).
    pub segment_meta: serde_json::Value,
    pub max_doc: u32,
    pub total_bytes: u64,
    pub added_gen: u64,
    pub added_ms: i64,
    /// Map from Tantivy segment filename (`<seg_id>.store`, etc.) to exact byte length.
    pub files: BTreeMap<String, u64>,
    pub hotcache_key: String,
    pub hotcache_bytes: u64,
}

/// Tombstone hiding docs from older segments (`added_gen < replaced_at_gen`) when a session is
/// rewritten (non-append) or pruned. Compaction physically drops tombstoned docs during merges.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CasTombstone {
    pub machine_id: String,
    /// Empty string matches all sources for `machine_id` (used when pruning an entire machine).
    pub source: String,
    /// Empty string matches all sessions for `machine_id` (used when pruning an entire machine).
    pub session_id: String,
    /// Segments with `added_gen < replaced_at_gen` have matching docs hidden.
    /// Full machine deletion uses `u64::MAX`.
    pub replaced_at_gen: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetiredSegment {
    pub segment_id: String,
    pub files: Vec<String>,
    pub hotcache_key: String,
    pub retired_ms: i64,
}

impl CasIndexManifest {
    fn new(schema_fingerprint: String) -> Self {
        Self {
            format: CAS_FORMAT,
            generation: 0,
            memex_version: env!("CARGO_PKG_VERSION").to_string(),
            schema_fingerprint,
            updated_ms: super::now_ms(),
            segments: Vec::new(),
            tombstones: Vec::new(),
            retired_segments: Vec::new(),
        }
    }

    fn is_tombstoned(
        &self,
        machine_id: &str,
        source: &str,
        session_id: &str,
        seg_added_gen: u64,
    ) -> bool {
        self.tombstones.iter().any(|t| {
            seg_added_gen < t.replaced_at_gen
                && t.machine_id == machine_id
                && (t.source.is_empty() || t.source == source)
                && (t.session_id.is_empty() || t.session_id == session_id)
        })
    }

    /// Drop any tombstones that can no longer affect any remaining live segment.
    fn gc_obsolete_tombstones(&mut self) {
        let Some(min_gen) = self.segments.iter().map(|s| s.added_gen).min() else {
            self.tombstones.clear();
            return;
        };
        self.tombstones
            .retain(|t| t.replaced_at_gen == u64::MAX || t.replaced_at_gen > min_gen);
    }
}

/// Recorded open slices + small whole files for one immutable Tantivy segment.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SegmentHotcache {
    whole_files: BTreeMap<String, Vec<u8>>,
    slices: BTreeMap<String, Vec<CachedSlice>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CachedSlice {
    offset: u64,
    bytes: Vec<u8>,
}

impl SegmentHotcache {
    fn encode(&self) -> Result<Vec<u8>> {
        let json = serde_json::to_vec(self)?;
        zstd::encode_all(json.as_slice(), 3).context("compress segment hotcache")
    }

    fn decode(compressed: &[u8]) -> Result<Self> {
        let raw = zstd::decode_all(compressed).context("decompress segment hotcache")?;
        serde_json::from_slice(&raw).context("parse segment hotcache")
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CompactReport {
    pub generation: u64,
    pub segments_before: usize,
    pub segments_after: usize,
    pub peers_merged: usize,
    pub bytes_merged: u64,
    pub docs_written: usize,
    pub docs_dropped_by_tombstones: usize,
    pub retired_segments_deleted: usize,
    pub retired_objects_deleted: usize,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CasReadStats {
    pub range_requests: u64,
    pub range_bytes: u64,
    pub hotcache_hits: u64,
    pub page_cache_hits: u64,
    pub hotcaches_fetched: u64,
}

/// Fetch `index/CURRENT.json` with its ETag/version for CAS updates.
pub fn load_cas_manifest(
    store: &RemoteStore,
) -> Result<Option<(CasIndexManifest, VersionedObject)>> {
    let Some(obj) = store.get_with_version(CAS_INDEX_KEY)? else {
        return Ok(None);
    };
    let manifest: CasIndexManifest =
        serde_json::from_slice(&obj.bytes).context("parse index/CURRENT.json")?;
    if manifest.format != CAS_FORMAT {
        bail!(
            "unsupported CAS index format {} (expected {CAS_FORMAT})",
            manifest.format
        );
    }
    Ok(Some((manifest, obj)))
}

/// Push local sessions, append-only raw delta chunks, and 1 standalone Tantivy segment into
/// the zero-server S3/R2 CAS unified index.
pub fn push_to_cas(
    paths: &Paths,
    config: &UserConfig,
    store: &RemoteStore,
    options: &PushOptions,
    auto_compact: bool,
) -> Result<PushReport> {
    let _lock = PushLock::acquire(paths)?;
    let identity = MachineIdentity::resolve(paths, options.ephemeral, options.label.as_deref())?;
    let mut state = load_push_state(paths);
    let target_key = format!("cas:{}:{}", store.label(), identity.uuid);
    let target_state = state.targets.entry(target_key).or_default();

    let mut report = PushReport {
        machine_id: identity.uuid.clone(),
        label: identity.label.clone(),
        group: options.group.clone(),
        ephemeral: options.ephemeral,
        dry_run: options.dry_run,
        ..Default::default()
    };

    let (mut sessions_by_key, collected_files) = collect_local_corpus(
        paths,
        config,
        target_state,
        options.settle_secs,
        &mut report,
    )?;
    let local_meta = super::meta::collect_local_metadata(paths)?;
    let meta_digest = local_meta.digest();

    let corpus_digest = compute_corpus_digest(
        &identity,
        options,
        &format!("{}:{meta_digest}", store.label()),
        &sessions_by_key,
        &collected_files,
    );
    if target_state.last_hub_corpus_digest.as_deref() == Some(corpus_digest.as_str()) {
        report.sessions_total = sessions_by_key.len();
        report.files_total = collected_files.len();
        report.files_reused = collected_files.len();
        report.index_unchanged = true;
        return Ok(report);
    }

    // 1. Check which blob/chunk SHAs already exist in S3/R2 in parallel.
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
    let check_keys: Vec<String> = unique_shas.iter().map(|s| blob_key(s)).collect();
    let existing_sizes = if options.dry_run {
        vec![None; check_keys.len()]
    } else {
        store.head_many_concurrent(check_keys.clone(), 32)?
    };
    let existing_shas: HashSet<String> = unique_shas
        .into_iter()
        .zip(existing_sizes)
        .filter_map(|(sha, sz)| sz.map(|_| sha))
        .collect();

    // 2. Compress missing blobs/chunks in parallel via rayon and upload concurrently.
    enum UploadSource {
        InMemory(Vec<u8>),
        ReadFile(String),
    }
    let mut blobs_to_upload: HashMap<String, UploadSource> = HashMap::new();
    let mut reupload_whole_paths: HashSet<String> = HashSet::new();
    for file in &collected_files {
        if file
            .existing_chunks
            .iter()
            .any(|c| !existing_shas.contains(&c.sha256))
        {
            reupload_whole_paths.insert(file.origin_path.clone());
            continue;
        }
        if let Some((delta_sha, delta_bytes)) = &file.new_delta {
            if !existing_shas.contains(delta_sha) {
                blobs_to_upload
                    .entry(delta_sha.clone())
                    .or_insert_with(|| UploadSource::InMemory(delta_bytes.clone()));
            }
        } else if file.existing_chunks.is_empty() && !existing_shas.contains(&file.sha256) {
            blobs_to_upload
                .entry(file.sha256.clone())
                .or_insert_with(|| match &file.full_raw {
                    Some(raw) => UploadSource::InMemory(raw.clone()),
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
    let mut s3_uploads: Vec<(String, Bytes)> = Vec::new();

    if !reupload_whole_paths.is_empty() {
        let items: Vec<String> = reupload_whole_paths.into_iter().collect();
        let rebuilt: Result<Vec<ReuploadedWhole>> = items
            .into_par_iter()
            .map(|origin| -> Result<ReuploadedWhole> {
                let raw = read_or_snapshot_source(Path::new(&origin))?;
                let raw_len = raw.len() as u64;
                let sha = super::sha256_hex(&raw);
                let tail_sha = tail_sha256_from_slice(&raw);
                let compressed = zstd::encode_all(raw.as_slice(), 3)
                    .with_context(|| format!("compress {origin}"))?;
                Ok(ReuploadedWhole {
                    origin,
                    sha,
                    raw_len,
                    comp_bytes: Bytes::from(compressed),
                    tail_sha,
                })
            })
            .collect();
        for item in rebuilt? {
            let comp_len = item.comp_bytes.len() as u64;
            s3_uploads.push((blob_key(&item.sha), item.comp_bytes));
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
                UploadSource::ReadFile(origin) => read_or_snapshot_source(Path::new(&origin))?,
            };
            let compressed =
                zstd::encode_all(raw.as_slice(), 3).with_context(|| format!("compress {sha}"))?;
            Ok((sha, Bytes::from(compressed)))
        })
        .collect();
    let mut uploaded_sizes: HashMap<String, u64> = HashMap::new();
    for (sha, bytes) in compressed_items? {
        uploaded_sizes.insert(sha.clone(), bytes.len() as u64);
        s3_uploads.push((blob_key(&sha), bytes));
    }

    if !options.dry_run && !s3_uploads.is_empty() {
        store.put_many_concurrent(s3_uploads, 16)?;
    }

    for file in collected_files {
        report.files_total += 1;
        if let Some((sha, raw_len, comp_len, tail_sha)) = reuploaded_whole.get(&file.origin_path) {
            report.files_uploaded += 1;
            report.bytes_uploaded += *comp_len;
            let chunk0 = ArchivedChunk {
                blob_key: blob_key(sha),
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
                        tail_sha256: tail_sha.clone(),
                        chunks: vec![chunk0],
                    },
                );
            }
            target_state.raw_files.insert(
                file.origin_path.clone(),
                (file.stat_size, file.mtime_ms, sha.clone(), *comp_len),
            );
            if let Some(session) = sessions_by_key.get_mut(&file.session_key) {
                session.files.push(ArchivedFile {
                    origin_path: file.origin_path,
                    rel_hint: file.rel_hint,
                    blob_key: blob_key(sha),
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
                blob_key: blob_key(&delta_sha),
                sha256: delta_sha,
                raw_size: delta_bytes.len() as u64,
                compressed_size: delta_comp_size,
            });
            let chain_sha = chunk_chain_digest(&chunks);
            let total_comp: u64 = chunks.iter().map(|c| c.compressed_size).sum();
            let tail_sha = file.new_tail_sha256.unwrap_or_default();
            target_state.append_files.insert(
                file.origin_path.clone(),
                AppendFileState {
                    tracked_size: file.raw_size,
                    mtime_ms: file.mtime_ms,
                    tail_sha256: tail_sha,
                    chunks: chunks.clone(),
                },
            );
            target_state.raw_files.insert(
                file.origin_path.clone(),
                (file.stat_size, file.mtime_ms, chain_sha.clone(), total_comp),
            );
            if let Some(session) = sessions_by_key.get_mut(&file.session_key) {
                session.files.push(ArchivedFile {
                    origin_path: file.origin_path,
                    rel_hint: file.rel_hint,
                    blob_key: blob_key(&chain_sha),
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
                (blob_key(&file.sha256), file.existing_chunks)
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
            (
                file.stat_size,
                file.mtime_ms,
                file.sha256.clone(),
                compressed_size,
            ),
        );
        if file.is_append_only
            && let Some(tail_sha) = file.new_tail_sha256
        {
            target_state.append_files.insert(
                file.origin_path.clone(),
                AppendFileState {
                    tracked_size: file.raw_size,
                    mtime_ms: file.mtime_ms,
                    tail_sha256: tail_sha,
                    chunks: vec![ArchivedChunk {
                        blob_key: blob_key(&file.sha256),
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
                blob_key: blob_key(&file.sha256),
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

    // 3. Collect ONLY new/changed records across changed sessions; detect pure appends vs rewrites.
    let mut records_for_segment: Vec<Record> = Vec::new();
    let mut rewritten_scopes: Vec<(String, String)> = Vec::new();
    let mut new_fingerprints: Vec<(String, String, Vec<String>)> = Vec::new();

    if !options.raw_only && SearchIndex::exists(&paths.index) {
        let index = SearchIndex::open_existing(&paths.index)?;
        let mut doc_id_base = random_doc_id_base();
        for session in &sessions {
            let fp_input: String = session
                .files
                .iter()
                .map(|f| format!("{}:{}", f.origin_path, f.sha256))
                .collect::<Vec<_>>()
                .join("|");
            let fingerprint = super::sha256_hex(fp_input.as_bytes());
            let fp_key = format!("{}:{}", session.source, session.session_id);
            if target_state.hub_session_fingerprints.get(&fp_key) == Some(&fingerprint) {
                continue;
            }
            let mut records = index.records_by_session_id(&session.session_id)?;
            records.retain(|r| {
                r.source.storage_label() == session.source
                    && !r.source_path.starts_with(HUB_PATH_PREFIX)
            });
            if records.is_empty() {
                continue;
            }

            let mut current_ids: Vec<String> = Vec::with_capacity(records.len());
            let mut current_set: HashSet<String> = HashSet::with_capacity(records.len());
            for rec in &records {
                let cid = crate::retrieval::canonical_record_id(rec);
                if current_set.insert(cid.clone()) {
                    current_ids.push(cid);
                }
            }

            let (incremental, selected) = if let Some(prev_ids) =
                target_state.hub_session_pushed_ids.get(&fp_key)
                && !prev_ids.is_empty()
                && prev_ids.iter().all(|id| current_set.contains(id))
            {
                let prev_set: HashSet<&str> = prev_ids.iter().map(String::as_str).collect();
                let delta: Vec<_> = records
                    .into_iter()
                    .filter(|r| {
                        !prev_set.contains(crate::retrieval::canonical_record_id(r).as_str())
                    })
                    .collect();
                (true, delta)
            } else {
                if target_state.hub_session_fingerprints.contains_key(&fp_key) {
                    rewritten_scopes.push((session.source.clone(), session.session_id.clone()));
                }
                (false, records)
            };

            if !selected.is_empty() {
                if incremental {
                    report.incremental_sessions += 1;
                }
                let mut seen_cids = HashSet::with_capacity(selected.len());
                for mut rec in selected {
                    let cid = crate::retrieval::canonical_record_id(&rec);
                    if !seen_cids.insert(cid) {
                        continue;
                    }
                    rec.doc_id = doc_id_base;
                    doc_id_base = doc_id_base.wrapping_add(1);
                    rec.source_path = encode_hub_path(&identity.uuid, &rec.source_path);
                    records_for_segment.push(rec);
                }
            }
            new_fingerprints.push((fp_key, fingerprint, current_ids));
        }
    }

    if !options.dry_run {
        // 4. Write machine-owned session catalog (`sessions/<machine_id>.json`).
        let manifest = MachineManifest {
            format: MANIFEST_FORMAT,
            encoding: ENCODING_ZSTD.to_string(),
            machine_id: identity.uuid.clone(),
            label: identity.label.clone(),
            group: options.group.clone(),
            ephemeral: options.ephemeral,
            updated_ms: super::now_ms(),
            sessions,
        };
        store.put(
            &session_catalog_key(&identity.uuid),
            serde_json::to_vec_pretty(&manifest)?,
        )?;
        if !local_meta.is_empty() {
            sync_cas_metadata(store, &identity.uuid, &local_meta)?;
        }

        // 5. Build 1 standalone Tantivy segment + hotcache and commit via S3/R2 `If-Match` CAS!
        if !records_for_segment.is_empty() || !rewritten_scopes.is_empty() {
            let record_count = records_for_segment.len();
            let uploaded_seg = if !records_for_segment.is_empty() {
                Some(build_and_upload_segment(
                    &CasObjectBackend::Store(store.clone()),
                    records_for_segment,
                )?)
            } else {
                None
            };
            let committed_manifest =
                cas_commit_segment(store, &identity.uuid, uploaded_seg, &rewritten_scopes)?;
            report.records_indexed = record_count;
            report.index_published = record_count > 0;
            report.index_unchanged = record_count == 0;

            // Optional background-style tiered compaction on persistent machines when small
            // peer segments accumulate past the threshold.
            if auto_compact && !options.ephemeral && needs_cas_compaction(&committed_manifest) {
                let _ = compact_cas(store, false, DEFAULT_GC_GRACE_MS);
            }
        } else {
            report.index_unchanged = true;
        }

        for (k, fp, ids) in new_fingerprints {
            target_state.hub_session_fingerprints.insert(k.clone(), fp);
            target_state.hub_session_pushed_ids.insert(k, ids);
        }
        target_state.last_hub_corpus_digest = Some(corpus_digest);
        save_push_state(paths, &state);
    }

    Ok(report)
}

#[derive(Clone)]
enum CasObjectBackend {
    Store(RemoteStore),
    Cloud(HubClient),
}

impl CasObjectBackend {
    fn get_many_concurrent(
        &self,
        keys: Vec<String>,
        concurrency: usize,
    ) -> Result<Vec<Option<Bytes>>> {
        match self {
            Self::Store(store) => store.get_many_concurrent(keys, concurrency),
            Self::Cloud(client) => keys.into_par_iter().map(|k| client.get_r2(&k)).collect(),
        }
    }

    fn get_ranges_concurrent(
        &self,
        requests: Vec<(String, Range<u64>)>,
        concurrency: usize,
    ) -> Result<Vec<Bytes>> {
        match self {
            Self::Store(store) => store.get_ranges_concurrent(requests, concurrency),
            Self::Cloud(client) => requests
                .into_par_iter()
                .map(|(k, r)| client.get_r2_range(&k, r))
                .collect(),
        }
    }

    fn put_many_concurrent(&self, items: Vec<(String, Bytes)>, concurrency: usize) -> Result<()> {
        match self {
            Self::Store(store) => store.put_many_concurrent(items, concurrency),
            Self::Cloud(client) => items
                .into_par_iter()
                .try_for_each(|(k, b)| client.put_r2(&k, &b)),
        }
    }
}

/// Build 1 standalone Tantivy segment in a temp dir, record its exact open byte slices via
/// `RecordingDirectory` into a per-segment hotcache, and upload all immutable files to S3/R2.
fn build_and_upload_segment(
    backend: &CasObjectBackend,
    records: Vec<Record>,
) -> Result<CasSegmentEntry> {
    let tmp = tempfile::tempdir()?;
    let Some(built) = SearchIndex::build_single_segment_in_dir(tmp.path(), records)? else {
        bail!("failed to build standalone Tantivy segment from non-empty record batch");
    };
    let crate::index::BuiltSegment {
        segment_meta,
        segment_id: seg_id,
        max_doc,
        files: file_names,
    } = built;

    let recorded_slices = record_dir_open_slices(tmp.path()).unwrap_or_default();

    let mut files_map = BTreeMap::new();
    let mut total_bytes = 0u64;
    let mut hotcache = SegmentHotcache::default();
    let mut uploads: Vec<(String, Bytes)> = Vec::with_capacity(file_names.len() + 1);

    for name in &file_names {
        let raw = fs::read(tmp.path().join(name))
            .with_context(|| format!("read standalone segment file {name}"))?;
        let size = raw.len() as u64;
        total_bytes = total_bytes.saturating_add(size);
        files_map.insert(name.clone(), size);

        if size <= HOTCACHE_WHOLE_FILE_MAX {
            hotcache.whole_files.insert(name.clone(), raw.clone());
        } else {
            let mut slices = Vec::new();
            if let Some(ranges) = recorded_slices.get(name) {
                for r in ranges {
                    let start = (r.start as usize).min(raw.len());
                    let end = (r.end as usize).min(raw.len());
                    if start < end {
                        slices.push(CachedSlice {
                            offset: start as u64,
                            bytes: raw[start..end].to_vec(),
                        });
                    }
                }
            }
            let tail_len = HOTCACHE_TAIL_BYTES.min(size) as usize;
            let tail_start = raw.len() - tail_len;
            slices.push(CachedSlice {
                offset: tail_start as u64,
                bytes: raw[tail_start..].to_vec(),
            });
            hotcache.slices.insert(name.clone(), slices);
        }

        uploads.push((segment_file_key(&seg_id, name), Bytes::from(raw)));
    }

    let hc_bytes = hotcache.encode()?;
    let hc_len = hc_bytes.len() as u64;
    let hc_key = segment_hotcache_key(&seg_id);
    uploads.push((hc_key.clone(), Bytes::from(hc_bytes)));

    backend.put_many_concurrent(uploads, 16)?;

    Ok(CasSegmentEntry {
        segment_id: seg_id,
        segment_meta,
        max_doc,
        total_bytes,
        added_gen: 0, // stamped inside the CAS commit loop with the exact winning generation
        added_ms: super::now_ms(),
        files: files_map,
        hotcache_key: hc_key,
        hotcache_bytes: hc_len,
    })
}

/// Atomically append a newly uploaded segment (and any rewrite tombstones) into
/// `index/CURRENT.json` via conditional `If-Match` / `If-None-Match` CAS with jittered retry.
fn cas_commit_segment(
    store: &RemoteStore,
    machine_id: &str,
    segment: Option<CasSegmentEntry>,
    rewritten_scopes: &[(String, String)],
) -> Result<CasIndexManifest> {
    let (_, schema_fp) = SearchIndex::current_schema_and_fingerprint()?;

    for attempt in 0..CAS_MAX_RETRIES {
        let current = load_cas_manifest(store)?;
        let (mut manifest, expected) = match current {
            Some((m, ver)) => {
                if m.schema_fingerprint != schema_fp {
                    bail!(
                        "remote CAS index schema fingerprint mismatch (remote {}, local {})",
                        m.schema_fingerprint,
                        schema_fp
                    );
                }
                (m, Some(ver))
            }
            None => (CasIndexManifest::new(schema_fp.clone()), None),
        };

        manifest.generation = manifest.generation.saturating_add(1);
        manifest.updated_ms = super::now_ms();
        let next_gen = manifest.generation;

        for (source, session_id) in rewritten_scopes {
            manifest.tombstones.push(CasTombstone {
                machine_id: machine_id.to_string(),
                source: source.clone(),
                session_id: session_id.clone(),
                replaced_at_gen: next_gen,
            });
        }
        if let Some(mut seg) = segment.clone() {
            seg.added_gen = next_gen;
            manifest.segments.push(seg);
        }

        let payload = serde_json::to_vec_pretty(&manifest)?;
        match store.put_cas(CAS_INDEX_KEY, payload, expected.as_ref())? {
            CasResult::Committed => return Ok(manifest),
            CasResult::PreconditionFailed => {
                cas_backoff(attempt);
            }
        }
    }

    bail!("exceeded {CAS_MAX_RETRIES} CAS retries committing to {CAS_INDEX_KEY}")
}

/// Check whether `manifest` has enough small factor-of-2 byte-size peers to warrant compaction.
pub fn needs_cas_compaction(manifest: &CasIndexManifest) -> bool {
    let small = small_cas_segments(manifest, CAS_KEEP_LARGEST_SEGMENTS, false);
    if small.len() <= CAS_COMPACTION_TRIGGER_SMALL {
        return false;
    }
    select_byte_size_peers(&small, CAS_COMPACTION_MIN_BG_PEERS).len() >= CAS_COMPACTION_MIN_BG_PEERS
}

fn small_cas_segments(
    manifest: &CasIndexManifest,
    keep_largest: usize,
    force: bool,
) -> Vec<&CasSegmentEntry> {
    let mut ordered: Vec<&CasSegmentEntry> = manifest.segments.iter().collect();
    ordered.sort_by_key(|s| std::cmp::Reverse(s.total_bytes));
    if force {
        return ordered;
    }
    let total_bytes: u64 = ordered.iter().map(|s| s.total_bytes).sum();
    let ceiling = ((total_bytes as f64) * CAS_COMPACTION_SMALL_SHARE).ceil() as u64;
    ordered
        .into_iter()
        .skip(keep_largest)
        .filter(|s| s.total_bytes < ceiling.max(1))
        .collect()
}

/// Select the densest factor-of-2 byte-size peer window (mirroring `src/index/compaction.rs`),
/// bounded by `CAS_COMPACTION_MAX_PEERS` and `CAS_COMPACTION_MAX_MERGE_BYTES`.
fn select_byte_size_peers<'a>(
    candidates: &[&'a CasSegmentEntry],
    min_peers: usize,
) -> Vec<&'a CasSegmentEntry> {
    if candidates.len() < min_peers {
        return Vec::new();
    }
    let mut by_size: Vec<&CasSegmentEntry> = candidates.to_vec();
    by_size.sort_by_key(|s| s.total_bytes);

    let mut best = 0..0;
    let mut start = 0usize;
    for end in 0..by_size.len() {
        while by_size[end].total_bytes > by_size[start].total_bytes.saturating_mul(2).max(4096) {
            start += 1;
        }
        if end + 1 - start > best.len() {
            best = start..end + 1;
        }
    }
    if best.len() < min_peers {
        return Vec::new();
    }
    let mut picked = Vec::new();
    let mut acc_bytes = 0u64;
    for seg in &by_size[best] {
        if picked.len() >= CAS_COMPACTION_MAX_PEERS {
            break;
        }
        if !picked.is_empty()
            && acc_bytes.saturating_add(seg.total_bytes) > CAS_COMPACTION_MAX_MERGE_BYTES
        {
            break;
        }
        acc_bytes = acc_bytes.saturating_add(seg.total_bytes);
        picked.push(*seg);
    }
    if picked.len() < min_peers {
        Vec::new()
    } else {
        picked
    }
}

/// Lock-free byte-size-tiered compaction + grace-window GC on `index/CURRENT.json`:
/// 1. Picks a dense factor-of-2 tier of small peer segments (never rewriting the 3 largest!).
/// 2. Downloads ONLY those small peer segments, filters out tombstoned docs, builds 1 merged
///    segment + hotcache, and uploads it.
/// 3. Atomically CAS-swaps `peers -> [merged]` in `index/CURRENT.json` (preserving any segments
///    concurrently appended by other sandboxes!) and moves old peers to `retired_segments`.
/// 4. Physically deletes any `retired_segments` older than `gc_grace_ms` (default 15 min) so
///    in-flight Range-read queries never see a 404.
pub fn compact_cas(store: &RemoteStore, force: bool, gc_grace_ms: i64) -> Result<CompactReport> {
    let Some((manifest, _)) = load_cas_manifest(store)? else {
        return Ok(CompactReport::default());
    };
    let segments_before = manifest.segments.len();

    let min_peers = if force {
        2
    } else {
        CAS_COMPACTION_MIN_BG_PEERS
    };
    let candidates = if force {
        small_cas_segments(&manifest, 0, true)
    } else {
        small_cas_segments(&manifest, CAS_KEEP_LARGEST_SEGMENTS, false)
    };
    let mut peers = select_byte_size_peers(&candidates, min_peers);
    // When `force` is requested and sizes span > 2x (e.g. a small test corpus or tombstone purge),
    // fall back to merging the smallest `<= CAS_COMPACTION_MAX_PEERS` segments under the byte cap.
    if force && peers.is_empty() && manifest.segments.len() >= 2 {
        let mut by_size: Vec<&CasSegmentEntry> = manifest.segments.iter().collect();
        by_size.sort_by_key(|s| s.total_bytes);
        let mut acc = 0u64;
        for seg in by_size {
            if peers.len() >= CAS_COMPACTION_MAX_PEERS {
                break;
            }
            if !peers.is_empty()
                && acc.saturating_add(seg.total_bytes) > CAS_COMPACTION_MAX_MERGE_BYTES
            {
                break;
            }
            acc = acc.saturating_add(seg.total_bytes);
            peers.push(seg);
        }
    }

    let mut report = CompactReport {
        generation: manifest.generation,
        segments_before,
        segments_after: segments_before,
        ..Default::default()
    };

    if peers.len() >= 2 {
        let peer_ids: HashSet<String> = peers.iter().map(|s| s.segment_id.clone()).collect();
        let bytes_merged: u64 = peers.iter().map(|s| s.total_bytes).sum();

        // Download ONLY the selected small peer segments concurrently.
        let mut download_plan: Vec<(String, String)> = Vec::new();
        for seg in &peers {
            for fname in seg.files.keys() {
                download_plan.push((segment_file_key(&seg.segment_id, fname), fname.clone()));
            }
        }
        let keys: Vec<String> = download_plan.iter().map(|(k, _)| k.clone()).collect();
        let payloads = store.get_many_concurrent(keys, 32)?;

        let stage = tempfile::tempdir()?;
        for ((key, fname), maybe_bytes) in download_plan.into_iter().zip(payloads) {
            let bytes = maybe_bytes
                .ok_or_else(|| anyhow!("missing peer segment object {key} during compaction"))?;
            fs::write(stage.path().join(&fname), &bytes)?;
        }

        // Iterate each downloaded peer segment individually so every record is checked against
        // its exact `seg.added_gen` when applying `manifest.tombstones`!
        let mut live_records = Vec::new();
        let mut seen_cids = HashSet::new();
        let mut dropped = 0usize;
        let empty_meta = SearchIndex::empty_meta_template()?;

        for seg in &peers {
            let mut single_meta = empty_meta.clone();
            single_meta["segments"] = serde_json::Value::Array(vec![seg.segment_meta.clone()]);
            single_meta["opstamp"] = serde_json::json!(seg.added_gen);
            fs::write(
                stage.path().join("meta.json"),
                serde_json::to_vec(&single_meta)?,
            )?;

            let mmap = MmapDirectory::open(stage.path())?;
            let single_index = SearchIndex::open_read_only_directory(
                Box::new(mmap),
                format!("cas-peer-{}", seg.segment_id),
            )?;
            single_index.for_each_record(|rec| {
                let (mid, _) = decode_hub_path(&rec.source_path);
                let src = rec.source.storage_label();
                if manifest.is_tombstoned(&mid, src, &rec.session_id, seg.added_gen) {
                    dropped += 1;
                    return Ok(());
                }
                let cid = format!("{}:{}", mid, crate::retrieval::canonical_record_id(&rec));
                if seen_cids.insert(cid) {
                    live_records.push(rec);
                }
                Ok(())
            })?;
        }

        let merged_seg = if !live_records.is_empty() {
            Some(build_and_upload_segment(
                &CasObjectBackend::Store(store.clone()),
                live_records.clone(),
            )?)
        } else {
            None
        };

        // CAS-swap `peer_ids -> [merged_seg]` in `index/CURRENT.json`, preserving any concurrent appends!
        let mut committed = false;
        for attempt in 0..CAS_MAX_RETRIES {
            let Some((mut latest, ver)) = load_cas_manifest(store)? else {
                break;
            };
            // Verify all input peers are still live (another compactor might have already swapped them!).
            let all_present = peer_ids
                .iter()
                .all(|pid| latest.segments.iter().any(|s| &s.segment_id == pid));
            if !all_present {
                // Clean up our unused merged segment and abort cleanly without error.
                if let Some(seg) = &merged_seg {
                    delete_segment_objects(
                        store,
                        &seg.segment_id,
                        seg.files.keys().cloned(),
                        &seg.hotcache_key,
                    );
                }
                break;
            }

            let now = super::now_ms();
            let mut retired = Vec::new();
            latest.segments.retain(|seg| {
                if peer_ids.contains(&seg.segment_id) {
                    retired.push(RetiredSegment {
                        segment_id: seg.segment_id.clone(),
                        files: seg.files.keys().cloned().collect(),
                        hotcache_key: seg.hotcache_key.clone(),
                        retired_ms: now,
                    });
                    false
                } else {
                    true
                }
            });
            latest.generation = latest.generation.saturating_add(1);
            latest.updated_ms = now;
            if let Some(mut seg) = merged_seg.clone() {
                seg.added_gen = latest.generation;
                latest.segments.push(seg);
            }
            latest.retired_segments.extend(retired);
            latest.gc_obsolete_tombstones();

            let payload = serde_json::to_vec_pretty(&latest)?;
            match store.put_cas(CAS_INDEX_KEY, payload, Some(&ver))? {
                CasResult::Committed => {
                    report.generation = latest.generation;
                    report.segments_after = latest.segments.len();
                    report.peers_merged = peer_ids.len();
                    report.bytes_merged = bytes_merged;
                    report.docs_written = live_records.len();
                    report.docs_dropped_by_tombstones = dropped;
                    committed = true;
                    break;
                }
                CasResult::PreconditionFailed => cas_backoff(attempt),
            }
        }
        if !committed && report.peers_merged == 0 {
            // Another compactor won cleanly; fall through to GC check.
        }
    }

    // Grace-window GC: physically delete retired segments older than `gc_grace_ms`!
    let (retired_segs, retired_objs) = gc_expired_retired_segments(store, gc_grace_ms)?;
    report.retired_segments_deleted = retired_segs;
    report.retired_objects_deleted = retired_objs;

    Ok(report)
}

fn gc_expired_retired_segments(store: &RemoteStore, gc_grace_ms: i64) -> Result<(usize, usize)> {
    let now = super::now_ms();
    for attempt in 0..CAS_MAX_RETRIES {
        let Some((mut latest, ver)) = load_cas_manifest(store)? else {
            return Ok((0, 0));
        };
        let mut expired = Vec::new();
        latest.retired_segments.retain(|r| {
            if now.saturating_sub(r.retired_ms) >= gc_grace_ms {
                expired.push(r.clone());
                false
            } else {
                true
            }
        });
        if expired.is_empty() {
            return Ok((0, 0));
        }
        latest.generation = latest.generation.saturating_add(1);
        latest.updated_ms = now;
        let payload = serde_json::to_vec_pretty(&latest)?;
        match store.put_cas(CAS_INDEX_KEY, payload, Some(&ver))? {
            CasResult::Committed => {
                let mut objects_deleted = 0usize;
                for seg in &expired {
                    objects_deleted += delete_segment_objects(
                        store,
                        &seg.segment_id,
                        seg.files.iter().cloned(),
                        &seg.hotcache_key,
                    );
                }
                return Ok((expired.len(), objects_deleted));
            }
            CasResult::PreconditionFailed => cas_backoff(attempt),
        }
    }
    Ok((0, 0))
}

fn delete_segment_objects(
    store: &RemoteStore,
    seg_id: &str,
    files: impl IntoIterator<Item = String>,
    hotcache_key: &str,
) -> usize {
    let mut count = 0usize;
    for fname in files {
        if store.delete(&segment_file_key(seg_id, &fname)).is_ok() {
            count += 1;
        }
    }
    if store.delete(hotcache_key).is_ok() {
        count += 1;
    }
    count
}

/// Search the single unified S3/R2 CAS Tantivy index directly via HTTP Range requests
/// (with immutable on-disk per-segment hotcache + bounded in-memory LRU page cache).
pub fn search_cas(
    paths: &Paths,
    store: &RemoteStore,
    req: &HubSearchRequest,
) -> Result<(RemoteSearchReport, CasReadStats)> {
    let Some((manifest, _)) = load_cas_manifest(store)? else {
        return Ok((
            RemoteSearchReport {
                hits: Vec::new(),
                machines: Vec::new(),
                warnings: Vec::new(),
            },
            CasReadStats::default(),
        ));
    };
    if manifest.segments.is_empty() {
        return Ok((
            RemoteSearchReport {
                hits: Vec::new(),
                machines: Vec::new(),
                warnings: Vec::new(),
            },
            CasReadStats::default(),
        ));
    }

    let (_, schema_fp) = SearchIndex::current_schema_and_fingerprint()?;
    if manifest.schema_fingerprint != schema_fp {
        bail!(
            "remote CAS index schema fingerprint mismatch (remote {}, local {})",
            manifest.schema_fingerprint,
            schema_fp
        );
    }

    // Load machine metadata (label + group) for hit enrichment and --machine/--group filtering.
    let machine_manifests = load_all_session_manifests(store)?;
    let mut machine_meta: HashMap<String, (String, Option<String>)> = HashMap::new();
    let mut allowed_machines: Option<HashSet<String>> =
        if !req.machines.is_empty() || req.group.is_some() {
            Some(HashSet::new())
        } else {
            None
        };
    for m in &machine_manifests {
        machine_meta.insert(m.machine_id.clone(), (m.label.clone(), m.group.clone()));
        if let Some(allowed) = &mut allowed_machines {
            let group_ok = req
                .group
                .as_deref()
                .is_none_or(|g| m.group.as_deref() == Some(g));
            let machine_ok = req.machines.is_empty()
                || req.machines.iter().any(|sel| {
                    m.machine_id.eq_ignore_ascii_case(sel) || m.label.eq_ignore_ascii_case(sel)
                });
            if group_ok && machine_ok {
                allowed.insert(m.machine_id.clone());
            }
        }
    }

    // Open ONE unified Tantivy index over `CasRemoteDirectory` (HTTP Range GETs + hotcache).
    search_manifest_with_backend(
        paths,
        CasObjectBackend::Store(store.clone()),
        &manifest,
        &machine_meta,
        allowed_machines.as_ref(),
        req,
    )
}

/// Push local delta chunks, 1 standalone Tantivy segment, content-addressed vector shard,
/// session records, and full SQLite metadata to a Cloudflare Worker + SQLite DO + R2 control plane.
pub fn push_to_cloud(
    paths: &Paths,
    config: &UserConfig,
    client: &HubClient,
    options: &PushOptions,
) -> Result<PushReport> {
    let _lock = PushLock::acquire(paths)?;
    let identity = MachineIdentity::resolve(paths, options.ephemeral, options.label.as_deref())?;
    let mut state = load_push_state(paths);
    let target_key = format!("cloud:{}:{}", client.base_url(), identity.uuid);
    let target_state = state.targets.entry(target_key).or_default();

    let mut report = PushReport {
        machine_id: identity.uuid.clone(),
        label: identity.label.clone(),
        group: options.group.clone(),
        ephemeral: options.ephemeral,
        dry_run: options.dry_run,
        ..Default::default()
    };

    let (mut sessions_by_key, collected_files) = collect_local_corpus(
        paths,
        config,
        target_state,
        options.settle_secs,
        &mut report,
    )?;
    let local_meta = super::meta::collect_local_metadata(paths)?;
    let meta_digest = local_meta.digest();

    let corpus_digest = compute_corpus_digest(
        &identity,
        options,
        &format!("{}:{meta_digest}", client.token_fingerprint()),
        &sessions_by_key,
        &collected_files,
    );
    if target_state.last_hub_corpus_digest.as_deref() == Some(corpus_digest.as_str()) {
        report.sessions_total = sessions_by_key.len();
        report.files_total = collected_files.len();
        report.files_reused = collected_files.len();
        report.index_unchanged = true;
        return Ok(report);
    }

    // 1. Deduplicate blob/chunk checks against `/v1/blobs/check` and upload missing chunks.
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
    let missing_set: HashSet<String> = if options.dry_run {
        unique_shas
    } else {
        client
            .check_blobs(unique_shas.into_iter().collect())?
            .into_iter()
            .collect()
    };

    enum UploadSource {
        InMemory(Vec<u8>),
        ReadFile(String),
    }
    let mut blobs_to_upload: HashMap<String, UploadSource> = HashMap::new();
    for file in &collected_files {
        if let Some((delta_sha, delta_bytes)) = &file.new_delta {
            if missing_set.contains(delta_sha) {
                blobs_to_upload
                    .entry(delta_sha.clone())
                    .or_insert_with(|| UploadSource::InMemory(delta_bytes.clone()));
            }
        } else if file.existing_chunks.is_empty() && missing_set.contains(&file.sha256) {
            blobs_to_upload
                .entry(file.sha256.clone())
                .or_insert_with(|| match &file.full_raw {
                    Some(raw) => UploadSource::InMemory(raw.clone()),
                    None => UploadSource::ReadFile(file.origin_path.clone()),
                });
        }
    }

    let uploaded_sizes: Result<HashMap<String, u64>> = blobs_to_upload
        .into_par_iter()
        .map(|(sha, src)| -> Result<(String, u64)> {
            let raw = match src {
                UploadSource::InMemory(bytes) => bytes,
                UploadSource::ReadFile(origin) => read_or_snapshot_source(Path::new(&origin))?,
            };
            let compressed =
                zstd::encode_all(raw.as_slice(), 3).with_context(|| format!("compress {sha}"))?;
            let len = compressed.len() as u64;
            if !options.dry_run {
                client.put_blob(&sha, &compressed)?;
            }
            Ok((sha, len))
        })
        .collect();
    let uploaded_sizes = uploaded_sizes?;

    for file in collected_files {
        report.files_total += 1;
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
                blob_key: blob_key(&delta_sha),
                sha256: delta_sha,
                raw_size: delta_bytes.len() as u64,
                compressed_size: delta_comp_size,
            });
            let chain_sha = chunk_chain_digest(&chunks);
            let total_comp: u64 = chunks.iter().map(|c| c.compressed_size).sum();
            let tail_sha = file.new_tail_sha256.unwrap_or_default();
            target_state.append_files.insert(
                file.origin_path.clone(),
                AppendFileState {
                    tracked_size: file.raw_size,
                    mtime_ms: file.mtime_ms,
                    tail_sha256: tail_sha,
                    chunks: chunks.clone(),
                },
            );
            target_state.raw_files.insert(
                file.origin_path.clone(),
                (file.stat_size, file.mtime_ms, chain_sha.clone(), total_comp),
            );
            if let Some(session) = sessions_by_key.get_mut(&file.session_key) {
                session.files.push(ArchivedFile {
                    origin_path: file.origin_path,
                    rel_hint: file.rel_hint,
                    blob_key: blob_key(&chain_sha),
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
                (blob_key(&file.sha256), file.existing_chunks)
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
            (
                file.stat_size,
                file.mtime_ms,
                file.sha256.clone(),
                compressed_size,
            ),
        );
        if file.is_append_only
            && let Some(tail_sha) = file.new_tail_sha256
        {
            target_state.append_files.insert(
                file.origin_path.clone(),
                AppendFileState {
                    tracked_size: file.raw_size,
                    mtime_ms: file.mtime_ms,
                    tail_sha256: tail_sha,
                    chunks: vec![ArchivedChunk {
                        blob_key: blob_key(&file.sha256),
                        sha256: file.sha256.clone(),
                        raw_size: file.raw_size,
                        compressed_size,
                    }],
                },
            );
        }
        if let Some(session) = sessions_by_key.get_mut(&file.session_key) {
            session.files.push(ArchivedFile {
                origin_path: file.origin_path,
                rel_hint: file.rel_hint,
                blob_key: blob_key(&file.sha256),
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

    // 2. Collect incremental/rewritten records + export local embeddings for them.
    let mut records_for_segment: Vec<Record> = Vec::new();
    let mut raw_records_for_vectors: Vec<Record> = Vec::new();
    let mut session_records: Vec<HubSessionRecords> = Vec::new();
    let mut rewritten_scopes: Vec<(String, String)> = Vec::new();
    let mut new_fingerprints: Vec<(String, String, Vec<String>)> = Vec::new();

    if !options.raw_only && SearchIndex::exists(&paths.index) {
        let index = SearchIndex::open_existing(&paths.index)?;
        let mut doc_id_base = random_doc_id_base();
        for session in &sessions {
            let fp_input: String = session
                .files
                .iter()
                .map(|f| format!("{}:{}", f.origin_path, f.sha256))
                .collect::<Vec<_>>()
                .join("|");
            let fingerprint = super::sha256_hex(fp_input.as_bytes());
            let fp_key = format!("{}:{}", session.source, session.session_id);
            if target_state.hub_session_fingerprints.get(&fp_key) == Some(&fingerprint) {
                continue;
            }
            let mut records = index.records_by_session_id(&session.session_id)?;
            records.retain(|r| {
                r.source.storage_label() == session.source
                    && !r.source_path.starts_with(HUB_PATH_PREFIX)
            });
            if records.is_empty() {
                continue;
            }
            let mut current_ids = Vec::with_capacity(records.len());
            let mut current_set = HashSet::with_capacity(records.len());
            for rec in &records {
                let cid = crate::retrieval::canonical_record_id(rec);
                if current_set.insert(cid.clone()) {
                    current_ids.push(cid);
                }
            }
            let (incremental, selected) = if let Some(prev_ids) =
                target_state.hub_session_pushed_ids.get(&fp_key)
                && !prev_ids.is_empty()
                && prev_ids.iter().all(|id| current_set.contains(id))
            {
                let prev_set: HashSet<&str> = prev_ids.iter().map(String::as_str).collect();
                let delta: Vec<_> = records
                    .into_iter()
                    .filter(|r| {
                        !prev_set.contains(crate::retrieval::canonical_record_id(r).as_str())
                    })
                    .collect();
                (true, delta)
            } else {
                if target_state.hub_session_fingerprints.contains_key(&fp_key) {
                    rewritten_scopes.push((session.source.clone(), session.session_id.clone()));
                }
                (false, records)
            };
            if !selected.is_empty() {
                if incremental {
                    report.incremental_sessions += 1;
                }
                raw_records_for_vectors.extend(selected.iter().cloned());
                session_records.push(HubSessionRecords {
                    source: session.source.clone(),
                    session_id: session.session_id.clone(),
                    fingerprint: fingerprint.clone(),
                    incremental,
                    records: selected.clone(),
                });
                let mut seen_cids = HashSet::with_capacity(selected.len());
                for mut rec in selected {
                    let cid = crate::retrieval::canonical_record_id(&rec);
                    if !seen_cids.insert(cid) {
                        continue;
                    }
                    rec.doc_id = doc_id_base;
                    doc_id_base = doc_id_base.wrapping_add(1);
                    rec.source_path = encode_hub_path(&identity.uuid, &rec.source_path);
                    records_for_segment.push(rec);
                }
            }
            new_fingerprints.push((fp_key, fingerprint, current_ids));
        }
    }

    if !options.dry_run {
        let (_, schema_fp) = SearchIndex::current_schema_and_fingerprint()?;
        let backend = CasObjectBackend::Cloud(client.clone());
        let uploaded_seg = if !records_for_segment.is_empty() {
            Some(build_and_upload_segment(&backend, records_for_segment)?)
        } else {
            None
        };
        let vector_shard =
            if let Some(shard) = export_shard_for_records(paths, &raw_records_for_vectors)? {
                let (zst, shard_sha) = shard.encode_zst()?;
                let r2_key = vector_shard_key(&shard_sha);
                client.put_r2(&r2_key, &zst)?;
                Some(VectorShardRef {
                    shard_sha,
                    model: shard.model,
                    dimensions: shard.dimensions,
                    r2_key,
                    vector_count: shard.entries.len(),
                    created_ms: super::now_ms(),
                })
            } else {
                None
            };

        let resp = client.cloud_push(&CloudPushRequest {
            machine_id: identity.uuid,
            label: identity.label,
            group: options.group.clone(),
            ephemeral: options.ephemeral,
            sessions,
            session_records,
            metadata: (!local_meta.is_empty()).then_some(local_meta),
            schema_fingerprint: Some(schema_fp),
            segment: uploaded_seg,
            rewritten_scopes,
            vector_shard,
        })?;
        report.records_indexed = resp.records_indexed;
        report.index_published = resp.records_indexed > 0;
        report.index_unchanged = resp.records_indexed == 0;

        for (k, fp, ids) in new_fingerprints {
            target_state.hub_session_fingerprints.insert(k.clone(), fp);
            target_state.hub_session_pushed_ids.insert(k, ids);
        }
        target_state.last_hub_corpus_digest = Some(corpus_digest);
        save_push_state(paths, &state);
    }

    Ok(report)
}

/// Search a Cloudflare DO + R2 control plane by fetching `GET /v1/cloud/index` and
/// Range-reading the unified Tantivy segments directly via `GET /v1/r2/*` (`206 Partial Content`).
pub fn search_cloud(
    paths: &Paths,
    client: &HubClient,
    req: &HubSearchRequest,
) -> Result<(RemoteSearchReport, CasReadStats)> {
    let manifest = client.cloud_index()?;
    if manifest.segments.is_empty() {
        return Ok((
            RemoteSearchReport {
                hits: Vec::new(),
                machines: Vec::new(),
                warnings: Vec::new(),
            },
            CasReadStats::default(),
        ));
    }
    let (_, schema_fp) = SearchIndex::current_schema_and_fingerprint()?;
    if !manifest.schema_fingerprint.is_empty() && manifest.schema_fingerprint != schema_fp {
        bail!(
            "remote cloud index schema fingerprint mismatch (remote {}, local {})",
            manifest.schema_fingerprint,
            schema_fp
        );
    }

    let machines_rep = client.machines(None, true)?;
    let mut machine_meta: HashMap<String, (String, Option<String>)> = HashMap::new();
    let mut allowed_machines: Option<HashSet<String>> =
        if !req.machines.is_empty() || req.group.is_some() {
            Some(HashSet::new())
        } else {
            None
        };
    for m in &machines_rep.machines {
        machine_meta.insert(m.machine_id.clone(), (m.label.clone(), m.group.clone()));
        if let Some(allowed) = &mut allowed_machines {
            let group_ok = req
                .group
                .as_deref()
                .is_none_or(|g| m.group.as_deref() == Some(g));
            let machine_ok = req.machines.is_empty()
                || req.machines.iter().any(|sel| {
                    m.machine_id.eq_ignore_ascii_case(sel) || m.label.eq_ignore_ascii_case(sel)
                });
            if group_ok && machine_ok {
                allowed.insert(m.machine_id.clone());
            }
        }
    }

    search_manifest_with_backend(
        paths,
        CasObjectBackend::Cloud(client.clone()),
        &manifest,
        &machine_meta,
        allowed_machines.as_ref(),
        req,
    )
}

/// Compact small factor-of-2 peer segments on a Cloudflare DO + R2 control plane (downloading
/// only small peers via `/v1/r2/*`, merging + dropping tombstones, uploading 1 merged segment,
/// and committing atomically via `POST /v1/cloud/compact/commit`).
pub fn compact_cloud(client: &HubClient, force: bool, gc_grace_ms: i64) -> Result<CompactReport> {
    let manifest = client.cloud_index()?;
    let segments_before = manifest.segments.len();
    let min_peers = if force {
        2
    } else {
        CAS_COMPACTION_MIN_BG_PEERS
    };
    let candidates = if force {
        small_cas_segments(&manifest, 0, true)
    } else {
        small_cas_segments(&manifest, CAS_KEEP_LARGEST_SEGMENTS, false)
    };
    let mut peers = select_byte_size_peers(&candidates, min_peers);
    if force && peers.is_empty() && manifest.segments.len() >= 2 {
        let mut by_size: Vec<&CasSegmentEntry> = manifest.segments.iter().collect();
        by_size.sort_by_key(|s| s.total_bytes);
        let mut acc = 0u64;
        for seg in by_size {
            if peers.len() >= CAS_COMPACTION_MAX_PEERS {
                break;
            }
            if !peers.is_empty()
                && acc.saturating_add(seg.total_bytes) > CAS_COMPACTION_MAX_MERGE_BYTES
            {
                break;
            }
            acc = acc.saturating_add(seg.total_bytes);
            peers.push(seg);
        }
    }

    let mut report = CompactReport {
        generation: manifest.generation,
        segments_before,
        segments_after: segments_before,
        ..Default::default()
    };

    let backend = CasObjectBackend::Cloud(client.clone());
    let (peer_ids, merged_seg, bytes_merged, docs_written, dropped) = if peers.len() >= 2 {
        let bytes_merged: u64 = peers.iter().map(|s| s.total_bytes).sum();
        let mut download_plan: Vec<(String, String)> = Vec::new();
        for seg in &peers {
            for fname in seg.files.keys() {
                download_plan.push((segment_file_key(&seg.segment_id, fname), fname.clone()));
            }
        }
        let keys: Vec<String> = download_plan.iter().map(|(k, _)| k.clone()).collect();
        let payloads = backend.get_many_concurrent(keys, 32)?;

        let stage = tempfile::tempdir()?;
        for ((key, fname), maybe_bytes) in download_plan.into_iter().zip(payloads) {
            let bytes = maybe_bytes
                .ok_or_else(|| anyhow!("missing peer segment object {key} during cloud compact"))?;
            fs::write(stage.path().join(&fname), &bytes)?;
        }

        let mut live_records = Vec::new();
        let mut seen_cids = HashSet::new();
        let mut dropped = 0usize;
        let empty_meta = SearchIndex::empty_meta_template()?;

        for seg in &peers {
            let mut single_meta = empty_meta.clone();
            single_meta["segments"] = serde_json::Value::Array(vec![seg.segment_meta.clone()]);
            single_meta["opstamp"] = serde_json::json!(seg.added_gen);
            fs::write(
                stage.path().join("meta.json"),
                serde_json::to_vec(&single_meta)?,
            )?;
            let mmap = MmapDirectory::open(stage.path())?;
            let single_index = SearchIndex::open_read_only_directory(
                Box::new(mmap),
                format!("cloud-peer-{}", seg.segment_id),
            )?;
            single_index.for_each_record(|rec| {
                let (mid, _) = decode_hub_path(&rec.source_path);
                let src = rec.source.storage_label();
                if manifest.is_tombstoned(&mid, src, &rec.session_id, seg.added_gen) {
                    dropped += 1;
                    return Ok(());
                }
                let cid = format!("{}:{}", mid, crate::retrieval::canonical_record_id(&rec));
                if seen_cids.insert(cid) {
                    live_records.push(rec);
                }
                Ok(())
            })?;
        }

        let docs_written = live_records.len();
        let merged = if !live_records.is_empty() {
            Some(build_and_upload_segment(&backend, live_records)?)
        } else {
            None
        };
        let peer_ids: Vec<String> = peers.iter().map(|s| s.segment_id.clone()).collect();
        (peer_ids, merged, bytes_merged, docs_written, dropped)
    } else {
        (Vec::new(), None, 0, 0, 0)
    };

    let commit_resp = client.cloud_compact_commit(&CloudCompactCommitRequest {
        peer_ids,
        merged_segment: merged_seg,
        gc_grace_ms: Some(gc_grace_ms),
    })?;

    report.peers_merged = commit_resp.peers_merged;
    report.bytes_merged = bytes_merged;
    report.docs_written = docs_written;
    report.docs_dropped_by_tombstones = dropped;
    report.retired_segments_deleted = commit_resp.retired_segments_deleted;
    report.retired_objects_deleted = commit_resp.retired_objects_deleted;
    if commit_resp.peers_merged > 0 {
        let added = usize::from(docs_written > 0);
        report.segments_after = segments_before
            .saturating_sub(commit_resp.peers_merged)
            .saturating_add(added);
        report.generation = manifest.generation.saturating_add(1);
    }
    Ok(report)
}

fn search_manifest_with_backend(
    paths: &Paths,
    backend: CasObjectBackend,
    manifest: &CasIndexManifest,
    machine_meta: &HashMap<String, (String, Option<String>)>,
    allowed_machines: Option<&HashSet<String>>,
    req: &HubSearchRequest,
) -> Result<(RemoteSearchReport, CasReadStats)> {
    let counters = Arc::new(CasCounters::default());
    let cas_dir = CasRemoteDirectory::open(paths, backend, manifest, Arc::clone(&counters))?;
    let index = SearchIndex::open_read_only_directory(
        Box::new(cas_dir),
        format!("cas-gen-{}", manifest.generation),
    )?;

    let seg_gen_map: HashMap<String, u64> = manifest
        .segments
        .iter()
        .map(|s| (s.segment_id.clone(), s.added_gen))
        .collect();

    let has_post_filter = !manifest.tombstones.is_empty() || allowed_machines.is_some();
    let fetch_limit = if has_post_filter {
        req.limit.max(1).saturating_mul(4).max(40)
    } else {
        req.limit.max(1)
    };

    let raw_hits = index.search_with_segment_ids(&QueryOptions {
        query: req.query.clone(),
        project: req.project.clone(),
        roles: req.roles.clone(),
        tool: req.tool.clone(),
        session_id: req.session_id.clone(),
        session_scope: None,
        source: req.source,
        since: req.since,
        until: req.until,
        limit: fetch_limit,
    })?;

    let mut hit_counts: HashMap<String, usize> = HashMap::new();
    let mut hits = Vec::new();
    for (score, seg_id, mut record) in raw_hits {
        let (machine_id, origin_path) = decode_hub_path(&record.source_path);
        let seg_gen = seg_gen_map.get(&seg_id).copied().unwrap_or(0);
        if manifest.is_tombstoned(
            &machine_id,
            record.source.storage_label(),
            &record.session_id,
            seg_gen,
        ) {
            continue;
        }
        if let Some(allowed) = allowed_machines
            && !allowed.contains(&machine_id)
        {
            continue;
        }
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
        if hits.len() >= req.limit.max(1) {
            break;
        }
    }

    let machines = hit_counts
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

    Ok((
        RemoteSearchReport {
            hits,
            machines,
            warnings: Vec::new(),
        },
        counters.snapshot(),
    ))
}

/// Load all per-machine session catalogs (`sessions/<machine_id>.json`) concurrently.
pub fn load_all_session_manifests(store: &RemoteStore) -> Result<Vec<MachineManifest>> {
    let listing = store.list_all("sessions")?;
    let keys: Vec<String> = listing
        .into_iter()
        .filter(|o| o.key.ends_with(".json"))
        .map(|o| o.key)
        .collect();
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let payloads = store.get_many_concurrent(keys.clone(), 32)?;
    let mut manifests = Vec::new();
    for (key, maybe_bytes) in keys.into_iter().zip(payloads) {
        let Some(bytes) = maybe_bytes else {
            continue;
        };
        let manifest: MachineManifest =
            serde_json::from_slice(&bytes).with_context(|| format!("parse {key}"))?;
        manifest.validate()?;
        manifests.push(manifest);
    }
    manifests.sort_by_key(|m| std::cmp::Reverse(m.updated_ms));
    Ok(manifests)
}

pub fn list_cas_machines(
    store: &RemoteStore,
    group: Option<&str>,
    expand: bool,
) -> Result<MachinesReport> {
    let manifests = load_all_session_manifests(store)?;
    let mut machines = Vec::new();
    let mut grouped: BTreeMap<String, GroupRow> = BTreeMap::new();

    for m in manifests {
        if let Some(g) = group
            && m.group.as_deref() != Some(g)
        {
            continue;
        }
        let raw_bytes: u64 = m
            .sessions
            .iter()
            .flat_map(|s| &s.files)
            .map(|f| f.raw_size)
            .sum();
        if m.ephemeral && !expand {
            let gname = m.group.clone().unwrap_or_else(|| "ephemeral".to_string());
            let entry = grouped.entry(gname.clone()).or_insert(GroupRow {
                group: gname,
                machines: 0,
                sessions: 0,
                raw_bytes: 0,
                newest_updated_ms: 0,
            });
            entry.machines += 1;
            entry.sessions += m.sessions.len();
            entry.raw_bytes += raw_bytes;
            entry.newest_updated_ms = entry.newest_updated_ms.max(m.updated_ms);
        } else {
            machines.push(MachineRow {
                machine_id: m.machine_id,
                label: m.label,
                group: m.group,
                ephemeral: m.ephemeral,
                updated_ms: m.updated_ms,
                sessions: m.sessions.len(),
                raw_bytes,
            });
        }
    }

    Ok(MachinesReport {
        machines,
        ephemeral_groups: grouped.into_values().collect(),
    })
}

pub fn list_cas_sessions(
    store: &RemoteStore,
    machines_filter: &[String],
    group: Option<&str>,
    source: Option<SourceFilter>,
    project: Option<&str>,
    limit: usize,
) -> Result<Vec<RemoteSessionEntry>> {
    let manifests = load_all_session_manifests(store)?;
    let project_needle = project.map(str::to_ascii_lowercase);
    let mut rows = Vec::new();
    for m in manifests {
        if let Some(g) = group
            && m.group.as_deref() != Some(g)
        {
            continue;
        }
        if !machines_filter.is_empty()
            && !machines_filter.iter().any(|sel| {
                m.machine_id.eq_ignore_ascii_case(sel) || m.label.eq_ignore_ascii_case(sel)
            })
        {
            continue;
        }
        for s in m.sessions {
            if let Some(sf) = source
                && !sf
                    .storage_labels()
                    .iter()
                    .any(|lbl| lbl.eq_ignore_ascii_case(&s.source))
            {
                continue;
            }
            if let Some(needle) = &project_needle
                && !s
                    .project
                    .as_deref()
                    .is_some_and(|p| p.to_ascii_lowercase().contains(needle))
            {
                continue;
            }
            let raw_bytes: u64 = s.files.iter().map(|f| f.raw_size).sum();
            rows.push(RemoteSessionEntry {
                machine_id: m.machine_id.clone(),
                machine_label: m.label.clone(),
                group: m.group.clone(),
                ephemeral: m.ephemeral,
                source: s.source,
                session_id: s.session_id,
                title: s.title,
                project: s.project,
                cwd: s.cwd,
                started_at: s.started_at,
                last_at: s.last_at,
                message_count: s.message_count,
                files: s.files.len(),
                raw_bytes,
            });
        }
    }
    rows.sort_by(|a, b| {
        b.last_at
            .cmp(&a.last_at)
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    rows.truncate(limit);
    Ok(rows)
}

pub fn restore_from_cas(
    paths: &Paths,
    store: &RemoteStore,
    options: &RestoreOptions<'_>,
) -> Result<RestoreReport> {
    let manifests = load_all_session_manifests(store)?;
    let mut items = Vec::new();
    for m in manifests {
        if let Some(g) = options.group
            && m.group.as_deref() != Some(g)
        {
            continue;
        }
        if let Some(sel) = options.machine
            && !m.machine_id.eq_ignore_ascii_case(sel)
            && !m.label.eq_ignore_ascii_case(sel)
        {
            continue;
        }
        for s in m.sessions {
            if let Some(sid) = options.session_id
                && s.session_id != sid
            {
                continue;
            }
            items.push((m.machine_id.clone(), s));
        }
    }
    restore_items_with(paths, options, items, &|sha| {
        let key = blob_key(sha);
        store
            .get(&key)?
            .map(|b| b.to_vec())
            .ok_or_else(|| anyhow!("missing remote blob {key}"))
    })
}

pub fn pull_from_cas(
    config: &UserConfig,
    store: &RemoteStore,
    options: &PullOptions,
) -> Result<PullReport> {
    let manifests = load_all_session_manifests(store)?;
    let mut matches = Vec::new();
    for m in manifests {
        if let Some(g) = options.group.as_deref()
            && m.group.as_deref() != Some(g)
        {
            continue;
        }
        if let Some(sel) = options.machine.as_deref()
            && !m.machine_id.eq_ignore_ascii_case(sel)
            && !m.label.eq_ignore_ascii_case(sel)
        {
            continue;
        }
        for s in m.sessions {
            if s.session_id != options.session_id {
                continue;
            }
            if let Some(src) = options.source.as_deref()
                && !s.source.eq_ignore_ascii_case(src)
            {
                continue;
            }
            matches.push((m.machine_id.clone(), m.label.clone(), s));
        }
    }
    pull_matched_with(config, options, matches, &|sha| {
        let key = blob_key(sha);
        store
            .get(&key)?
            .map(|b| b.to_vec())
            .ok_or_else(|| anyhow!("missing remote blob {key}"))
    })
}

pub fn prune_cas(store: &RemoteStore, req: &HubPruneRequest) -> Result<PruneReport> {
    let mut report = PruneReport {
        dry_run: req.dry_run,
        ..Default::default()
    };

    if req.sweep_orphans {
        let manifests = load_all_session_manifests(store)?;
        let live_shas: HashSet<String> = manifests
            .iter()
            .flat_map(|m| &m.sessions)
            .flat_map(|s| &s.files)
            .flat_map(ArchivedFile::referenced_shas)
            .map(ToString::to_string)
            .collect();
        for obj in store.list_all("blobs")? {
            if let Some(sha) = obj
                .key
                .strip_prefix("blobs/")
                .and_then(|s| s.strip_suffix(".zst"))
                && !live_shas.contains(sha)
            {
                if !req.dry_run {
                    store.delete(&obj.key)?;
                }
                report.objects_deleted += 1;
            }
        }
        if !req.dry_run {
            let (_, deleted) = gc_expired_retired_segments(store, DEFAULT_GC_GRACE_MS)?;
            report.objects_deleted += deleted;
        }
        return Ok(report);
    }

    let cutoff_ms = req
        .older_than_days
        .map(|days| super::now_ms().saturating_sub((days as i64).saturating_mul(86_400_000)));
    let manifests = load_all_session_manifests(store)?;
    let mut deleted_ids = Vec::new();
    for m in manifests {
        if req.ephemeral_only && !m.ephemeral {
            continue;
        }
        if let Some(sel) = &req.machine
            && !m.machine_id.eq_ignore_ascii_case(sel)
            && !m.label.eq_ignore_ascii_case(sel)
        {
            continue;
        }
        if let Some(g) = &req.group
            && m.group.as_deref() != Some(g.as_str())
        {
            continue;
        }
        if let Some(cutoff) = cutoff_ms
            && m.updated_ms > cutoff
        {
            continue;
        }
        deleted_ids.push(m.machine_id);
    }

    if deleted_ids.is_empty() {
        return Ok(report);
    }

    if !req.dry_run {
        for mid in &deleted_ids {
            store.delete(&session_catalog_key(mid))?;
        }
        // Add full-machine tombstones to `index/CURRENT.json` via CAS so pruned machines vanish
        // from search immediately and get physically dropped on the next compaction.
        for attempt in 0..CAS_MAX_RETRIES {
            let Some((mut latest, ver)) = load_cas_manifest(store)? else {
                break;
            };
            latest.generation = latest.generation.saturating_add(1);
            latest.updated_ms = super::now_ms();
            for mid in &deleted_ids {
                latest.tombstones.push(CasTombstone {
                    machine_id: mid.clone(),
                    source: String::new(),
                    session_id: String::new(),
                    replaced_at_gen: u64::MAX,
                });
            }
            let payload = serde_json::to_vec_pretty(&latest)?;
            match store.put_cas(CAS_INDEX_KEY, payload, Some(&ver))? {
                CasResult::Committed => break,
                CasResult::PreconditionFailed => cas_backoff(attempt),
            }
        }
    }

    report.objects_deleted = deleted_ids.len();
    report.machines_deleted = deleted_ids;
    Ok(report)
}

// ---------------------------------------------------------------------------
// RecordingDirectory (captures exact open slices for per-segment hotcaches)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct RecordingDirectory {
    inner: Arc<dyn Directory>,
    recorded: Arc<Mutex<BTreeMap<String, Vec<Range<u64>>>>>,
}

impl std::fmt::Debug for RecordingDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingDirectory").finish()
    }
}

impl RecordingDirectory {
    fn new(inner: Arc<dyn Directory>) -> Self {
        Self {
            inner,
            recorded: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn coalesced_ranges(&self) -> BTreeMap<String, Vec<Range<u64>>> {
        let guard = self.recorded.lock().expect("recorder lock");
        let mut out = BTreeMap::new();
        for (name, ranges) in guard.iter() {
            let mut sorted = ranges.clone();
            sorted.sort_by_key(|r| (r.start, r.end));
            let mut merged: Vec<Range<u64>> = Vec::new();
            for r in sorted {
                if let Some(last) = merged.last_mut()
                    && r.start <= last.end.saturating_add(4096)
                {
                    last.end = last.end.max(r.end);
                    continue;
                }
                merged.push(r);
            }
            out.insert(name.clone(), merged);
        }
        out
    }
}

struct RecordingHandle {
    name: String,
    inner: Arc<dyn FileHandle>,
    recorded: Arc<Mutex<BTreeMap<String, Vec<Range<u64>>>>>,
}

impl std::fmt::Debug for RecordingHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingHandle")
            .field("name", &self.name)
            .finish()
    }
}

impl HasLen for RecordingHandle {
    fn len(&self) -> usize {
        self.inner.len()
    }
}

impl FileHandle for RecordingHandle {
    fn read_bytes(&self, byte_range: Range<usize>) -> std::io::Result<OwnedBytes> {
        if byte_range.start < byte_range.end {
            let mut guard = self.recorded.lock().expect("recorder lock");
            guard
                .entry(self.name.clone())
                .or_default()
                .push(byte_range.start as u64..byte_range.end as u64);
        }
        self.inner.read_bytes(byte_range)
    }
}

impl Directory for RecordingDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let inner = self.inner.get_file_handle(path)?;
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        Ok(Arc::new(RecordingHandle {
            name,
            inner,
            recorded: Arc::clone(&self.recorded),
        }))
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.inner.delete(path)
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.inner.exists(path)
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        self.inner.open_write(path)
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        self.inner.atomic_read(path)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> std::io::Result<()> {
        self.inner.atomic_write(path, data)
    }

    fn sync_directory(&self) -> std::io::Result<()> {
        self.inner.sync_directory()
    }

    fn watch(&self, watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.inner.watch(watch_callback)
    }
}

fn record_dir_open_slices(dir: &Path) -> Result<BTreeMap<String, Vec<Range<u64>>>> {
    let raw_dir: Arc<dyn Directory> = Arc::new(MmapDirectory::open(dir)?);
    let recorder = RecordingDirectory::new(raw_dir);
    let probe = tantivy::Index::open(recorder.clone())?;
    let reader = probe.reader()?;
    let searcher = reader.searcher();
    let text_field = probe.schema().get_field("text").ok();
    for seg in searcher.segment_readers() {
        let _ = seg.get_store_reader(0);
        let _ = seg.fast_fields().u64("doc_id");
        let _ = seg.fast_fields().u64("ts");
        if let Some(field) = text_field {
            let _ = seg.inverted_index(field);
        }
    }
    Ok(recorder.coalesced_ranges())
}

// ---------------------------------------------------------------------------
// CasRemoteDirectory (1 unified Tantivy index over S3/R2 HTTP Range GETs)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CasCounters {
    range_requests: AtomicU64,
    range_bytes: AtomicU64,
    hotcache_hits: AtomicU64,
    page_cache_hits: AtomicU64,
    hotcaches_fetched: AtomicU64,
}

impl CasCounters {
    fn snapshot(&self) -> CasReadStats {
        CasReadStats {
            range_requests: self.range_requests.load(Ordering::Relaxed),
            range_bytes: self.range_bytes.load(Ordering::Relaxed),
            hotcache_hits: self.hotcache_hits.load(Ordering::Relaxed),
            page_cache_hits: self.page_cache_hits.load(Ordering::Relaxed),
            hotcaches_fetched: self.hotcaches_fetched.load(Ordering::Relaxed),
        }
    }
}

struct PageCache {
    max_pages: usize,
    map: HashMap<(String, u64), Bytes>,
    order: VecDeque<(String, u64)>,
}

impl PageCache {
    fn new(max_pages: usize) -> Self {
        Self {
            max_pages,
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&mut self, key: &(String, u64)) -> Option<Bytes> {
        self.map.get(key).cloned()
    }

    fn insert(&mut self, key: (String, u64), value: Bytes) {
        if self.map.contains_key(&key) {
            return;
        }
        while self.map.len() >= self.max_pages {
            if let Some(evicted) = self.order.pop_front() {
                self.map.remove(&evicted);
            } else {
                break;
            }
        }
        self.order.push_back(key.clone());
        self.map.insert(key, value);
    }
}

#[derive(Clone)]
struct CasRemoteDirectory {
    backend: CasObjectBackend,
    meta_json: Vec<u8>,
    /// Map from filename (`<seg_id>.store`) -> `(remote_key, byte_size)`.
    files: Arc<HashMap<String, (String, u64)>>,
    whole_files: Arc<HashMap<String, Vec<u8>>>,
    slices: Arc<HashMap<String, Vec<CachedSlice>>>,
    pages: Arc<Mutex<PageCache>>,
    counters: Arc<CasCounters>,
}

impl std::fmt::Debug for CasRemoteDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CasRemoteDirectory")
            .field("files", &self.files.len())
            .finish()
    }
}

impl CasRemoteDirectory {
    fn open(
        paths: &Paths,
        backend: CasObjectBackend,
        manifest: &CasIndexManifest,
        counters: Arc<CasCounters>,
    ) -> Result<Self> {
        let mut meta_val = SearchIndex::empty_meta_template()?;
        meta_val["segments"] = serde_json::Value::Array(
            manifest
                .segments
                .iter()
                .map(|s| s.segment_meta.clone())
                .collect(),
        );
        meta_val["opstamp"] = serde_json::json!(manifest.generation);
        let meta_json = serde_json::to_vec(&meta_val)?;

        let mut files = HashMap::new();
        for seg in &manifest.segments {
            for (fname, &size) in &seg.files {
                files.insert(
                    fname.clone(),
                    (segment_file_key(&seg.segment_id, fname), size),
                );
            }
        }

        // Load immutable per-segment hotcaches from local disk cache; fetch missing ones in parallel!
        let hc_cache_dir = paths.root.join("sync").join("cas-cache").join("hotcache");
        let _ = fs::create_dir_all(&hc_cache_dir);

        let mut whole_files = HashMap::new();
        let mut slices = HashMap::new();
        let mut to_fetch: Vec<(String, String, PathBuf)> = Vec::new();

        for seg in &manifest.segments {
            let local_hc = hc_cache_dir.join(format!("{}.zst", seg.segment_id));
            if let Ok(compressed) = fs::read(&local_hc)
                && let Ok(hc) = SegmentHotcache::decode(&compressed)
            {
                whole_files.extend(hc.whole_files);
                slices.extend(hc.slices);
                continue;
            }
            to_fetch.push((seg.segment_id.clone(), seg.hotcache_key.clone(), local_hc));
        }

        if !to_fetch.is_empty() {
            let keys: Vec<String> = to_fetch.iter().map(|(_, k, _)| k.clone()).collect();
            counters
                .hotcaches_fetched
                .fetch_add(keys.len() as u64, Ordering::Relaxed);
            let fetched = backend.get_many_concurrent(keys, 32)?;
            for ((_seg_id, _key, local_hc), maybe_bytes) in to_fetch.into_iter().zip(fetched) {
                let Some(compressed) = maybe_bytes else {
                    continue;
                };
                if let Ok(hc) = SegmentHotcache::decode(&compressed) {
                    whole_files.extend(hc.whole_files);
                    slices.extend(hc.slices);
                    if let Ok(mut tmp) = tempfile::NamedTempFile::new_in(&hc_cache_dir)
                        && tmp.write_all(&compressed).is_ok()
                    {
                        let _ = tmp.persist(&local_hc);
                    }
                }
            }
        }

        Ok(Self {
            backend,
            meta_json,
            files: Arc::new(files),
            whole_files: Arc::new(whole_files),
            slices: Arc::new(slices),
            pages: Arc::new(Mutex::new(PageCache::new(PAGE_CACHE_MAX_PAGES))),
            counters,
        })
    }
}

struct CasRemoteFileHandle {
    name: String,
    key: String,
    size: u64,
    dir: CasRemoteDirectory,
}

impl std::fmt::Debug for CasRemoteFileHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CasRemoteFileHandle")
            .field("name", &self.name)
            .field("size", &self.size)
            .finish()
    }
}

impl HasLen for CasRemoteFileHandle {
    fn len(&self) -> usize {
        self.size as usize
    }
}

impl FileHandle for CasRemoteFileHandle {
    fn read_bytes(&self, byte_range: Range<usize>) -> std::io::Result<OwnedBytes> {
        let start = byte_range.start as u64;
        let end = byte_range.end as u64;
        if start >= end {
            return Ok(OwnedBytes::empty());
        }
        if end > self.size {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!(
                    "read {}..{} past EOF {} on {}",
                    start, end, self.size, self.name
                ),
            ));
        }

        // 1. Whole-file hotcache hit.
        if let Some(whole) = self.dir.whole_files.get(&self.name) {
            self.dir
                .counters
                .hotcache_hits
                .fetch_add(1, Ordering::Relaxed);
            return Ok(OwnedBytes::new(whole[byte_range].to_vec()));
        }

        // 2. Recorded slice hotcache hit.
        if let Some(slices) = self.dir.slices.get(&self.name) {
            for slice in slices {
                let s_end = slice.offset + slice.bytes.len() as u64;
                if start >= slice.offset && end <= s_end {
                    self.dir
                        .counters
                        .hotcache_hits
                        .fetch_add(1, Ordering::Relaxed);
                    let rel_start = (start - slice.offset) as usize;
                    let rel_end = (end - slice.offset) as usize;
                    return Ok(OwnedBytes::new(slice.bytes[rel_start..rel_end].to_vec()));
                }
            }
        }

        // 3. Aligned 128 KiB paged reads via bounded LRU PageCache + concurrent S3 Range GETs.
        let first_page = start / PAGE_SIZE;
        let last_page = (end - 1) / PAGE_SIZE;
        let mut page_data: HashMap<u64, Bytes> = HashMap::new();
        let mut missing_pages: Vec<(u64, Range<u64>)> = Vec::new();
        {
            let mut cache = self.dir.pages.lock().expect("page cache lock");
            for page_idx in first_page..=last_page {
                let cache_key = (self.key.clone(), page_idx);
                if let Some(hit) = cache.get(&cache_key) {
                    self.dir
                        .counters
                        .page_cache_hits
                        .fetch_add(1, Ordering::Relaxed);
                    page_data.insert(page_idx, hit);
                } else {
                    let p_start = page_idx * PAGE_SIZE;
                    let p_end = (p_start + PAGE_SIZE).min(self.size);
                    missing_pages.push((page_idx, p_start..p_end));
                }
            }
        }

        if !missing_pages.is_empty() {
            let requests: Vec<(String, Range<u64>)> = missing_pages
                .iter()
                .map(|(_, r)| (self.key.clone(), r.clone()))
                .collect();
            let req_count = requests.len() as u64;
            let fetched = self
                .dir
                .backend
                .get_ranges_concurrent(requests, DEFAULT_RANGE_CONCURRENCY)
                .map_err(std::io::Error::other)?;
            self.dir
                .counters
                .range_requests
                .fetch_add(req_count, Ordering::Relaxed);
            let mut cache = self.dir.pages.lock().expect("page cache lock");
            for ((page_idx, _), bytes) in missing_pages.into_iter().zip(fetched) {
                self.dir
                    .counters
                    .range_bytes
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                cache.insert((self.key.clone(), page_idx), bytes.clone());
                page_data.insert(page_idx, bytes);
            }
        }

        let mut out = Vec::with_capacity((end - start) as usize);
        for page_idx in first_page..=last_page {
            let p_start = page_idx * PAGE_SIZE;
            let page = &page_data[&page_idx];
            let slice_start = start.saturating_sub(p_start) as usize;
            let slice_end = (end - p_start).min(page.len() as u64) as usize;
            out.extend_from_slice(&page[slice_start..slice_end]);
        }
        Ok(OwnedBytes::new(out))
    }
}

impl Directory for CasRemoteDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        if name == "meta.json" {
            return Ok(Arc::new(OwnedBytes::new(self.meta_json.clone())));
        }
        let (key, size) = self
            .files
            .get(name)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        Ok(Arc::new(CasRemoteFileHandle {
            name: name.to_string(),
            key: key.clone(),
            size: *size,
            dir: self.clone(),
        }))
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        Err(DeleteError::IoError {
            io_error: Arc::new(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "read-only CAS remote directory",
            )),
            filepath: path.to_path_buf(),
        })
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            return Ok(false);
        };
        Ok(name == "meta.json" || self.files.contains_key(name))
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        Err(OpenWriteError::IoError {
            io_error: Arc::new(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "read-only CAS remote directory",
            )),
            filepath: path.to_path_buf(),
        })
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        if name == "meta.json" {
            return Ok(self.meta_json.clone());
        }
        let handle = self.get_file_handle(path)?;
        let bytes =
            handle
                .read_bytes(0..handle.len())
                .map_err(|io_error| OpenReadError::IoError {
                    io_error: Arc::new(io_error),
                    filepath: path.to_path_buf(),
                })?;
        Ok(bytes.as_slice().to_vec())
    }

    fn atomic_write(&self, _path: &Path, _data: &[u8]) -> std::io::Result<()> {
        Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "read-only CAS remote directory",
        ))
    }

    fn sync_directory(&self) -> std::io::Result<()> {
        Ok(())
    }

    fn watch(&self, _watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }

    fn acquire_lock(
        &self,
        _lock: &Lock,
    ) -> Result<DirectoryLock, tantivy::directory::error::LockError> {
        Ok(DirectoryLock::from(Box::new(())))
    }
}

fn random_doc_id_base() -> u64 {
    let raw = uuid::Uuid::now_v7().as_u128();
    let mixed = ((raw >> 64) as u64) ^ (raw as u64);
    (mixed & 0x3FFF_FFFF_FF00_0000).max(1 << 24)
}

fn cas_backoff(attempt: usize) {
    let jitter = (uuid::Uuid::now_v7().as_u128() % 25) as u64;
    let delay_ms = (15u64 * (attempt as u64 + 1)).min(250) + jitter;
    std::thread::sleep(std::time::Duration::from_millis(delay_ms));
}

pub const CAS_SESSION_META_KEY: &str = "metadata/session-meta.json";

/// Merge `session-metadata.sqlite` (`session_projects` LWW + `session_tags` union) into
/// `metadata/session-meta.json` via S3/R2 `If-Match` CAS, and write per-machine usage/memory/dream
/// metadata to `metadata/machines/<machine_id>.json`.
fn sync_cas_metadata(
    store: &RemoteStore,
    machine_id: &str,
    meta: &super::meta::MetadataSyncPayload,
) -> Result<()> {
    if !meta.session_meta.is_empty() {
        for attempt in 0..CAS_MAX_RETRIES {
            let current = store.get_with_version(CAS_SESSION_META_KEY)?;
            let mut merged: super::meta::SessionMetaBundle = match &current {
                Some(v) => serde_json::from_slice(&v.bytes).unwrap_or_default(),
                None => super::meta::SessionMetaBundle::default(),
            };

            let mut proj_map: BTreeMap<(String, String), super::meta::SyncedProjectOverride> =
                merged
                    .projects
                    .into_iter()
                    .map(|p| ((p.source.clone(), p.session_id.clone()), p))
                    .collect();
            for p in &meta.session_meta.projects {
                let k = (p.source.clone(), p.session_id.clone());
                match proj_map.get(&k) {
                    Some(existing) if existing.updated_at >= p.updated_at => {}
                    _ => {
                        proj_map.insert(k, p.clone());
                    }
                }
            }
            merged.projects = proj_map.into_values().collect();

            let mut tag_map: BTreeMap<(String, String, String), super::meta::SyncedSessionTag> =
                merged
                    .tags
                    .into_iter()
                    .map(|t| ((t.source.clone(), t.session_id.clone(), t.tag.clone()), t))
                    .collect();
            for t in &meta.session_meta.tags {
                tag_map
                    .entry((t.source.clone(), t.session_id.clone(), t.tag.clone()))
                    .or_insert_with(|| t.clone());
            }
            merged.tags = tag_map.into_values().collect();

            let payload = serde_json::to_vec_pretty(&merged)?;
            match store.put_cas(CAS_SESSION_META_KEY, payload, current.as_ref())? {
                CasResult::Committed => break,
                CasResult::PreconditionFailed => cas_backoff(attempt),
            }
        }
    }

    if !meta.usage_rollups.is_empty()
        || meta.memory_snapshot.is_some()
        || meta.dream_snapshot.is_some()
    {
        let key = format!("metadata/machines/{machine_id}.json");
        let per_machine = serde_json::json!({
            "machine_id": machine_id,
            "updated_ms": super::now_ms(),
            "usage_rollups": meta.usage_rollups,
            "memory_snapshot": meta.memory_snapshot,
            "dream_snapshot": meta.dream_snapshot,
        });
        store.put(&key, serde_json::to_vec_pretty(&per_machine)?)?;
    }
    Ok(())
}

/// Pull and LWW-merge remote `metadata/session-meta.json` into local `state/session-metadata.sqlite`.
pub fn pull_cas_session_meta(paths: &Paths, store: &RemoteStore) -> Result<(usize, usize)> {
    let Some(bytes) = store.get(CAS_SESSION_META_KEY)? else {
        return Ok((0, 0));
    };
    let bundle: super::meta::SessionMetaBundle =
        serde_json::from_slice(&bytes).context("parse metadata/session-meta.json")?;
    super::meta::merge_session_meta(paths, &bundle)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fake_seg(id: &str, bytes: u64, added_gen: u64) -> CasSegmentEntry {
        CasSegmentEntry {
            segment_id: id.to_string(),
            segment_meta: serde_json::json!({ "segment_id": id, "max_doc": 10 }),
            max_doc: 10,
            total_bytes: bytes,
            added_gen,
            added_ms: 0,
            files: BTreeMap::new(),
            hotcache_key: segment_hotcache_key(id),
            hotcache_bytes: 100,
        }
    }

    #[test]
    fn byte_size_tiered_compaction_protects_three_largest_and_picks_factor_of_two_peers() {
        let mut manifest = CasIndexManifest::new("fp".to_string());
        // 3 huge segments that must NEVER be touched by background compaction:
        manifest.segments.push(fake_seg("big1", 500_000_000, 1));
        manifest.segments.push(fake_seg("big2", 400_000_000, 2));
        manifest.segments.push(fake_seg("big3", 300_000_000, 3));
        // 2 medium segments (not enough peers yet)
        manifest.segments.push(fake_seg("med1", 10_000_000, 4));
        manifest.segments.push(fake_seg("med2", 12_000_000, 5));
        // 7 tiny factor-of-2 peers (50–90 KB) -> total small = 9 (> 8 trigger), peer window = 7 (>= 4)!
        for i in 0..7 {
            manifest
                .segments
                .push(fake_seg(&format!("tiny{i}"), 50_000 + i * 5_000, 10 + i));
        }

        assert!(needs_cas_compaction(&manifest));
        let small = small_cas_segments(&manifest, CAS_KEEP_LARGEST_SEGMENTS, false);
        assert!(!small.iter().any(|s| s.segment_id.starts_with("big")));
        let peers = select_byte_size_peers(&small, CAS_COMPACTION_MIN_BG_PEERS);
        assert_eq!(peers.len(), 7);
        assert!(peers.iter().all(|s| s.segment_id.starts_with("tiny")));
    }
}
