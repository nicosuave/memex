//! Cloudflare DO + R2 Range-read Unified Tantivy Index client + Byte-Size-Tiered Compaction.
//!
//! # Architecture
//!
//! ```text
//! Cloudflare SQLite DO                    ACID catalog: machines, sessions, metadata, record_log,
//!                                         cas_meta, cas_segments, cas_tombstones, vector_shards
//! R2 index/segments/<seg_id>/<filename>   immutable Tantivy segment files (exact raw bytes w/ footers)
//! R2 index/hotcache/<seg_id>.zst          immutable per-segment recorded Tantivy open slices (cached locally)
//! R2 blobs/<sha256>.zst                   content-addressed zstd transcript chunks & SQLite snapshots
//! R2 vectors/<sha256>.zst                 content-addressed zstd vector shards
//! ```
//!
//! - **Multi-writer over Cloudflare DO + R2:** Each sandbox builds ONE tiny standalone Tantivy
//!   segment for ONLY its new records, uploads its immutable `<seg_id>/*` + hotcache to R2 via
//!   authenticated Worker routes, and commits the segment + metadata + record_log atomically in
//!   the tenant's SQLite Durable Object (`POST /v1/cloud/push`).
//! - **Fast single-index Range-read search:** Fresh sandboxes fetch `GET /v1/cloud/index`, load any
//!   uncached per-segment hotcaches in parallel (cached permanently on local disk by immutable
//!   `seg_id`), synthesize `meta.json` in memory, and open **ONE unified Tantivy index** over
//!   bounded LRU-cached HTTP `Range` GETs (`GET /v1/r2/*` -> `206 Partial Content`).
//! - **Tiered, conflict-safe compaction + grace-window GC:** Uses Memex's byte-size-tiered peer
//!   selection (never touches the 3 largest segments or segments >= 5% of total corpus bytes; merges
//!   4-32 similarly-sized factor-of-2 peers into 1 segment; drops tombstoned docs; commits with
//!   `base_generation` + `schema_fingerprint` conflict checks so concurrent tombstones are never
//!   resurrected; retires replaced segments for a 15-minute grace window before R2 deletion).

use super::client::HubClient;
use super::hub::{
    CloudCompactCommitRequest, CloudPushRequest, HubSearchRequest, MachineSearchSummary,
    RemoteSearchHit, RemoteSearchReport, decode_hub_path, encode_hub_path,
};
use super::push::{
    ExtractedSessionDelta, PushLock, PushOptions, PushReport, collect_local_corpus,
    compute_corpus_digest, extract_changed_session_records, load_push_state, next_or_reuse_op_id,
    reconcile_remote_push_state, save_push_state, upload_and_record_files,
};
use super::store::DEFAULT_RANGE_CONCURRENCY;
use super::vectors::{VectorShardRef, export_shard_for_records, vector_shard_key};
use crate::config::{Paths, UserConfig};
use crate::index::{QueryOptions, SearchIndex};
use crate::types::Record;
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

pub fn segment_file_key(seg_id: &str, filename: &str) -> String {
    format!("index/segments/{seg_id}/{filename}")
}

pub fn segment_hotcache_key(seg_id: &str) -> String {
    format!("index/hotcache/{seg_id}.zst")
}

/// Unified cloud index manifest returned by `GET /v1/cloud/index`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CasIndexManifest {
    pub format: u32,
    pub generation: u64,
    #[serde(default)]
    pub memex_version: String,
    pub schema_fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_epoch: Option<String>,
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
    pub(crate) fn is_tombstoned(
        &self,
        machine_id: &str,
        source: &str,
        session_id: &str,
        seg_added_gen: u64,
    ) -> bool {
        self.tombstones.iter().any(|t| {
            seg_added_gen < t.replaced_at_gen
                && t.machine_id == machine_id
                && ((t.source.is_empty() && t.session_id.is_empty())
                    || (!t.source.is_empty() && t.source == source && t.session_id == session_id))
        })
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
        let raw = super::decode_zstd_bounded(compressed, 64 * 1024 * 1024)
            .context("decompress segment hotcache")?;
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

fn prepare_segment_records(machine_id: &str, raw_records: Vec<Record>) -> Vec<Record> {
    let mut doc_id_base = random_doc_id_base();
    let mut seen_cids = HashSet::with_capacity(raw_records.len());
    let mut out = Vec::with_capacity(raw_records.len());
    for mut rec in raw_records {
        let cid = crate::retrieval::canonical_record_id(&rec);
        if !seen_cids.insert(cid) {
            continue;
        }
        rec.doc_id = doc_id_base;
        doc_id_base = doc_id_base.wrapping_add(1);
        rec.source_path = encode_hub_path(machine_id, &rec.source_path);
        out.push(rec);
    }
    out
}

/// Build 1 standalone Tantivy segment in a temp dir, record its exact open byte slices via
/// `RecordingDirectory` into a per-segment hotcache, and upload all immutable files to R2.
fn build_and_upload_segment(client: &HubClient, records: Vec<Record>) -> Result<CasSegmentEntry> {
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

    uploads
        .into_par_iter()
        .try_for_each(|(k, b)| client.put_r2(&k, &b))?;

    Ok(CasSegmentEntry {
        segment_id: seg_id,
        segment_meta,
        max_doc,
        total_bytes,
        added_gen: 0, // stamped inside the DO commit with the winning generation
        added_ms: super::now_ms(),
        files: files_map,
        hotcache_key: hc_key,
        hotcache_bytes: hc_len,
    })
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

/// Push local delta chunks, 1 standalone Tantivy segment, content-addressed vector shard,
/// session records, and full SQLite metadata to a Cloudflare Worker + SQLite DO + R2 control plane.
pub fn push_to_cloud(
    paths: &Paths,
    config: &UserConfig,
    client: &HubClient,
    options: &PushOptions,
) -> Result<PushReport> {
    let _lock = PushLock::acquire(paths)?;
    let identity = options.resolve_identity(paths)?;
    let mut state = load_push_state(paths);
    let target_key = format!("cloud:{}:{}", client.base_url(), identity.uuid);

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
    let idx_watermark = super::push::local_index_watermark(paths);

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
    let raw_records_for_vectors = extracted.raw_records.clone();
    let records_for_segment = prepare_segment_records(&identity.uuid, extracted.raw_records);

    if !options.dry_run {
        let (_, schema_fp) = SearchIndex::current_schema_and_fingerprint()?;
        let uploaded_seg = if !records_for_segment.is_empty() {
            Some(build_and_upload_segment(client, records_for_segment)?)
        } else {
            None
        };
        let vector_shard =
            if let Some(shard) = export_shard_for_records(paths, &raw_records_for_vectors)? {
                let (zst, shard_sha) = shard.encode_zst()?;
                let r2_key = vector_shard_key(&shard_sha);
                client.put_vector_shard(&shard_sha, &zst)?;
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
        // Persist `pending_op` (including session membership & counts) before sending so lost-ack
        // reconciliation restores complete archive protection.
        save_push_state(paths, &state)?;

        let resp = client.cloud_push(&CloudPushRequest {
            op_id: Some(op_id),
            memex_version: Some(env!("CARGO_PKG_VERSION").to_string()),
            machine_id: identity.uuid,
            label: identity.label,
            group: options.group.clone(),
            ephemeral: options.ephemeral,
            expected_incarnation,
            expected_revision,
            sessions,
            session_records: extracted.session_records,
            metadata: (!local_meta.is_empty()).then_some(local_meta),
            schema_fingerprint: Some(schema_fp),
            segment: uploaded_seg,
            rewritten_scopes: extracted.rewritten_scopes,
            vector_shard,
        })?;
        report.records_indexed = resp.records_indexed;
        report.index_published = resp.records_indexed > 0;
        report.index_unchanged = resp.records_indexed == 0;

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

/// Export all local embeddings in `paths.vectors` for indexed records (including pulled replica
/// records, e.g. on a Modal GPU/CPU worker), upload the content-addressed zstd shard via
/// `PUT /v1/vectors/shards/<sha>`, and register it via `POST /v1/vectors/register`.
/// Works identically against both Cloudflare DO+R2 and self-hosted `memex sync serve` hubs!
/// Skips uploading if that exact `shard_sha` is already registered remotely.
pub fn push_vectors_to_cloud(paths: &Paths, client: &HubClient) -> Result<Option<VectorShardRef>> {
    if !SearchIndex::exists(&paths.index) {
        return Ok(None);
    }
    let index = SearchIndex::open_existing(&paths.index)?;
    let mut all_records = Vec::new();
    index.for_each_record(|rec| {
        all_records.push(rec);
        Ok(())
    })?;
    let Some(shard) = export_shard_for_records(paths, &all_records)? else {
        return Ok(None);
    };
    let (zst, shard_sha) = shard.encode_zst()?;
    let existing = client.vectors().unwrap_or_default();
    if let Some(found) = existing.into_iter().find(|s| s.shard_sha == shard_sha) {
        return Ok(Some(found));
    }
    let r2_key = vector_shard_key(&shard_sha);
    client.put_vector_shard(&shard_sha, &zst)?;
    let shard_ref = VectorShardRef {
        shard_sha,
        model: shard.model,
        dimensions: shard.dimensions,
        r2_key,
        vector_count: shard.entries.len(),
        created_ms: super::now_ms(),
    };
    client.register_vector_shard(&shard_ref)?;
    Ok(Some(shard_ref))
}

/// Open the remote Cloudflare DO + R2 unified Tantivy index as a read-only `SearchIndex`
/// over authenticated HTTP Range GETs (`/v1/r2/*`) + immutable local per-segment hotcaches.
/// Used by native federation (`src/machine.rs`) when talking to a Cloudflare DO backend.
pub fn open_cloud_index(
    paths: &Paths,
    client: &HubClient,
) -> Result<Option<(SearchIndex, CasIndexManifest)>> {
    let manifest = client.cloud_index()?;
    if manifest.segments.is_empty() {
        return Ok(None);
    }
    let (_, schema_fp) = SearchIndex::current_schema_and_fingerprint()?;
    if !manifest.schema_fingerprint.is_empty() && manifest.schema_fingerprint != schema_fp {
        bail!(
            "remote cloud index schema fingerprint mismatch (remote {}, local {})",
            manifest.schema_fingerprint,
            schema_fp
        );
    }
    let counters = Arc::new(CasCounters::default());
    let cas_dir = CasRemoteDirectory::open(paths, client.clone(), &manifest, counters)?;
    let index = SearchIndex::open_read_only_directory(
        Box::new(cas_dir),
        format!("cloud-gen-{}", manifest.generation),
    )?;
    Ok(Some((index, manifest)))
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

    search_manifest_with_client(
        paths,
        client.clone(),
        &manifest,
        &machine_meta,
        allowed_machines.as_ref(),
        req,
    )
}

/// Compact small factor-of-2 peer segments on a Cloudflare DO + R2 control plane (downloading
/// only small peers via `/v1/r2/*`, merging + dropping tombstones, uploading 1 merged segment,
/// and committing atomically via `POST /v1/cloud/compact/commit`). Validates local Tantivy schema
/// fingerprint BEFORE merging and retries cleanly on `409 Conflict` if new tombstones arrived.
pub fn compact_cloud(client: &HubClient, force: bool, gc_grace_ms: i64) -> Result<CompactReport> {
    let (_, local_schema_fp) = SearchIndex::current_schema_and_fingerprint()?;
    for _rebuild in 0..4 {
        let manifest = client.cloud_index()?;
        if !manifest.schema_fingerprint.is_empty()
            && !manifest.segments.is_empty()
            && manifest.schema_fingerprint != local_schema_fp
        {
            bail!(
                "refusing to compact cloud index with schema fingerprint {} using local schema {}",
                manifest.schema_fingerprint,
                local_schema_fp
            );
        }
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

        let (peer_ids, merged_seg, bytes_merged, docs_written, dropped) = if peers.len() >= 2 {
            let bytes_merged: u64 = peers.iter().map(|s| s.total_bytes).sum();
            let mut download_plan: Vec<(String, String)> = Vec::new();
            for seg in &peers {
                for fname in seg.files.keys() {
                    download_plan.push((segment_file_key(&seg.segment_id, fname), fname.clone()));
                }
            }
            let keys: Vec<String> = download_plan.iter().map(|(k, _)| k.clone()).collect();
            let payloads: Result<Vec<Option<Bytes>>> =
                keys.into_par_iter().map(|k| client.get_r2(&k)).collect();
            let payloads = payloads?;

            let stage = tempfile::tempdir()?;
            for ((key, fname), maybe_bytes) in download_plan.into_iter().zip(payloads) {
                let bytes = maybe_bytes.ok_or_else(|| {
                    anyhow!("missing peer segment object {key} during cloud compact")
                })?;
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
                Some(build_and_upload_segment(client, live_records)?)
            } else {
                None
            };
            let peer_ids: Vec<String> = peers.iter().map(|s| s.segment_id.clone()).collect();
            (peer_ids, merged, bytes_merged, docs_written, dropped)
        } else {
            (Vec::new(), None, 0, 0, 0)
        };

        let allow_empty_merge = merged_seg.is_none() && !peer_ids.is_empty();
        let Some(commit_resp) = client.cloud_compact_commit(&CloudCompactCommitRequest {
            base_generation: Some(manifest.generation),
            schema_fingerprint: Some(local_schema_fp.clone()),
            peer_ids,
            merged_segment: merged_seg,
            allow_empty_merge,
            gc_grace_ms: Some(gc_grace_ms),
        })?
        else {
            // 409 Conflict (stale base_generation due to concurrent tombstones or peer swap):
            // re-read the manifest and rebuild cleanly!
            continue;
        };

        report.peers_merged = commit_resp.peers_merged;
        report.bytes_merged = bytes_merged;
        report.docs_written = docs_written;
        report.docs_dropped_by_tombstones = dropped;
        report.retired_segments_deleted = commit_resp.retired_segments_deleted;
        report.retired_objects_deleted = commit_resp.retired_objects_deleted;
        if let Some(next_gen) = commit_resp.generation {
            report.generation = next_gen;
        } else if commit_resp.peers_merged > 0 {
            report.generation = manifest.generation.saturating_add(1);
        }
        if let Some(seg_after) = commit_resp.segments_after {
            report.segments_after = seg_after;
        } else if commit_resp.peers_merged > 0 {
            let added = usize::from(docs_written > 0);
            report.segments_after = segments_before
                .saturating_sub(commit_resp.peers_merged)
                .saturating_add(added);
        }
        return Ok(report);
    }
    bail!("cloud compaction exceeded rebuild retries due to concurrent tombstones/compactions")
}

fn search_manifest_with_client(
    paths: &Paths,
    client: HubClient,
    manifest: &CasIndexManifest,
    machine_meta: &HashMap<String, (String, Option<String>)>,
    allowed_machines: Option<&HashSet<String>>,
    req: &HubSearchRequest,
) -> Result<(RemoteSearchReport, CasReadStats)> {
    let counters = Arc::new(CasCounters::default());
    let cas_dir = CasRemoteDirectory::open(paths, client, manifest, Arc::clone(&counters))?;
    let index = SearchIndex::open_read_only_directory(
        Box::new(cas_dir),
        format!("cloud-gen-{}", manifest.generation),
    )?;

    let seg_gen_map: HashMap<String, u64> = manifest
        .segments
        .iter()
        .map(|s| (s.segment_id.clone(), s.added_gen))
        .collect();

    let want = req.limit.max(1);
    let has_post_filter = !manifest.tombstones.is_empty() || allowed_machines.is_some();
    let mut fetch_limit = if has_post_filter {
        want.saturating_mul(4).max(40)
    } else {
        want
    };
    let max_fetch = want.saturating_mul(16).max(200);

    let mut hit_counts: HashMap<String, usize> = HashMap::new();
    let mut hits = Vec::new();
    loop {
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
        let raw_len = raw_hits.len();
        hit_counts.clear();
        hits.clear();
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
            if hits.len() >= want {
                break;
            }
        }
        if !has_post_filter
            || hits.len() >= want
            || raw_len < fetch_limit
            || fetch_limit >= max_fetch
        {
            break;
        }
        fetch_limit = fetch_limit.saturating_mul(2).min(max_fetch);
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
// CasRemoteDirectory (1 unified Tantivy index over R2 HTTP Range GETs)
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
    client: HubClient,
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
        client: HubClient,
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

        // Load immutable per-segment hotcaches from local disk cache (namespaced by hub URL so
        // two hubs/tenants never collide on disk!); fetch missing ones in parallel.
        let hc_cache_dir = paths.root.join("sync").join("cas-cache").join("hotcache");
        let _ = fs::create_dir_all(&hc_cache_dir);
        let hub_scope = &super::sha256_hex(client.base_url().as_bytes())[..12];

        let mut whole_files: HashMap<String, Vec<u8>> = HashMap::new();
        let mut slices: HashMap<String, Vec<CachedSlice>> = HashMap::new();
        let mut to_fetch: Vec<(CasSegmentEntry, PathBuf)> = Vec::new();

        // Only merge hotcache entries whose filename belongs strictly to THIS segment (`<seg_id>.*`),
        // is declared in `seg.files`, and matches the manifest's declared byte length!
        let merge_verified_hotcache =
            |seg: &CasSegmentEntry,
             hc: SegmentHotcache,
             whole_out: &mut HashMap<String, Vec<u8>>,
             slices_out: &mut HashMap<String, Vec<CachedSlice>>| {
                let prefix = format!("{}.", seg.segment_id);
                for (fname, bytes) in hc.whole_files {
                    if !fname.starts_with(&prefix) {
                        continue;
                    }
                    if seg
                        .files
                        .get(&fname)
                        .is_some_and(|&expected| bytes.len() as u64 == expected)
                    {
                        whole_out.insert(fname, bytes);
                    }
                }
                for (fname, seg_slices) in hc.slices {
                    if !fname.starts_with(&prefix) {
                        continue;
                    }
                    let Some(&expected) = seg.files.get(&fname) else {
                        continue;
                    };
                    let valid: Vec<CachedSlice> = seg_slices
                        .into_iter()
                        .filter(|s| s.offset.saturating_add(s.bytes.len() as u64) <= expected)
                        .collect();
                    if !valid.is_empty() {
                        slices_out.insert(fname, valid);
                    }
                }
            };

        for seg in &manifest.segments {
            let local_hc = hc_cache_dir.join(format!("{hub_scope}_{}.zst", seg.segment_id));
            if let Ok(compressed) = fs::read(&local_hc)
                && let Ok(hc) = SegmentHotcache::decode(&compressed)
            {
                merge_verified_hotcache(seg, hc, &mut whole_files, &mut slices);
                continue;
            }
            to_fetch.push((seg.clone(), local_hc));
        }

        if !to_fetch.is_empty() {
            let keys: Vec<String> = to_fetch
                .iter()
                .map(|(s, _)| s.hotcache_key.clone())
                .collect();
            counters
                .hotcaches_fetched
                .fetch_add(keys.len() as u64, Ordering::Relaxed);
            let fetched: Result<Vec<Option<Bytes>>> =
                keys.into_par_iter().map(|k| client.get_r2(&k)).collect();
            let fetched = fetched?;
            for ((seg, local_hc), maybe_bytes) in to_fetch.into_iter().zip(fetched) {
                let Some(compressed) = maybe_bytes else {
                    continue;
                };
                if let Ok(hc) = SegmentHotcache::decode(&compressed) {
                    merge_verified_hotcache(&seg, hc, &mut whole_files, &mut slices);
                    if let Ok(mut tmp) = tempfile::NamedTempFile::new_in(&hc_cache_dir)
                        && tmp.write_all(&compressed).is_ok()
                    {
                        let _ = tmp.persist(&local_hc);
                    }
                }
            }
        }

        Ok(Self {
            client,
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

        // 3. Aligned 128 KiB paged reads via bounded LRU PageCache + concurrent Range GETs.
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
            let _ = DEFAULT_RANGE_CONCURRENCY;
            let requests: Vec<(String, Range<u64>)> = missing_pages
                .iter()
                .map(|(_, r)| (self.key.clone(), r.clone()))
                .collect();
            let req_count = requests.len() as u64;
            let fetched: Result<Vec<Bytes>> = requests
                .into_par_iter()
                .map(|(k, r)| self.dir.client.get_r2_range(&k, r))
                .collect();
            let fetched = fetched.map_err(std::io::Error::other)?;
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
                "read-only cloud remote directory",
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
                "read-only cloud remote directory",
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
            "read-only cloud remote directory",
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
        let mut manifest = CasIndexManifest {
            format: 1,
            generation: 0,
            memex_version: env!("CARGO_PKG_VERSION").to_string(),
            schema_fingerprint: "fp".to_string(),
            server_epoch: Some("ep_test".to_string()),
            updated_ms: 0,
            segments: Vec::new(),
            tombstones: Vec::new(),
            retired_segments: Vec::new(),
        };
        // 3 huge segments that must NEVER be touched by background compaction:
        manifest.segments.push(fake_seg("big1", 500_000_000, 1));
        manifest.segments.push(fake_seg("big2", 400_000_000, 2));
        manifest.segments.push(fake_seg("big3", 300_000_000, 3));
        // 2 medium segments (not enough peers yet)
        manifest.segments.push(fake_seg("med1", 10_000_000, 4));
        manifest.segments.push(fake_seg("med2", 12_000_000, 5));
        // 7 tiny factor-of-2 peers (50-90 KB) -> total small = 9 (> 8 trigger), peer window = 7 (>= 4)!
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
