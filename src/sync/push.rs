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
use super::store::RemoteStore;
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
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

/// Tail window hashed at `tracked_size` to verify a transcript grew by pure append in O(1).
const TAIL_VERIFY_BYTES: usize = 4096;
/// Compact an append-only file back into a single blob once it accumulates this many chunks.
const MAX_APPEND_CHUNKS: usize = 64;

#[derive(Debug, Clone)]
pub struct PushOptions {
    pub label: Option<String>,
    pub group: Option<String>,
    pub ephemeral: bool,
    pub raw_only: bool,
    pub dry_run: bool,
    /// Defer actively-written files whose mtime is newer than `now - settle_secs` (used by
    /// background daemon ticks to avoid churning streaming transcripts). `0` for explicit CLI push.
    pub settle_secs: u64,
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
pub(super) struct AppendFileState {
    pub(super) tracked_size: u64,
    pub(super) mtime_ms: i64,
    pub(super) tail_sha256: String,
    pub(super) chunks: Vec<ArchivedChunk>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct TargetPushState {
    /// Cached `(origin_path -> (stat_size, stat_mtime_ms, sha256, compressed_size))` for whole-file
    /// and SQLite-backed sources (SQLite combines `db + -wal + -shm`).
    #[serde(default)]
    pub(super) raw_files: HashMap<String, (u64, i64, String, u64)>,
    /// Cached append-only chunk state for `.jsonl`/`.ndjson` transcripts.
    #[serde(default)]
    pub(super) append_files: HashMap<String, AppendFileState>,
    /// Cached `("source:session_id" -> fingerprint)` last pushed to the remote target.
    #[serde(default)]
    pub(super) hub_session_fingerprints: HashMap<String, String>,
    /// Cached `("source:session_id" -> pushed canonical record IDs)` for incremental delta pushes.
    #[serde(default)]
    pub(super) hub_session_pushed_ids: HashMap<String, Vec<String>>,
    /// Digest of the last corpus + metadata pushed to this target; when unchanged, idle ticks do
    /// 0 network calls and 0 writes to `push-state.json`.
    #[serde(default)]
    pub(super) last_hub_corpus_digest: Option<String>,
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

pub(super) fn save_push_state(paths: &Paths, state: &PushState) {
    let sync_dir = paths.root.join("sync");
    if fs::create_dir_all(&sync_dir).is_err() {
        return;
    }
    let target = sync_dir.join("push-state.json");
    if let Ok(json) = serde_json::to_vec(state)
        && let Ok(mut tmp) = tempfile::NamedTempFile::new_in(&sync_dir)
        && tmp.write_all(&json).is_ok()
    {
        let _ = tmp.persist(target);
    }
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
    pub(super) full_raw: Option<Vec<u8>>,
    /// New tail hash at `raw_size` for append-only files so the next push can verify in O(1).
    pub(super) new_tail_sha256: Option<String>,
    pub(super) cached_compressed_size: Option<u64>,
    pub(super) pinned_streaming: bool,
    pub(super) snapshotted_sqlite: bool,
    pub(super) is_append_only: bool,
}

/// Shared blob storage sink used by `push_to_hub`, `push_to_cas`, and `push_to_cloud`.
pub(super) enum BlobSink<'a> {
    Hub(&'a HubClient),
    Store(&'a RemoteStore),
}

/// Shared delta-chunk + whole-blob upload pipeline across Hub, S3/R2 CAS, and Cloudflare DO+R2.
/// Deduplicates existence checks, handles wiped-remote whole-file fallbacks, compresses in parallel,
/// uploads missing blobs/chunks, updates `target_state`, and returns sorted `ArchivedSession`s.
pub(super) fn upload_and_record_files(
    sink: BlobSink<'_>,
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
        match sink {
            BlobSink::Hub(client) => client
                .check_blobs(unique_shas.into_iter().collect())?
                .into_iter()
                .collect(),
            BlobSink::Store(store) => {
                let sha_list: Vec<String> = unique_shas.into_iter().collect();
                let keys: Vec<String> = sha_list.iter().map(|s| format!("blobs/{s}.zst")).collect();
                let heads = store.head_many_concurrent(keys, 32)?;
                sha_list
                    .into_iter()
                    .zip(heads)
                    .filter_map(|(sha, sz)| sz.is_none().then_some(sha))
                    .collect()
            }
        }
    };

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
            .any(|c| missing_set.contains(&c.sha256))
        {
            reupload_whole_paths.insert(file.origin_path.clone());
            continue;
        }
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

    struct ReuploadedWhole {
        origin: String,
        sha: String,
        raw_len: u64,
        comp_bytes: Bytes,
        tail_sha: String,
    }
    let mut reuploaded_whole: HashMap<String, (String, u64, u64, String)> = HashMap::new();
    let mut store_uploads: Vec<(String, Bytes)> = Vec::new();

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
                if !dry_run && let BlobSink::Hub(client) = sink {
                    client.put_blob(&sha, &compressed)?;
                }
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
            if matches!(sink, BlobSink::Store(_)) {
                store_uploads.push((format!("blobs/{}.zst", item.sha), item.comp_bytes));
            }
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
            if !dry_run && let BlobSink::Hub(client) = sink {
                client.put_blob(&sha, &compressed)?;
            }
            Ok((sha, Bytes::from(compressed)))
        })
        .collect();
    let mut uploaded_sizes: HashMap<String, u64> = HashMap::new();
    for (sha, bytes) in compressed_items? {
        uploaded_sizes.insert(sha.clone(), bytes.len() as u64);
        if matches!(sink, BlobSink::Store(_)) {
            store_uploads.push((format!("blobs/{sha}.zst"), bytes));
        }
    }
    if !dry_run
        && !store_uploads.is_empty()
        && let BlobSink::Store(store) = sink
    {
        store.put_many_concurrent(store_uploads, 16)?;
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

/// Shared incremental record extraction across Hub, S3/R2 CAS, and Cloudflare DO+R2.
pub(super) fn extract_changed_session_records(
    paths: &Paths,
    sessions: &[ArchivedSession],
    target_state: &TargetPushState,
    report: &mut PushReport,
) -> Result<ExtractedSessionDelta> {
    let mut out = ExtractedSessionDelta::default();
    if !SearchIndex::exists(&paths.index) {
        return Ok(out);
    }
    let index = SearchIndex::open_existing(&paths.index)?;
    for session in sessions {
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
                .filter(|r| !prev_set.contains(crate::retrieval::canonical_record_id(r).as_str()))
                .collect();
            (true, delta)
        } else {
            if target_state.hub_session_fingerprints.contains_key(&fp_key) {
                out.rewritten_scopes
                    .push((session.source.clone(), session.session_id.clone()));
            }
            (false, records)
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
    let identity = MachineIdentity::resolve(paths, options.ephemeral, options.label.as_deref())?;
    let mut state = load_push_state(paths);
    let target_key = format!("hub:{}:{}", client.base_url(), identity.uuid);
    let target_state = state.targets.entry(target_key).or_default();

    let mut report = PushReport {
        machine_id: identity.uuid.clone(),
        label: identity.label.clone(),
        group: options.group.clone(),
        ephemeral: options.ephemeral,
        dry_run: options.dry_run,
        ..Default::default()
    };

    let (sessions_by_key, collected_files) = collect_local_corpus(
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
        &format!("{}:{}", client.token_fingerprint(), meta_digest),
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

    let sessions = upload_and_record_files(
        BlobSink::Hub(client),
        collected_files,
        sessions_by_key,
        target_state,
        options.dry_run,
        &mut report,
    )?;

    let extracted = if options.raw_only {
        ExtractedSessionDelta::default()
    } else {
        extract_changed_session_records(paths, &sessions, target_state, &mut report)?
    };

    if !options.dry_run {
        let resp = client.push(&HubPushRequest {
            machine_id: identity.uuid,
            label: identity.label,
            group: options.group.clone(),
            ephemeral: options.ephemeral,
            sessions,
            session_records: extracted.session_records,
            metadata: (!local_meta.is_empty()).then_some(local_meta),
        })?;
        report.records_indexed = resp.records_indexed;
        report.index_published = resp.records_indexed > 0;
        report.index_unchanged = resp.records_indexed == 0 && resp.sessions_unchanged > 0;
        for (k, fp, ids) in extracted.new_fingerprints {
            target_state.hub_session_fingerprints.insert(k.clone(), fp);
            target_state.hub_session_pushed_ids.insert(k, ids);
        }
        target_state.last_hub_corpus_digest = Some(corpus_digest);
        save_push_state(paths, &state);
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

pub(super) fn tail_sha256_from_slice(bytes: &[u8]) -> String {
    let start = bytes.len().saturating_sub(TAIL_VERIFY_BYTES);
    super::sha256_hex(&bytes[start..])
}

/// Verify in O(1) whether `path` still has `prev.tail_sha256` immediately before `prev.tracked_size`,
/// and if so read ONLY the newly appended bytes `[prev.tracked_size .. new_size]` plus the new tail hash.
fn try_read_append_delta(
    path: &Path,
    new_size: u64,
    prev: &AppendFileState,
) -> Result<Option<(Vec<u8>, String)>> {
    if new_size <= prev.tracked_size || prev.chunks.len() >= MAX_APPEND_CHUNKS {
        return Ok(None);
    }
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let verify_start = prev.tracked_size.saturating_sub(TAIL_VERIFY_BYTES as u64);
    let verify_len = (prev.tracked_size - verify_start) as usize;
    let mut verify_buf = vec![0u8; verify_len];
    file.seek(SeekFrom::Start(verify_start))?;
    file.read_exact(&mut verify_buf)?;
    if super::sha256_hex(&verify_buf) != prev.tail_sha256 {
        return Ok(None);
    }

    let delta_len = (new_size - prev.tracked_size) as usize;
    let mut delta = vec![0u8; delta_len];
    file.read_exact(&mut delta)?;

    let new_tail_start = new_size.saturating_sub(TAIL_VERIFY_BYTES as u64);
    let new_tail_len = (new_size - new_tail_start) as usize;
    let mut new_tail = vec![0u8; new_tail_len];
    file.seek(SeekFrom::Start(new_tail_start))?;
    file.read_exact(&mut new_tail)?;
    let new_tail_sha = super::sha256_hex(&new_tail);

    Ok(Some((delta, new_tail_sha)))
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
    hasher.update([options.ephemeral as u8, options.raw_only as u8]);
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
        pinned_raw: Option<(u64, i64, String, u64)>,
    }

    let now_ms = super::now_ms();
    let settle_ms = (settle_secs as i64).saturating_mul(1000);
    let mut pending = Vec::new();

    for row in rows {
        // Never re-push sessions pulled from the hub replica back to the hub!
        if row.source_path.starts_with(HUB_PATH_PREFIX) {
            continue;
        }
        let source_path = Path::new(&row.source_path);
        if excluder.is_excluded(source_path) {
            continue;
        }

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
            continue;
        };

        let Ok(meta) = fs::metadata(&disk_path) else {
            report.non_file_sessions_skipped += 1;
            continue;
        };

        let (stat_size, mtime_ms) = if is_sqlite {
            sqlite_stat_stamp(&disk_path, &meta)
        } else {
            (meta.len(), meta_mtime_ms(&meta))
        };

        let origin_str = disk_path.to_string_lossy().into_owned();
        let cached_append = target_state.append_files.get(&origin_str).cloned();
        let cached_raw = target_state.raw_files.get(&origin_str).cloned();
        let is_actively_streaming =
            settle_ms > 0 && mtime_ms > 0 && now_ms.saturating_sub(mtime_ms) < settle_ms;

        if is_actively_streaming && cached_append.is_none() && cached_raw.is_none() {
            continue;
        }
        let (pinned_append, pinned_raw) = if is_actively_streaming {
            (cached_append, cached_raw)
        } else {
            (None, None)
        };

        let source_label = row.source.storage_label().to_string();
        let group_key = (source_label.clone(), row.session_id.clone());
        let effective_session_id = row
            .parent_session_id
            .as_deref()
            .filter(|_| row.source == crate::types::SourceKind::Claude)
            .map(ToString::to_string)
            .unwrap_or_else(|| row.session_id.clone());
        let session_key = (source_label.clone(), effective_session_id.clone());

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

    let collected: Result<Vec<CollectedFile>> = pending
        .into_par_iter()
        .map(|item| -> Result<CollectedFile> {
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
                    new_tail_sha256: Some(prev.tail_sha256),
                    cached_compressed_size: None,
                    pinned_streaming: true,
                    snapshotted_sqlite: false,
                    is_append_only,
                });
            }
            if let Some((cached_size, cached_mtime, cached_sha, cached_comp)) = item.pinned_raw {
                return Ok(CollectedFile {
                    session_key: item.session_key,
                    origin_path: item.origin_path,
                    rel_hint,
                    raw_size: cached_size,
                    stat_size: cached_size,
                    mtime_ms: cached_mtime,
                    compressed_origin,
                    sha256: cached_sha,
                    existing_chunks: Vec::new(),
                    new_delta: None,
                    full_raw: None,
                    new_tail_sha256: None,
                    cached_compressed_size: Some(cached_comp),
                    pinned_streaming: true,
                    snapshotted_sqlite: false,
                    is_append_only,
                });
            }

            // Append-only transcript fast paths: unchanged OR O(1) pure-append delta!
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
                        new_tail_sha256: Some(prev.tail_sha256.clone()),
                        cached_compressed_size: None,
                        pinned_streaming: false,
                        snapshotted_sqlite: false,
                        is_append_only: true,
                    });
                }

                if let Some((delta_bytes, new_tail_sha)) =
                    try_read_append_delta(&item.disk_path, item.stat_size, prev)?
                {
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
                        new_tail_sha256: Some(new_tail_sha),
                        cached_compressed_size: None,
                        pinned_streaming: false,
                        snapshotted_sqlite: false,
                        is_append_only: true,
                    });
                }
            }

            // Stat-cache hit for unchanged non-chunked files (including SQLite via main + -wal + -shm).
            if let Some((cached_size, cached_mtime, cached_sha, cached_comp)) =
                target_state.raw_files.get(&item.origin_path)
                && *cached_size == item.stat_size
                && *cached_mtime == item.mtime_ms
            {
                return Ok(CollectedFile {
                    session_key: item.session_key,
                    origin_path: item.origin_path,
                    rel_hint,
                    raw_size: item.stat_size,
                    stat_size: item.stat_size,
                    mtime_ms: item.mtime_ms,
                    compressed_origin,
                    sha256: cached_sha.clone(),
                    existing_chunks: Vec::new(),
                    new_delta: None,
                    full_raw: None,
                    new_tail_sha256: None,
                    cached_compressed_size: Some(*cached_comp),
                    pinned_streaming: false,
                    snapshotted_sqlite: false,
                    is_append_only,
                });
            }

            // Full read / SQLite online backup snapshot.
            let raw = if item.is_sqlite {
                snapshot_sqlite_bytes(&item.disk_path)?
            } else {
                fs::read(&item.disk_path)
                    .with_context(|| format!("read transcript {}", item.disk_path.display()))?
            };
            let raw_size = raw.len() as u64;
            let sha256 = super::sha256_hex(&raw);
            let new_tail_sha256 = is_append_only.then(|| tail_sha256_from_slice(&raw));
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
    let collected = collected?;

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
        let initial = b"{\"line\":1}\n{\"line\":2}\n";
        fs::write(&path, initial).unwrap();
        let prev = AppendFileState {
            tracked_size: initial.len() as u64,
            mtime_ms: 1,
            tail_sha256: tail_sha256_from_slice(initial),
            chunks: vec![ArchivedChunk {
                blob_key: "blobs/a.zst".to_string(),
                sha256: super::super::sha256_hex(initial),
                raw_size: initial.len() as u64,
                compressed_size: 10,
            }],
        };

        // Pure append: returns ONLY the newly appended bytes!
        let appended = b"{\"line\":3}\n";
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(appended).unwrap();
        }
        let new_size = fs::metadata(&path).unwrap().len();
        let (delta, new_tail) = try_read_append_delta(&path, new_size, &prev)
            .unwrap()
            .expect("pure append must yield delta");
        assert_eq!(delta, appended);
        let full = fs::read(&path).unwrap();
        assert_eq!(new_tail, tail_sha256_from_slice(&full));

        // Rewrite of earlier bytes: tail hash mismatch returns None (triggers clean full upload).
        fs::write(&path, b"{\"line\":9}\n{\"line\":2}\n{\"line\":3}\n").unwrap();
        let rewritten_size = fs::metadata(&path).unwrap().len();
        assert!(
            try_read_append_delta(&path, rewritten_size, &prev)
                .unwrap()
                .is_none()
        );
    }
}
