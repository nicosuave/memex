//! Push local sessions and search data to either a running `memex sync serve` hub
//! (`http://`/`https://`) or an object store (`s3://`/`file://`).
//!
//! Improvements over naive pushing:
//! - Local advisory file lock (`<root>/sync/push.lock`) prevents concurrent push races.
//! - Stat-cached local state (`<root>/sync/push-state.json`): unchanged index generations hash
//!   zero bytes and bump nothing; unchanged sessions skip re-compression and re-indexing.
//! - Parallel zstd compression and concurrent object/blob uploads.
//! - Live SQLite database snapshot capture via `rusqlite::backup::Backup` for database-backed
//!   sources (OpenCode, OpenClaw SQLite, Antigravity, Cursor, Bob, Hermes, Goose, ZCode, KiloCode).
//! - Real recorded Tantivy hotcache (`RecordingDirectory`) for object-store range reads.

use super::client::HubClient;
use super::hub::{HubPushRequest, HubSessionRecords};
use super::manifest::{
    ArchivedFile, ArchivedSession, ENCODING_ZSTD, HotcacheRef, IndexFileRef, MANIFEST_FORMAT,
    MachineManifest, PublishedIndex, blob_key, fetch_manifest, hotcache_key, index_file_key,
    manifest_key,
};
use super::remote_dir::{
    CachedSlice, HOTCACHE_TAIL_BYTES, HOTCACHE_WHOLE_FILE_MAX, HotcacheBundle, RecordingDirectory,
};
use super::store::RemoteStore;
use crate::analytics::{AnalyticsStore, SessionKindFilter, analytics_path};
use crate::config::{Paths, UserConfig};
use crate::index::SearchIndex;
use crate::ingest::PathExcluder;
use crate::machine_identity::MachineIdentity;
use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use rayon::prelude::*;
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

#[derive(Debug, Clone)]
pub struct PushOptions {
    pub label: Option<String>,
    pub group: Option<String>,
    pub ephemeral: bool,
    pub publish_index: bool,
    pub raw_only: bool,
    pub dry_run: bool,
    /// Defer actively-written files whose mtime is newer than `now - settle_secs` (used by
    /// background daemon ticks to avoid re-uploading streaming transcripts every 30s).
    /// Set to `0` for explicit CLI `memex sync push`.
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
    pub bytes_uploaded: u64,
    pub sqlite_snapshots_captured: usize,
    pub non_file_sessions_skipped: usize,
    pub index_published: bool,
    pub index_unchanged: bool,
    pub index_generation: Option<u64>,
    pub index_files_uploaded: usize,
    pub index_files_reused: usize,
    pub index_bytes_uploaded: u64,
    pub records_indexed: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PushState {
    /// Per destination URL, remember last published index snapshot version & file hashes.
    #[serde(default)]
    targets: HashMap<String, TargetPushState>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct TargetPushState {
    last_snapshot_version: Option<String>,
    /// Cached `(filename -> (size, sha256))` for immutable Tantivy segment files.
    #[serde(default)]
    segment_hashes: HashMap<String, (u64, String)>,
    /// Cached `(origin_path -> (stat_size, stat_mtime_ms, sha256, compressed_size))` for raw files
    /// (for SQLite files, `stat_size` and `stat_mtime_ms` combine main DB + `-wal` + `-shm`).
    #[serde(default)]
    raw_files: HashMap<String, (u64, i64, String, u64)>,
    /// Cached `("source:session_id" -> fingerprint)` last pushed to a hub.
    #[serde(default)]
    hub_session_fingerprints: HashMap<String, String>,
    /// Digest of the last corpus + metadata pushed to this hub; when unchanged, idle ticks do
    /// 0 HTTP calls and 0 disk writes to `push-state.json`.
    #[serde(default)]
    last_hub_corpus_digest: Option<String>,
}

struct PushLock {
    _file: File,
}

impl PushLock {
    fn acquire(paths: &Paths) -> Result<Self> {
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

fn load_push_state(paths: &Paths) -> PushState {
    let path = paths.root.join("sync").join("push-state.json");
    fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn save_push_state(paths: &Paths, state: &PushState) {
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

/// Prepared local transcript/database file ready for upload (either cached or freshly compressed).
struct CollectedFile {
    session_key: (String, String),
    origin_path: String,
    rel_hint: Option<String>,
    raw_size: u64,
    stat_size: u64,
    mtime_ms: i64,
    compressed_origin: bool,
    sha256: String,
    compressed: Option<Vec<u8>>,
    cached_compressed_size: Option<u64>,
    pinned_streaming: bool,
    snapshotted_sqlite: bool,
}

/// Push local sessions + parsed records to a running `memex sync serve` hub (`http://`/`https://`).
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

    let (mut sessions_by_key, collected_files) = collect_local_corpus(
        paths,
        config,
        target_state,
        options.settle_secs,
        &mut report,
    )?;

    let corpus_digest = compute_corpus_digest(
        &identity,
        options,
        &client.token_fingerprint(),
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

    // Deduplicate blob checks with one POST /v1/blobs/check.
    let unique_shas: Vec<String> = {
        let set: HashSet<String> = collected_files.iter().map(|f| f.sha256.clone()).collect();
        set.into_iter().collect()
    };
    let missing_set: HashSet<String> = if options.dry_run {
        unique_shas.into_iter().collect()
    } else {
        client.check_blobs(unique_shas)?.into_iter().collect()
    };

    // Compress & upload only missing blobs in parallel via rayon.
    let mut blobs_to_upload: HashMap<String, (String, Option<Vec<u8>>)> = HashMap::new();
    for file in &collected_files {
        if missing_set.contains(&file.sha256) {
            blobs_to_upload
                .entry(file.sha256.clone())
                .or_insert_with(|| (file.origin_path.clone(), file.compressed.clone()));
        }
    }

    let upload_items: Vec<(String, String, Option<Vec<u8>>)> = blobs_to_upload
        .into_iter()
        .map(|(sha, (origin, pre))| (sha, origin, pre))
        .collect();

    let uploaded_sizes: Result<HashMap<String, u64>> = upload_items
        .into_par_iter()
        .map(|(sha, origin, pre)| -> Result<(String, u64)> {
            let compressed = match pre {
                Some(bytes) => bytes,
                None => {
                    let raw = read_or_snapshot_source(Path::new(&origin))?;
                    zstd::encode_all(raw.as_slice(), 3)
                        .with_context(|| format!("compress {origin}"))?
                }
            };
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

    // Extract parsed records from the local SearchIndex for changed sessions only.
    let mut session_records = Vec::new();
    let mut new_fingerprints = Vec::new();
    if !options.raw_only && SearchIndex::exists(&paths.index) {
        let index = SearchIndex::open_existing(&paths.index)?;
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
            records.retain(|r| r.source.storage_label() == session.source);
            if !records.is_empty() {
                session_records.push(HubSessionRecords {
                    source: session.source.clone(),
                    session_id: session.session_id.clone(),
                    fingerprint: fingerprint.clone(),
                    records,
                });
                new_fingerprints.push((fp_key, fingerprint));
            }
        }
    }

    if !options.dry_run {
        let resp = client.push(&HubPushRequest {
            machine_id: identity.uuid,
            label: identity.label,
            group: options.group.clone(),
            ephemeral: options.ephemeral,
            sessions,
            session_records,
        })?;
        report.records_indexed = resp.records_indexed;
        report.index_published = resp.records_indexed > 0;
        report.index_unchanged = resp.records_indexed == 0 && resp.sessions_unchanged > 0;
        for (k, fp) in new_fingerprints {
            target_state.hub_session_fingerprints.insert(k, fp);
        }
        target_state.last_hub_corpus_digest = Some(corpus_digest);
        save_push_state(paths, &state);
    }

    Ok(report)
}

/// Push local sessions and (optionally) the Tantivy search index to an S3 or `file://` bucket.
pub fn push(
    paths: &Paths,
    config: &UserConfig,
    store: &RemoteStore,
    options: &PushOptions,
) -> Result<PushReport> {
    let _lock = PushLock::acquire(paths)?;
    let identity = MachineIdentity::resolve(paths, options.ephemeral, options.label.as_deref())?;
    let previous = fetch_manifest(store, &identity.uuid)?;
    let mut state = load_push_state(paths);
    let target_key = format!("store:{}:{}", store.label(), identity.uuid);
    let target_state = state.targets.entry(target_key).or_default();

    // Seed raw_files cache from the previous remote manifest too (handles fresh cache dir).
    if let Some(prev) = &previous {
        for session in &prev.sessions {
            for file in &session.files {
                target_state
                    .raw_files
                    .entry(file.origin_path.clone())
                    .or_insert((
                        file.raw_size,
                        file.mtime_ms,
                        file.sha256.clone(),
                        file.compressed_size,
                    ));
            }
        }
    }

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

    // Check which distinct blob keys already exist in S3/file store concurrently.
    let mut unique_keys: Vec<String> = Vec::new();
    let mut seen_keys = HashSet::new();
    for file in &collected_files {
        let key = blob_key(&identity.uuid, &file.sha256);
        if seen_keys.insert(key.clone()) {
            unique_keys.push(key);
        }
    }
    let existing_sizes = store.head_many_concurrent(unique_keys.clone(), 32)?;
    let existing_map: HashMap<String, u64> = unique_keys
        .into_iter()
        .zip(existing_sizes)
        .filter_map(|(k, sz)| sz.map(|s| (k, s)))
        .collect();

    // Compress missing blobs in parallel via rayon, then upload concurrently on Tokio runtime.
    let mut missing_by_key: HashMap<String, (String, Option<Vec<u8>>)> = HashMap::new();
    for file in &collected_files {
        let key = blob_key(&identity.uuid, &file.sha256);
        if !existing_map.contains_key(&key) {
            missing_by_key
                .entry(key)
                .or_insert_with(|| (file.origin_path.clone(), file.compressed.clone()));
        }
    }

    let compressed_uploads: Result<Vec<(String, Bytes)>> = missing_by_key
        .into_par_iter()
        .map(|(key, (origin, pre))| -> Result<(String, Bytes)> {
            let bytes = match pre {
                Some(data) => data,
                None => {
                    let raw = read_or_snapshot_source(Path::new(&origin))?;
                    zstd::encode_all(raw.as_slice(), 3)
                        .with_context(|| format!("compress {origin}"))?
                }
            };
            Ok((key, Bytes::from(bytes)))
        })
        .collect();
    let compressed_uploads = compressed_uploads?;

    let uploaded_sizes: HashMap<String, u64> = compressed_uploads
        .iter()
        .map(|(k, b)| (k.clone(), b.len() as u64))
        .collect();

    if !options.dry_run && !compressed_uploads.is_empty() {
        store.put_many_concurrent(compressed_uploads, 16)?;
    }

    for file in collected_files {
        report.files_total += 1;
        let key = blob_key(&identity.uuid, &file.sha256);
        let compressed_size = if let Some(&size) = uploaded_sizes.get(&key) {
            report.files_uploaded += 1;
            report.bytes_uploaded += size;
            size
        } else {
            report.files_reused += 1;
            existing_map
                .get(&key)
                .copied()
                .or(file.cached_compressed_size)
                .unwrap_or(file.raw_size)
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
        if let Some(session) = sessions_by_key.get_mut(&file.session_key) {
            session.files.push(ArchivedFile {
                origin_path: file.origin_path,
                rel_hint: file.rel_hint,
                blob_key: key,
                sha256: file.sha256,
                raw_size: file.raw_size,
                compressed_size,
                mtime_ms: file.mtime_ms,
                compressed_origin: file.compressed_origin,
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

    let mut index_changed = false;
    let published_index =
        if options.publish_index && !options.raw_only && SearchIndex::exists(&paths.index) {
            let index = SearchIndex::open_existing(&paths.index)?;
            let snapshot_ver = index.snapshot_version().to_string();

            // Stat/generation short-circuit: if the sealed generation hasn't changed since our
            // last publish and the remote manifest already points to it, hash 0 bytes and do 0 PUTs!
            if target_state.last_snapshot_version.as_deref() == Some(snapshot_ver.as_str())
                && let Some(prev_idx) = previous.as_ref().and_then(|m| m.index.clone())
            {
                report.index_published = true;
                report.index_unchanged = true;
                report.index_generation = Some(prev_idx.generation);
                report.index_files_reused = prev_idx.files.len();
                Some(prev_idx)
            } else {
                let prev_gen = previous
                    .as_ref()
                    .and_then(|manifest| manifest.index.as_ref())
                    .map(|idx| idx.generation)
                    .unwrap_or(0);
                let prev_index_files: HashMap<String, IndexFileRef> = previous
                    .as_ref()
                    .and_then(|manifest| manifest.index.as_ref())
                    .map(|idx| {
                        idx.files
                            .values()
                            .map(|file| (file.sha256.clone(), file.clone()))
                            .collect()
                    })
                    .unwrap_or_default();

                let published = publish_search_index(
                    &index,
                    &identity.uuid,
                    store,
                    prev_gen + 1,
                    &prev_index_files,
                    target_state,
                    options.dry_run,
                    &mut report,
                )?;
                target_state.last_snapshot_version = Some(snapshot_ver);
                index_changed = true;
                report.index_published = true;
                report.index_generation = Some(published.generation);
                Some(published)
            }
        } else {
            previous
                .as_ref()
                .and_then(|manifest| manifest.index.clone())
        };

    // Only write manifest.json if something changed or no remote manifest exists yet.
    let manifest_changed = previous.is_none()
        || report.files_uploaded > 0
        || index_changed
        || previous
            .as_ref()
            .is_some_and(|p| p.sessions.len() != sessions.len());

    if manifest_changed && !options.dry_run {
        let manifest = MachineManifest {
            format: MANIFEST_FORMAT,
            encoding: ENCODING_ZSTD.to_string(),
            machine_id: identity.uuid,
            label: identity.label,
            group: options.group.clone(),
            ephemeral: options.ephemeral,
            updated_ms: super::now_ms(),
            sessions,
            index: published_index,
        };
        let json = serde_json::to_vec_pretty(&manifest)?;
        store.put(&manifest_key(&manifest.machine_id), json)?;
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
fn compute_corpus_digest(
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

/// Collect local sessions and hash/snapshot changed files (including SQLite-backed sources!).
fn collect_local_corpus(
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
        /// When a file is actively streaming within `settle_secs` and we already pushed an
        /// older quiet snapshot, pin the cached entry so we don't churn uploads/hashes mid-turn.
        pinned_cached: Option<(u64, i64, String, u64)>,
    }

    let now_ms = super::now_ms();
    let settle_ms = (settle_secs as i64).saturating_mul(1000);
    let mut pending = Vec::new();

    for row in rows {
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
        let cached_entry = target_state.raw_files.get(&origin_str).cloned();
        let is_actively_streaming =
            settle_ms > 0 && mtime_ms > 0 && now_ms.saturating_sub(mtime_ms) < settle_ms;

        // If a brand-new transcript is actively streaming during a daemon tick, wait until it
        // settles instead of pushing partial half-written turns every 30s.
        if is_actively_streaming && cached_entry.is_none() {
            continue;
        }
        let pinned_cached = if is_actively_streaming {
            cached_entry
        } else {
            None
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
            pinned_cached,
        });
    }

    // Hash unchanged files (including SQLite via main + -wal + -shm stamp!) from stat cache;
    // hash/snapshot changed files in parallel!
    let collected: Result<Vec<CollectedFile>> = pending
        .into_par_iter()
        .map(|item| -> Result<CollectedFile> {
            let compressed_origin = item
                .disk_path
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| ext.eq_ignore_ascii_case("zst"));
            let rel_hint = compute_rel_hint(item.source, &item.disk_path);

            if let Some((cached_size, cached_mtime, cached_sha, cached_comp)) = item.pinned_cached {
                return Ok(CollectedFile {
                    session_key: item.session_key,
                    origin_path: item.origin_path,
                    rel_hint,
                    raw_size: cached_size,
                    stat_size: cached_size,
                    mtime_ms: cached_mtime,
                    compressed_origin,
                    sha256: cached_sha,
                    compressed: None,
                    cached_compressed_size: Some(cached_comp),
                    pinned_streaming: true,
                    snapshotted_sqlite: false,
                });
            }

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
                    compressed: None,
                    cached_compressed_size: Some(*cached_comp),
                    pinned_streaming: false,
                    snapshotted_sqlite: false,
                });
            }

            let raw = if item.is_sqlite {
                snapshot_sqlite_bytes(&item.disk_path)?
            } else {
                fs::read(&item.disk_path)
                    .with_context(|| format!("read transcript {}", item.disk_path.display()))?
            };
            let raw_size = raw.len() as u64;
            let sha256 = super::sha256_hex(&raw);
            Ok(CollectedFile {
                session_key: item.session_key,
                origin_path: item.origin_path,
                rel_hint,
                raw_size,
                stat_size: item.stat_size,
                mtime_ms: item.mtime_ms,
                compressed_origin,
                sha256,
                compressed: None,
                cached_compressed_size: None,
                pinned_streaming: false,
                snapshotted_sqlite: item.is_sqlite,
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

fn read_or_snapshot_source(path: &Path) -> Result<Vec<u8>> {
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
        use std::io::Read;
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

#[allow(clippy::too_many_arguments)]
fn publish_search_index(
    index: &SearchIndex,
    machine_id: &str,
    store: &RemoteStore,
    generation: u64,
    prev_files: &HashMap<String, IndexFileRef>,
    target_state: &mut TargetPushState,
    dry_run: bool,
    report: &mut PushReport,
) -> Result<PublishedIndex> {
    let schema_fingerprint = index.schema_fingerprint()?;
    let file_names = index.snapshot_file_names()?;

    // Record exact byte slices Tantivy reads when opening this index + its segment readers.
    let recorded_slices = record_tantivy_open_slices(index).unwrap_or_default();

    let mut files = BTreeMap::new();
    let mut hotcache = HotcacheBundle::default();
    let mut total_bytes = 0u64;
    let mut to_check: Vec<(String, u64, String, String)> = Vec::new();

    for name in &file_names {
        let file = index.snapshot_file(name)?;
        let size = file.len() as u64;
        total_bytes += size;

        // Reuse cached SHA-256 for immutable segment files (anything except meta.json).
        let sha256 = if name != "meta.json"
            && let Some((cached_size, cached_sha)) = target_state.segment_hashes.get(name)
            && *cached_size == size
        {
            cached_sha.clone()
        } else {
            let mut hasher = Sha256::new();
            let mut offset = 0usize;
            let len = file.len();
            const HASH_CHUNK: usize = 4 * 1024 * 1024;
            while offset < len {
                let end = (offset + HASH_CHUNK).min(len);
                let slice = file
                    .read_range(offset..end)
                    .with_context(|| format!("read {name} for hashing"))?;
                hasher.update(&slice);
                offset = end;
            }
            let digest = format!("{:x}", hasher.finalize());
            if name != "meta.json" {
                target_state
                    .segment_hashes
                    .insert(name.clone(), (size, digest.clone()));
            }
            digest
        };

        // Populate hotcache: small files whole, plus exact recorded Tantivy open slices + footer tail.
        if size <= HOTCACHE_WHOLE_FILE_MAX {
            let bytes = file
                .read_range(0..file.len())
                .with_context(|| format!("read {name} for hotcache"))?;
            hotcache.whole_files.insert(name.clone(), bytes);
        } else {
            let mut slices = Vec::new();
            if let Some(ranges) = recorded_slices.get(name) {
                for r in ranges {
                    let start = (r.start as usize).min(file.len());
                    let end = (r.end as usize).min(file.len());
                    if start < end {
                        slices.push(CachedSlice {
                            offset: start as u64,
                            bytes: file.read_range(start..end)?,
                        });
                    }
                }
            }
            let tail_len = HOTCACHE_TAIL_BYTES.min(size) as usize;
            let tail_start = file.len() - tail_len;
            slices.push(CachedSlice {
                offset: tail_start as u64,
                bytes: file.read_range(tail_start..file.len())?,
            });
            hotcache.slices.insert(name.clone(), slices);
        }

        let key = index_file_key(machine_id, &sha256);
        to_check.push((name.clone(), size, sha256, key));
    }

    // Batch-check existence of any segment file not already listed in previous manifest.
    let head_keys: Vec<String> = to_check
        .iter()
        .filter(|(_, size, sha, key)| {
            !prev_files
                .get(sha)
                .is_some_and(|p| p.key == *key && p.size == *size)
        })
        .map(|(_, _, _, key)| key.clone())
        .collect();
    let head_results = store.head_many_concurrent(head_keys.clone(), 32)?;
    let remote_sizes: HashMap<String, u64> = head_keys
        .into_iter()
        .zip(head_results)
        .filter_map(|(k, s)| s.map(|sz| (k, sz)))
        .collect();

    for (name, size, sha256, key) in to_check {
        let already_present = prev_files
            .get(&sha256)
            .is_some_and(|p| p.key == key && p.size == size)
            || remote_sizes.get(&key) == Some(&size);

        if already_present {
            report.index_files_reused += 1;
        } else {
            if !dry_run {
                let file = index.snapshot_file(&name)?;
                store.put_stream(&key, size, |chunk_offset, chunk_len| {
                    let start = chunk_offset as usize;
                    let end = start + chunk_len;
                    let slice = file
                        .read_range(start..end)
                        .with_context(|| format!("read {name} at {start}..{end}"))?;
                    Ok(Bytes::from(slice))
                })?;
            }
            report.index_files_uploaded += 1;
            report.index_bytes_uploaded += size;
        }

        files.insert(name, IndexFileRef { key, size, sha256 });
    }

    let (compressed_hc, raw_hc_size) = hotcache.encode()?;
    let hc_sha256 = super::sha256_hex(&compressed_hc);
    let hc_key = hotcache_key(machine_id, &hc_sha256);
    let hc_size = compressed_hc.len() as u64;
    if store.head_size(&hc_key)? != Some(hc_size) {
        if !dry_run {
            store.put(&hc_key, compressed_hc)?;
        }
        report.index_bytes_uploaded += hc_size;
    }

    Ok(PublishedIndex {
        generation,
        published_ms: super::now_ms(),
        memex_version: env!("CARGO_PKG_VERSION").to_string(),
        schema_fingerprint,
        total_bytes,
        hotcache: Some(HotcacheRef {
            key: hc_key,
            sha256: hc_sha256,
            compressed_size: hc_size,
            raw_size: raw_hc_size,
        }),
        files,
    })
}

/// Open the sealed snapshot through [`RecordingDirectory`] and touch every segment's
/// inverted index, store reader, and fast fields so the exact byte ranges needed to open
/// and initialize searches are captured into `HotcacheBundle`.
fn record_tantivy_open_slices(
    index: &SearchIndex,
) -> Result<BTreeMap<String, Vec<std::ops::Range<u64>>>> {
    let raw_dir = index
        .raw_directory()
        .ok_or_else(|| anyhow!("missing raw directory"))?;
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
}
