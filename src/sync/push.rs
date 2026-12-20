//! Push local sessions and (optionally) the local Tantivy search index to the remote object
//! store. Zero-ceremony: works straight from env vars in ephemeral sandboxes or from `[sync]`
//! in `config.toml`.

use super::manifest::{
    ArchivedFile, ArchivedSession, ENCODING_ZSTD, HotcacheRef, IndexFileRef, MANIFEST_FORMAT,
    MachineManifest, PublishedIndex, blob_key, fetch_manifest, hotcache_key, index_file_key,
    manifest_key,
};
use super::remote_dir::{
    CachedSlice, HOTCACHE_TAIL_BYTES, HOTCACHE_WHOLE_FILE_MAX, HotcacheBundle,
};
use super::store::RemoteStore;
use crate::analytics::{AnalyticsStore, SessionKindFilter, analytics_path};
use crate::config::{Paths, UserConfig};
use crate::index::SearchIndex;
use crate::ingest::PathExcluder;
use crate::machine_identity::MachineIdentity;
use anyhow::{Context, Result};
use bytes::Bytes;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs;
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
    pub non_file_sessions_skipped: usize,
    pub index_published: bool,
    pub index_generation: Option<u64>,
    pub index_files_uploaded: usize,
    pub index_files_reused: usize,
    pub index_bytes_uploaded: u64,
}

pub fn push(
    paths: &Paths,
    config: &UserConfig,
    store: &RemoteStore,
    options: &PushOptions,
) -> Result<PushReport> {
    let identity = MachineIdentity::resolve(paths, options.ephemeral, options.label.as_deref())?;
    let previous = fetch_manifest(store, &identity.uuid)?;

    // Build a lookup of previously archived files by (origin_path, raw_size, mtime_ms) so
    // unchanged local files do not even need to be re-compressed or re-checked on S3.
    let mut prev_files: HashMap<(String, u64, i64), ArchivedFile> = HashMap::new();
    if let Some(prev) = &previous {
        for session in &prev.sessions {
            for file in &session.files {
                prev_files.insert(
                    (file.origin_path.clone(), file.raw_size, file.mtime_ms),
                    file.clone(),
                );
            }
        }
    }

    let expanded_excludes =
        crate::config::expand_exclude_patterns(config.exclude_paths.clone().unwrap_or_default());
    let excluder = PathExcluder::build(&expanded_excludes)?;
    let mut report = PushReport {
        machine_id: identity.uuid.clone(),
        label: identity.label.clone(),
        group: options.group.clone(),
        ephemeral: options.ephemeral,
        dry_run: options.dry_run,
        ..Default::default()
    };

    let rows = load_session_rows(paths)?;
    let mut sessions_by_key: BTreeMap<(String, String), ArchivedSession> = BTreeMap::new();
    let mut seen_paths: HashMap<(String, String), std::collections::HashSet<String>> =
        HashMap::new();

    for row in rows {
        let source_path = Path::new(&row.source_path);
        if excluder.is_excluded(source_path) {
            continue;
        }
        let Ok(meta) = fs::metadata(source_path) else {
            report.non_file_sessions_skipped += 1;
            continue;
        };
        if !meta.is_file() {
            report.non_file_sessions_skipped += 1;
            continue;
        }

        let source_label = row.source.storage_label().to_string();
        let group_key = (source_label.clone(), row.session_id.clone());

        // Group Claude subagent transcripts under their parent session when available.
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

        // Merge timestamps & message counts when a session spans multiple files (e.g. subagents).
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

        let file_set = seen_paths.entry(session_key).or_default();
        if !file_set.insert(row.source_path.clone()) {
            continue;
        }

        let raw_size = meta.len();
        let mtime_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        report.files_total += 1;
        if let Some(reused) = prev_files.get(&(row.source_path.clone(), raw_size, mtime_ms)) {
            report.files_reused += 1;
            entry.files.push(reused.clone());
            continue;
        }

        let raw_bytes = fs::read(source_path)
            .with_context(|| format!("read transcript {}", source_path.display()))?;
        let sha256 = super::sha256_hex(&raw_bytes);
        let key = blob_key(&identity.uuid, &sha256);
        let compressed_origin = source_path
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("zst"));

        let compressed_size = if let Some(existing_size) = store.head_size(&key)? {
            report.files_reused += 1;
            existing_size
        } else {
            let compressed = zstd::encode_all(raw_bytes.as_slice(), 3)
                .with_context(|| format!("compress {}", source_path.display()))?;
            let size = compressed.len() as u64;
            if !options.dry_run {
                store.put(&key, compressed)?;
            }
            report.files_uploaded += 1;
            report.bytes_uploaded += size;
            size
        };

        entry.files.push(ArchivedFile {
            origin_path: row.source_path.clone(),
            rel_hint: compute_rel_hint(row.source, source_path),
            blob_key: key,
            sha256,
            raw_size: raw_bytes.len() as u64,
            compressed_size,
            mtime_ms,
            compressed_origin,
        });
    }

    let mut sessions: Vec<ArchivedSession> = sessions_by_key.into_values().collect();
    sessions.sort_by(|a, b| {
        b.last_at
            .cmp(&a.last_at)
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    report.sessions_total = sessions.len();

    let published_index =
        if options.publish_index && !options.raw_only && SearchIndex::exists(&paths.index) {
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
                paths,
                &identity.uuid,
                store,
                prev_gen + 1,
                &prev_index_files,
                options.dry_run,
                &mut report,
            )?;
            report.index_published = true;
            report.index_generation = Some(published.generation);
            Some(published)
        } else {
            previous.and_then(|manifest| manifest.index)
        };

    let manifest = MachineManifest {
        format: MANIFEST_FORMAT,
        encoding: ENCODING_ZSTD.to_string(),
        machine_id: identity.uuid.clone(),
        label: identity.label,
        group: options.group.clone(),
        ephemeral: options.ephemeral,
        updated_ms: super::now_ms(),
        sessions,
        index: published_index,
    };

    if !options.dry_run {
        let json = serde_json::to_vec_pretty(&manifest)?;
        store.put(&manifest_key(&identity.uuid), json)?;
    }

    Ok(report)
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

fn publish_search_index(
    paths: &Paths,
    machine_id: &str,
    store: &RemoteStore,
    generation: u64,
    prev_files: &HashMap<String, IndexFileRef>,
    dry_run: bool,
    report: &mut PushReport,
) -> Result<PublishedIndex> {
    let index = SearchIndex::open_existing(&paths.index)?;
    let schema_fingerprint = index.schema_fingerprint()?;
    let file_names = index.snapshot_file_names()?;

    let mut files = BTreeMap::new();
    let mut hotcache = HotcacheBundle::default();
    let mut total_bytes = 0u64;

    for name in file_names {
        let file = index.snapshot_file(&name)?;
        let size = file.len() as u64;
        total_bytes += size;

        // Hash the file in bounded 4 MiB chunks so multi-GB .store files never sit whole in RAM.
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
        let sha256 = format!("{:x}", hasher.finalize());

        // Populate hotcache with whole small files and footers of large files.
        if size <= HOTCACHE_WHOLE_FILE_MAX {
            let bytes = file
                .read_range(0..len)
                .with_context(|| format!("read {name} for hotcache"))?;
            hotcache.whole_files.insert(name.clone(), bytes);
        } else {
            let tail_len = HOTCACHE_TAIL_BYTES.min(size) as usize;
            let tail_start = len - tail_len;
            let tail = file
                .read_range(tail_start..len)
                .with_context(|| format!("read footer of {name} for hotcache"))?;
            hotcache.slices.insert(
                name.clone(),
                vec![CachedSlice {
                    offset: tail_start as u64,
                    bytes: tail,
                }],
            );
        }

        let key = index_file_key(machine_id, &sha256);
        let already_present = prev_files
            .get(&sha256)
            .is_some_and(|prev| prev.key == key && prev.size == size)
            || store.head_size(&key)? == Some(size);

        if already_present {
            report.index_files_reused += 1;
        } else {
            if !dry_run {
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
