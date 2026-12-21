//! Cursor-based incremental pull-replica for persistent workstations (`[sync] pull_replica = true`).
//!
//! Durability & concurrency guarantees:
//! - Holds `IngestLease` across loading `replica-state.json`, applying each page, and durably
//!   persisting `replica-state.json` (fail-closed: checkpoint errors propagate).
//! - Commits page-by-page so catch-up memory stays bounded.
//! - Tracks `server_epoch` so replacing a remote hub/DO cleanly resets the cursor instead of
//!   inheriting a stale sequence number.
//! - Derives deterministic high-bit `doc_id`s from `(server_epoch, seq, record_idx)` so multiple
//!   hubs can never collide in the local index.
//! - Applies explicit `deleted: true` log entries from remote prunes so pruned machines disappear
//!   from offline replicas too.
//! - Syncs metadata and unseen vector shards independently of record arrival, acquiring the shared
//!   embedding lease (`IngestLease::acquire_embedding`) around vector publication.

use super::client::HubClient;
use super::hub::{HUB_PATH_PREFIX, encode_hub_path};
use crate::analytics::{AnalyticsStore, AnalyticsWriter, analytics_path};
use crate::config::Paths;
use crate::index::SearchIndex;
use crate::lease::IngestLease;
use crate::machine_identity::MachineIdentity;
use crate::types::SourceKind;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::time::Duration;

const REPLICA_PAGE_LIMIT: usize = 64;
const REPLICA_LEASE_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Default, Serialize)]
pub struct PullReplicaReport {
    pub entries_applied: usize,
    pub records_applied: usize,
    pub previous_seq: i64,
    pub current_seq: i64,
    pub up_to_date: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ReplicaState {
    #[serde(default)]
    targets: HashMap<String, ReplicaTargetState>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ReplicaTargetState {
    last_seq: i64,
    #[serde(default)]
    server_epoch: Option<String>,
    #[serde(default)]
    has_applied_foreign_records: bool,
    #[serde(default)]
    last_meta_digest: Option<String>,
    #[serde(default)]
    imported_vector_shards: HashSet<String>,
    /// Digest of `(last_seq, remote_shard_shas, local_vector_model)` at the last vector import
    /// attempt so incompatible/early shards aren't permanently skipped yet idle ticks do 0 writes.
    #[serde(default)]
    last_vector_probe_key: Option<String>,
}

fn load_replica_state(paths: &Paths) -> ReplicaState {
    let path = paths.root.join("sync").join("replica-state.json");
    fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn save_replica_state(paths: &Paths, state: &ReplicaState) -> Result<()> {
    let sync_dir = paths.root.join("sync");
    fs::create_dir_all(&sync_dir).with_context(|| format!("create {}", sync_dir.display()))?;
    let target = sync_dir.join("replica-state.json");
    let json = serde_json::to_vec(state)?;
    let mut tmp = tempfile::NamedTempFile::new_in(&sync_dir)?;
    tmp.write_all(&json)?;
    tmp.as_file().sync_all()?;
    tmp.persist(&target)
        .map_err(|e| e.error)
        .with_context(|| format!("persist {}", target.display()))?;
    Ok(())
}

/// Deterministic, globally unique high-bit `doc_id` derived from `(server_epoch, seq, idx)` so
/// multiple hubs never collide and replaying the same event yields the exact same `doc_id`.
fn replica_doc_id(server_epoch: &str, seq: i64, idx: usize) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(server_epoch.as_bytes());
    hasher.update(b":");
    hasher.update(seq.to_le_bytes());
    hasher.update(b":");
    hasher.update((idx as u64).to_le_bytes());
    let digest = hasher.finalize();
    let raw = u64::from_le_bytes(digest[..8].try_into().expect("8 bytes"));
    // Reserve top bit (`1 << 63`) so replica doc IDs are strictly disjoint from local IDs.
    (1u64 << 63) | (raw & ((1u64 << 63) - 1)).max(1)
}

/// Detect whether the local index/analytics store was rebuilt or wiped since our last pull
/// (e.g. via `memex index --rebuild`), in which case we reset `last_seq = 0` to re-populate.
fn local_has_replicated_rows(paths: &Paths) -> bool {
    if !SearchIndex::exists(&paths.index) {
        return false;
    }
    let db_path = analytics_path(&paths.state);
    if !db_path.exists() {
        return false;
    }
    let Ok(conn) = rusqlite::Connection::open_with_flags(
        &db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return false;
    };
    let prefix_chars = HUB_PATH_PREFIX.chars().count() as i64;
    conn.query_row(
        "SELECT 1 FROM sessions WHERE substr(source_path, 1, ?2) = ?1 LIMIT 1",
        rusqlite::params![HUB_PATH_PREFIX, prefix_chars],
        |_| Ok(()),
    )
    .is_ok()
}

fn collect_hub_paths_for_machine(paths: &Paths, machine_prefix: &str) -> Vec<String> {
    let db_path = analytics_path(&paths.state);
    let mut out = HashSet::new();
    let prefix_chars = machine_prefix.chars().count() as i64;
    if db_path.exists()
        && let Ok(conn) = rusqlite::Connection::open_with_flags(
            &db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        && let Ok(mut stmt) = conn.prepare(
            "SELECT DISTINCT source_path FROM sessions WHERE substr(source_path, 1, ?2) = ?1",
        )
        && let Ok(rows) = stmt.query_map(rusqlite::params![machine_prefix, prefix_chars], |r| {
            r.get::<_, String>(0)
        })
    {
        for sp in rows.flatten() {
            out.insert(sp);
        }
    }
    if out.is_empty()
        && SearchIndex::exists(&paths.index)
        && let Ok(idx) = SearchIndex::open_existing(&paths.index)
    {
        let _ = idx.for_each_record(|rec| {
            if rec.source_path.starts_with(machine_prefix) {
                out.insert(rec.source_path);
            }
            Ok(())
        });
    }
    out.into_iter().collect()
}

fn vector_probe_key(
    paths: &Paths,
    seq: i64,
    remote_shards: &[super::vectors::VectorShardRef],
) -> String {
    let local_model = if crate::vector::VectorIndex::exists(&paths.vectors) {
        crate::vector::VectorIndex::open(&paths.vectors)
            .ok()
            .and_then(|v| v.model().map(|m| format!("{m}:{}", v.dimensions())))
            .unwrap_or_else(|| "legacy".to_string())
    } else {
        "none".to_string()
    };
    let mut hasher = Sha256::new();
    hasher.update(seq.to_le_bytes());
    hasher.update(b"|");
    hasher.update(local_model.as_bytes());
    let mut shas: Vec<&str> = remote_shards.iter().map(|s| s.shard_sha.as_str()).collect();
    shas.sort_unstable();
    for s in shas {
        hasher.update(b"|");
        hasher.update(s.as_bytes());
    }
    format!("{:x}", hasher.finalize())
}

/// Pull incremental remote records from `GET /v1/records?since=<seq>` into the local index so
/// normal `memex search`, `memex sessions`, `memex show`, and `memex context` work 100% offline.
///
/// When already caught up (same seq, metadata digest, and vector shard set), performs 0 local
/// disk writes.
pub fn pull_replica(
    paths: &Paths,
    client: &HubClient,
    ephemeral: bool,
    label: Option<&str>,
) -> Result<PullReplicaReport> {
    let identity = MachineIdentity::resolve(paths, ephemeral, label)?;
    let target_key = format!("hub:{}", client.base_url());

    // Fast read-only peek BEFORE acquiring any write lock so an idle laptop does 0 disk writes
    // (not even creating/touching lock files when nothing changed!).
    let peek_state = load_replica_state(paths);
    let peek_target = peek_state.targets.get(&target_key);
    let peek_seq = peek_target.map(|t| t.last_seq).unwrap_or(0);
    let peek_epoch = peek_target.and_then(|t| t.server_epoch.as_deref());
    let peek_needs_rebuild = peek_target.is_some_and(|t| {
        t.last_seq > 0 && t.has_applied_foreign_records && !local_has_replicated_rows(paths)
    });

    let first_page = client.records(
        if peek_needs_rebuild { 0 } else { peek_seq },
        REPLICA_PAGE_LIMIT,
        Some(&identity.uuid),
    )?;
    let epoch_changed = first_page
        .server_epoch
        .as_deref()
        .is_some_and(|ep| peek_epoch.is_some() && peek_epoch != Some(ep));

    // Check independent metadata & vector shard freshness too (never skip metadata-only or
    // late vector updates when 0 new records arrived!).
    let remote_meta = client.metadata().ok();
    let meta_digest = remote_meta.as_ref().map(|m| {
        let payload = super::meta::MetadataSyncPayload {
            session_meta: m.session_meta.clone(),
            ..Default::default()
        };
        payload.digest()
    });
    let meta_changed = meta_digest.as_deref().is_some_and(|d| {
        !remote_meta
            .as_ref()
            .is_none_or(|m| m.session_meta.is_empty())
            && peek_target.and_then(|t| t.last_meta_digest.as_deref()) != Some(d)
    });
    let remote_shards = client.vectors().unwrap_or_default();
    let unseen_shards: Vec<super::vectors::VectorShardRef> = remote_shards
        .iter()
        .filter(|s| !peek_target.is_some_and(|t| t.imported_vector_shards.contains(&s.shard_sha)))
        .cloned()
        .collect();
    let peek_vec_probe = vector_probe_key(paths, peek_seq, &remote_shards);
    let vectors_need_work = !unseen_shards.is_empty()
        && peek_target.and_then(|t| t.last_vector_probe_key.as_deref())
            != Some(peek_vec_probe.as_str());

    let records_idle = !peek_needs_rebuild
        && !epoch_changed
        && first_page.entries.is_empty()
        && first_page.next_seq == peek_seq;
    if records_idle && !meta_changed && !vectors_need_work {
        return Ok(PullReplicaReport {
            entries_applied: 0,
            records_applied: 0,
            previous_seq: peek_seq,
            current_seq: peek_seq,
            up_to_date: true,
        });
    }

    // Hold `IngestLease` across loading authoritative `replica-state.json`, page-by-page apply,
    // and durable checkpoint save!
    paths.ensure_dirs()?;
    let lease = IngestLease::acquire(paths, "sync pull-replica", REPLICA_LEASE_TIMEOUT)
        .context("acquire ingest lease for sync pull-replica")?;

    let mut state = load_replica_state(paths);
    let mut target = state.targets.remove(&target_key).unwrap_or_default();

    // Auto-recover if the local index was rebuilt OR the remote server_epoch changed.
    let remote_epoch_now = first_page.server_epoch.clone();
    let epoch_reset = remote_epoch_now.as_deref().is_some_and(|ep| {
        target.server_epoch.is_some() && target.server_epoch.as_deref() != Some(ep)
    });
    let local_wiped = target.last_seq > 0
        && target.has_applied_foreign_records
        && !local_has_replicated_rows(paths);
    if epoch_reset || local_wiped {
        target.last_seq = 0;
        target.has_applied_foreign_records = false;
        target.imported_vector_shards.clear();
        target.last_meta_digest = None;
        target.last_vector_probe_key = None;
    }
    if let Some(ep) = remote_epoch_now {
        target.server_epoch = Some(ep);
    }

    let previous_seq = target.last_seq;
    let mut cursor = previous_seq;
    let mut total_entries = 0usize;
    let mut total_records = 0usize;
    let mut state_dirty = false;
    let mut saw_delete = false;

    let mut epoch_key = target
        .server_epoch
        .clone()
        .unwrap_or_else(|| client.base_url().to_string());

    // Ensure local ingest checkpoint exists before populating a fresh index.
    let state_path = paths.state.join("ingest.json");
    if !crate::state::checkpoint::has_authority(&state_path)? {
        let _ = crate::state::checkpoint::CheckpointWriter::open(&state_path, &lease, true)?;
    }

    // Apply pages incrementally and persist `replica-state.json` after EVERY committed page!
    let mut cached_first =
        (!epoch_reset && !local_wiped && cursor == peek_seq).then_some(first_page);
    let mut epoch_restarts = 0u32;
    loop {
        let page = match cached_first.take() {
            Some(p) => p,
            None => client.records(cursor, REPLICA_PAGE_LIMIT, Some(&identity.uuid))?,
        };
        if let Some(ep) = &page.server_epoch {
            if target.server_epoch.is_some() && target.server_epoch.as_deref() != Some(ep.as_str())
            {
                // Mid-pull server_epoch change: restart cleanly from seq 0 under the new epoch!
                epoch_restarts += 1;
                if epoch_restarts > 3 {
                    anyhow::bail!("remote server_epoch changed repeatedly during pull-replica");
                }
                target.server_epoch = Some(ep.clone());
                target.last_seq = 0;
                target.has_applied_foreign_records = false;
                target.imported_vector_shards.clear();
                target.last_meta_digest = None;
                target.last_vector_probe_key = None;
                cursor = 0;
                epoch_key = ep.clone();
                state_dirty = true;
                state.targets.insert(target_key.clone(), target.clone());
                save_replica_state(paths, &state)?;
                continue;
            }
            if target.server_epoch.is_none() {
                target.server_epoch = Some(ep.clone());
                epoch_key = ep.clone();
                state_dirty = true;
            }
        }
        let advanced = page.next_seq > cursor;
        let next_cursor = page.next_seq;

        if !page.entries.is_empty() {
            // Pre-scan for `deleted: true` entries in this page so earlier adds for a pruned
            // machine in the SAME page are skipped (avoiding buffered Tantivy adds surviving
            // `delete_by_source_path`!).
            let mut max_delete_seq_by_machine: HashMap<String, i64> = HashMap::new();
            for entry in &page.entries {
                if entry.deleted {
                    max_delete_seq_by_machine
                        .entry(entry.machine_id.clone())
                        .and_modify(|s| *s = (*s).max(entry.seq))
                        .or_insert(entry.seq);
                }
            }

            let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index)?;
            let mut writer = index.writer()?;
            let mut analytics = AnalyticsWriter::open(analytics_path(&paths.state))?;

            for entry in page.entries {
                total_entries += 1;
                if entry.deleted {
                    saw_delete = true;
                    // Explicit prune deletion event: purge all replicated records for this machine!
                    let prefix = format!("{HUB_PATH_PREFIX}{}/", entry.machine_id);
                    for sp in collect_hub_paths_for_machine(paths, &prefix) {
                        index.delete_by_source_path(&mut writer, &sp);
                    }
                    analytics.delete_source_path_prefix(&prefix)?;
                    continue;
                }
                if max_delete_seq_by_machine
                    .get(&entry.machine_id)
                    .is_some_and(|&del_seq| entry.seq < del_seq)
                {
                    continue;
                }

                let Some(source_kind) = SourceKind::from_label(&entry.source) else {
                    continue;
                };
                let paths_for_entry: HashSet<String> = entry
                    .records
                    .iter()
                    .map(|r| encode_hub_path(&entry.machine_id, &r.source_path))
                    .collect();
                for hub_path in &paths_for_entry {
                    if !entry.incremental {
                        let scope = crate::state::SessionScope {
                            session_id: entry.session_id.clone(),
                            source_path: hub_path.clone(),
                        };
                        index.delete_by_source_scope(&mut writer, &scope)?;
                        analytics.delete_session_for_source(source_kind, &scope)?;
                    }
                    if let Some(cwd_str) = &entry.cwd {
                        analytics.set_session_cwd(
                            source_kind,
                            hub_path,
                            &entry.session_id,
                            cwd_str,
                        );
                    }
                }

                let mut seen_ids = HashSet::with_capacity(entry.records.len());
                for (rec_idx, mut record) in entry.records.into_iter().enumerate() {
                    let cid = crate::retrieval::canonical_record_id(&record);
                    if !seen_ids.insert(cid) {
                        continue;
                    }
                    let doc_id = replica_doc_id(&epoch_key, entry.seq, rec_idx);
                    // Idempotent crashed-page replay guard: if this incremental deterministic
                    // doc_id is already committed in Tantivy, skip re-adding it!
                    if entry.incremental && index.get_by_doc_id(doc_id)?.is_some() {
                        continue;
                    }
                    record.doc_id = doc_id;
                    record.source_path = encode_hub_path(&entry.machine_id, &record.source_path);
                    analytics.record(&record)?;
                    index.add_record_owned(&mut writer, record)?;
                    total_records += 1;
                    target.has_applied_foreign_records = true;
                }
            }

            writer.commit()?;
            index.publish_generation()?;
            analytics.flush()?;
            if saw_delete {
                // If pruning deleted the last foreign machine, clear `has_applied_foreign_records`
                // so future idle ticks do not mistake an empty replica for a wiped local index!
                target.has_applied_foreign_records = local_has_replicated_rows(paths);
            }
            if target.has_applied_foreign_records {
                // Ensure `memex sql` / `memex.sessions` works immediately on a fresh replica!
                let store = AnalyticsStore::open(analytics_path(&paths.state))?;
                store.mark_complete()?;
            }
        }

        if advanced || total_entries > 0 {
            cursor = next_cursor;
            target.last_seq = cursor;
            state_dirty = true;
            state.targets.insert(target_key.clone(), target.clone());
            save_replica_state(paths, &state)?;
        }

        if !page.has_more || !advanced {
            break;
        }
    }

    if total_records > 0
        && let Ok(live) = SearchIndex::open_existing(&paths.index)
        && live.needs_compaction().unwrap_or(false)
        && let Ok(compact) = SearchIndex::open_or_create_for_continuous_ingest(&paths.index)
        && compact
            .compact_small_segments(crate::index::COMPACTION_RETAINED_SEGMENTS)
            .unwrap_or(0)
            > 0
    {
        let _ = compact.publish_generation();
    }

    // Merge remote user metadata (LWW projects + tags with deletion tombstones).
    if let Some(ref remote_meta) = remote_meta
        && !remote_meta.session_meta.is_empty()
        && let Some(ref d) = meta_digest
        && target.last_meta_digest.as_deref() != Some(d.as_str())
    {
        super::meta::merge_session_meta(paths, &remote_meta.session_meta)?;
        target.last_meta_digest = Some(d.clone());
        state_dirty = true;
    }

    // Pull and import unseen content-addressed vector shards under the shared EMBEDDING lease
    // (one single batch save -> one vector generation, never racing the background embedder!).
    // Works identically against both Cloudflare DO+R2 and self-hosted `memex sync serve` hubs.
    let current_shards: Vec<super::vectors::VectorShardRef> = remote_shards
        .iter()
        .filter(|s| !target.imported_vector_shards.contains(&s.shard_sha))
        .cloned()
        .collect();
    let mut vectors_imported = 0usize;
    if !current_shards.is_empty() && SearchIndex::exists(&paths.index) {
        let mut decoded = Vec::new();
        let mut fetched_shas = Vec::new();
        for shard_ref in current_shards {
            if let Ok(Some(bytes)) = client.get_vector_shard(&shard_ref.shard_sha)
                && let Ok(shard) = super::vectors::VectorShard::decode_zst(&bytes)
            {
                decoded.push(shard);
                fetched_shas.push(shard_ref.shard_sha);
            }
        }
        if !decoded.is_empty() {
            let _embed_lease = IngestLease::acquire_embedding(
                paths,
                "sync pull-replica vector import",
                REPLICA_LEASE_TIMEOUT,
            )
            .context("acquire embedding lease for vector shard import")?;
            let outcome = super::vectors::import_shards_batch(paths, &decoded)?;
            vectors_imported = outcome.imported;
            // ONLY mark shards that were model/dimension-compatible AND matched >= 1 local doc!
            // Shards that arrived before their records or for another model stay pending until
            // records arrive or the local vector model changes.
            for (idx, sha) in fetched_shas.into_iter().enumerate() {
                if outcome.satisfied_indices.contains(&idx) {
                    target.imported_vector_shards.insert(sha);
                }
            }
            target.last_vector_probe_key = Some(vector_probe_key(paths, cursor, &remote_shards));
            state_dirty = true;
        }
    }

    if state_dirty {
        state.targets.insert(target_key, target);
        save_replica_state(paths, &state)?;
    }
    drop(lease);

    Ok(PullReplicaReport {
        entries_applied: total_entries,
        records_applied: total_records,
        previous_seq,
        current_seq: cursor,
        up_to_date: total_entries == 0 && !meta_changed && vectors_imported == 0,
    })
}
