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
use super::hub::HUB_PATH_PREFIX;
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
/// Bump whenever the local replica projection layout (`source_path` namespace, `doc_id` derivation,
/// or analytics cursor scoping) changes so upgraded replicas cleanly purge legacy rows and replay.
const REPLICA_PROJECTION_VERSION: u32 = 2;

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
    analytics_seq: i64,
    #[serde(default)]
    projection_version: u32,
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

/// Deterministic, globally unique high-bit `doc_id` derived from `(target_ns, server_epoch, seq,
/// idx)` so multiple hubs — even clones sharing a copied `server_epoch` — can never collide, and
/// replaying the same event yields the exact same `doc_id`.
fn replica_doc_id(target_ns: &str, server_epoch: &str, seq: i64, idx: usize) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(target_ns.as_bytes());
    hasher.update(b":");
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

fn replica_analytics_cursor_key(target_ns: &str, epoch_key: &str) -> String {
    format!("replica_analytics_seq:{target_ns}:{epoch_key}")
}

fn is_legacy_unscoped_hub_path(source_path: &str) -> bool {
    source_path.starts_with(HUB_PATH_PREFIX)
        && !source_path.starts_with(&format!("{HUB_PATH_PREFIX}t/"))
}

/// Deterministic 16-hex-char namespace per remote target URL so multi-target replicas own
/// disjoint `hub://t/<target_ns>/<machine_id>/<origin_path>` scopes. Resetting or pruning
/// target A can NEVER touch target B's replicated records or analytics rows!
fn replica_target_ns(target_key: &str) -> String {
    let digest = Sha256::digest(target_key.as_bytes());
    format!(
        "{:016x}",
        u64::from_le_bytes(digest[..8].try_into().expect("8 bytes"))
    )
}

fn replica_target_prefix(target_ns: &str) -> String {
    format!("{HUB_PATH_PREFIX}t/{target_ns}/")
}

fn encode_replica_path(target_ns: &str, machine_id: &str, origin_path: &str) -> String {
    let trimmed = origin_path.trim_start_matches('/');
    format!("{HUB_PATH_PREFIX}t/{target_ns}/{machine_id}/{trimmed}")
}

/// Detect whether THIS target's replicated rows still exist in the local index/analytics store
/// (so rebuilding the local index triggers a clean re-pull from seq 0, while another target's
/// rows can never mask this target!).
fn local_has_replicated_rows_for_prefix(paths: &Paths, prefix: &str) -> bool {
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
    let prefix_chars = prefix.chars().count() as i64;
    conn.query_row(
        "SELECT 1 FROM sessions WHERE substr(source_path, 1, ?2) = ?1 LIMIT 1",
        rusqlite::params![prefix, prefix_chars],
        |_| Ok(()),
    )
    .is_ok()
}

fn local_has_non_hub_rows(paths: &Paths) -> bool {
    let db_path = analytics_path(&paths.state);
    let prefix_chars = HUB_PATH_PREFIX.chars().count() as i64;
    if db_path.exists()
        && let Ok(conn) = rusqlite::Connection::open_with_flags(
            &db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        && conn
            .query_row(
                "SELECT 1 FROM sessions WHERE substr(source_path, 1, ?2) != ?1 LIMIT 1",
                rusqlite::params![HUB_PATH_PREFIX, prefix_chars],
                |_| Ok(()),
            )
            .is_ok()
    {
        return true;
    }
    if !AnalyticsStore::is_complete(&db_path)
        && SearchIndex::exists(&paths.index)
        && let Ok(idx) = SearchIndex::open_existing(&paths.index)
    {
        let mut found_local = false;
        let _ = idx.for_each_record(|rec| {
            if !rec.source_path.starts_with(HUB_PATH_PREFIX) {
                found_local = true;
                return Err(anyhow::anyhow!("found_local"));
            }
            Ok(())
        });
        if found_local {
            return true;
        }
    }
    false
}

/// Purge ONLY legacy Pass-4 unscoped `hub://<machine>/<origin>` rows (those starting with `hub://`
/// and NOT starting with `hub://t/`) from local Tantivy and Analytics, leaving every scoped
/// `hub://t/<ns>/...` target and every local non-hub session untouched!
fn collect_legacy_unscoped_hub_paths(paths: &Paths) -> Result<Vec<String>> {
    let db_path = analytics_path(&paths.state);
    let mut out = HashSet::new();
    let hub_chars = HUB_PATH_PREFIX.chars().count() as i64;
    let scoped_prefix = format!("{HUB_PATH_PREFIX}t/");
    let scoped_chars = scoped_prefix.chars().count() as i64;
    if db_path.exists() {
        let conn = rusqlite::Connection::open_with_flags(
            &db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        let mut stmt = conn.prepare(
            "SELECT DISTINCT source_path FROM sessions
             WHERE substr(source_path, 1, ?2) = ?1
               AND substr(source_path, 1, ?4) != ?3",
        )?;
        let rows = stmt.query_map(
            rusqlite::params![HUB_PATH_PREFIX, hub_chars, scoped_prefix, scoped_chars],
            |r| r.get::<_, String>(0),
        )?;
        for sp in rows {
            out.insert(sp?);
        }
    }
    if SearchIndex::exists(&paths.index) {
        let idx = SearchIndex::open_existing(&paths.index)?;
        idx.for_each_record(|rec| {
            if is_legacy_unscoped_hub_path(&rec.source_path) {
                out.insert(rec.source_path);
            }
            Ok(())
        })?;
    }
    Ok(out.into_iter().collect())
}

fn local_has_legacy_unscoped_hub_rows(paths: &Paths) -> bool {
    collect_legacy_unscoped_hub_paths(paths).is_ok_and(|v| !v.is_empty())
}

fn purge_legacy_unscoped_hub_rows(paths: &Paths) -> Result<usize> {
    let legacy_paths = collect_legacy_unscoped_hub_paths(paths)?;
    if legacy_paths.is_empty() {
        return Ok(0);
    }
    if SearchIndex::exists(&paths.index) {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index)?;
        let mut writer = index.writer()?;
        for sp in &legacy_paths {
            index.delete_by_source_path(&mut writer, sp);
        }
        writer.commit()?;
        index.publish_generation()?;
    }
    let db_path = analytics_path(&paths.state);
    if db_path.exists() {
        let mut analytics = AnalyticsWriter::open(&db_path)?;
        analytics.prepare().commit(&legacy_paths, &[])?;
    }
    Ok(legacy_paths.len())
}

/// Purge ONLY THIS target's replicated rows (`hub://t/<target_ns>/...`) from local Tantivy and
/// Analytics, atomically resetting this target's analytics cursor to 0 without touching any other
/// replica target!
fn purge_target_replicated_rows(
    paths: &Paths,
    target_prefix: &str,
    analytics_cursor_key: &str,
) -> Result<()> {
    let paths_to_delete = collect_hub_paths_for_prefix(paths, target_prefix)?;
    if !paths_to_delete.is_empty() && SearchIndex::exists(&paths.index) {
        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index)?;
        let mut writer = index.writer()?;
        for sp in &paths_to_delete {
            index.delete_by_source_path(&mut writer, sp);
        }
        writer.commit()?;
        index.publish_generation()?;
    }
    let db_path = analytics_path(&paths.state);
    if db_path.exists() {
        let mut analytics = AnalyticsWriter::open(&db_path)?;
        analytics.delete_source_path_prefix(target_prefix)?;
        analytics.set_meta(analytics_cursor_key, "0");
        analytics.flush()?;
    }
    Ok(())
}

fn collect_hub_paths_for_prefix(paths: &Paths, prefix: &str) -> Result<Vec<String>> {
    let db_path = analytics_path(&paths.state);
    let mut out = HashSet::new();
    let prefix_chars = prefix.chars().count() as i64;
    if db_path.exists() {
        let conn = rusqlite::Connection::open_with_flags(
            &db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        let mut stmt = conn.prepare(
            "SELECT DISTINCT source_path FROM sessions WHERE substr(source_path, 1, ?2) = ?1",
        )?;
        let rows = stmt.query_map(rusqlite::params![prefix, prefix_chars], |r| {
            r.get::<_, String>(0)
        })?;
        for sp in rows {
            out.insert(sp?);
        }
    }
    // Always union Tantivy source paths too (never rely solely on potentially partial analytics).
    if SearchIndex::exists(&paths.index) {
        let idx = SearchIndex::open_existing(&paths.index)?;
        idx.for_each_record(|rec| {
            if rec.source_path.starts_with(prefix) {
                out.insert(rec.source_path);
            }
            Ok(())
        })?;
    }
    Ok(out.into_iter().collect())
}

fn vector_probe_key(
    paths: &Paths,
    seq: i64,
    remote_shards: &[super::vectors::VectorShardRef],
) -> String {
    if remote_shards.is_empty() {
        return format!("empty:{seq}");
    }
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
    let target_ns = replica_target_ns(&target_key);
    let target_prefix = replica_target_prefix(&target_ns);

    // Fast read-only peek BEFORE acquiring any write lock so an idle laptop does 0 disk writes
    // (not even creating/touching lock files when nothing changed!).
    let peek_state = load_replica_state(paths);
    let peek_target = peek_state.targets.get(&target_key);
    let peek_seq = peek_target.map(|t| t.last_seq).unwrap_or(0);
    let peek_epoch = peek_target.and_then(|t| t.server_epoch.as_deref());
    let peek_needs_migration = peek_target
        .is_some_and(|t| t.projection_version < REPLICA_PROJECTION_VERSION)
        || (peek_target.is_none() && local_has_legacy_unscoped_hub_rows(paths));
    let peek_needs_rebuild = peek_needs_migration
        || peek_target.is_some_and(|t| {
            t.last_seq > 0
                && t.has_applied_foreign_records
                && !local_has_replicated_rows_for_prefix(paths, &target_prefix)
        });

    let peek_fetch_cursor = if peek_needs_rebuild { 0 } else { peek_seq };
    let first_page = client.records(peek_fetch_cursor, REPLICA_PAGE_LIMIT, Some(&identity.uuid))?;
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

    // Auto-recover if upgrading from pre-v2 projection layout, if the local index was rebuilt,
    // OR if the remote server_epoch changed.
    let remote_epoch_now = first_page.server_epoch.clone();
    let prev_epoch_key = target
        .server_epoch
        .clone()
        .unwrap_or_else(|| client.base_url().to_string());
    let epoch_reset = remote_epoch_now.as_deref().is_some_and(|ep| {
        target.server_epoch.is_some() && target.server_epoch.as_deref() != Some(ep)
    });
    let mut state_dirty = false;
    let mut epoch_changed_during_pull = false;
    let mut needs_reset = epoch_reset;

    // One-time Pass-4/Pass-5 -> Pass-6 migration: purge legacy unscoped `hub://<machine>/...`
    // rows without touching any other scoped `hub://t/<ns>/...` target or local non-hub rows.
    if target.projection_version < REPLICA_PROJECTION_VERSION {
        let purged_legacy = purge_legacy_unscoped_hub_rows(paths)?;
        if purged_legacy > 0 || target.last_seq > 0 {
            let old_cursor_key = replica_analytics_cursor_key(&target_ns, &prev_epoch_key);
            purge_target_replicated_rows(paths, &target_prefix, &old_cursor_key)?;
            // Also reset any pre-Pass-6 unscoped analytics cursor for this target namespace.
            let db_path = analytics_path(&paths.state);
            if db_path.exists() {
                let mut analytics = AnalyticsWriter::open(&db_path)?;
                analytics.set_meta(format!("replica_analytics_seq:{target_ns}"), "0");
                analytics.flush()?;
            }
            needs_reset = true;
        }
        target.projection_version = REPLICA_PROJECTION_VERSION;
        state_dirty = true;
    }

    let local_wiped = !needs_reset
        && target.last_seq > 0
        && target.has_applied_foreign_records
        && !local_has_replicated_rows_for_prefix(paths, &target_prefix);
    if epoch_reset {
        let old_cursor_key = replica_analytics_cursor_key(&target_ns, &prev_epoch_key);
        purge_target_replicated_rows(paths, &target_prefix, &old_cursor_key)?;
        epoch_changed_during_pull = true;
        state_dirty = true;
    }
    if needs_reset || local_wiped {
        target.last_seq = 0;
        target.analytics_seq = 0;
        target.has_applied_foreign_records = false;
        target.imported_vector_shards.clear();
        target.last_meta_digest = None;
        target.last_vector_probe_key = None;
        state_dirty = true;
    }
    let mut epoch_adopted = false;
    if let Some(ep) = remote_epoch_now {
        if target.server_epoch.as_deref() != Some(ep.as_str()) {
            epoch_adopted = true;
            state_dirty = true;
        }
        target.server_epoch = Some(ep);
    }

    let mut epoch_key = target
        .server_epoch
        .clone()
        .unwrap_or_else(|| client.base_url().to_string());
    let mut analytics_cursor_key = replica_analytics_cursor_key(&target_ns, &epoch_key);

    // Persist adopted `server_epoch` / `projection_version` / reset cursor BEFORE publishing any
    // projections so a crash mid-first-pull can NEVER lose epoch binding!
    if epoch_adopted || needs_reset || local_wiped || state_dirty {
        state.targets.insert(target_key.clone(), target.clone());
        save_replica_state(paths, &state)?;
        state_dirty = false;
    }

    let previous_seq = target.last_seq;
    let mut cursor = previous_seq;
    let analytics_db = analytics_path(&paths.state);
    // Authoritative analytics cursor lives INSIDE `analytics.sqlite` scoped by BOTH `target_ns`
    // and `epoch_key` (updated atomically in the exact same SQLite transaction as session writes!).
    let mut analytics_applied_seq = if needs_reset || local_wiped {
        0
    } else {
        AnalyticsStore::meta_i64(&analytics_db, &analytics_cursor_key).unwrap_or(0)
    };
    let mut total_entries = 0usize;
    let mut total_records = 0usize;
    let mut saw_delete = false;

    // Ensure local ingest checkpoint exists before populating a fresh index.
    let state_path = paths.state.join("ingest.json");
    if !crate::state::checkpoint::has_authority(&state_path)? {
        let _ = crate::state::checkpoint::CheckpointWriter::open(&state_path, &lease, true)?;
    }

    // Apply pages incrementally and persist `replica-state.json` after EVERY committed page!
    // Only reuse the pre-lease `first_page` when the authoritative cursor matches the exact
    // sequence we fetched during the peek (never regressing a cursor repaired concurrently!).
    let mut cached_first =
        (!needs_reset && !local_wiped && cursor == peek_fetch_cursor).then_some(first_page);
    let mut epoch_restarts = 0u32;
    loop {
        let page = match cached_first.take() {
            Some(p) => p,
            None => client.records(cursor, REPLICA_PAGE_LIMIT, Some(&identity.uuid))?,
        };
        if let Some(ep) = &page.server_epoch {
            if target.server_epoch.is_some() && target.server_epoch.as_deref() != Some(ep.as_str())
            {
                // Mid-pull server_epoch change: purge ONLY this target's old-epoch replicated rows
                // and restart cleanly from seq 0 under the new epoch!
                epoch_restarts += 1;
                if epoch_restarts > 3 {
                    anyhow::bail!("remote server_epoch changed repeatedly during pull-replica");
                }
                purge_target_replicated_rows(paths, &target_prefix, &analytics_cursor_key)?;
                epoch_changed_during_pull = true;
                target.server_epoch = Some(ep.clone());
                target.last_seq = 0;
                target.analytics_seq = 0;
                analytics_applied_seq = 0;
                target.has_applied_foreign_records = false;
                target.imported_vector_shards.clear();
                target.last_meta_digest = None;
                target.last_vector_probe_key = None;
                cursor = 0;
                epoch_key = ep.clone();
                analytics_cursor_key = replica_analytics_cursor_key(&target_ns, &epoch_key);
                state.targets.insert(target_key.clone(), target.clone());
                save_replica_state(paths, &state)?;
                continue;
            }
            if target.server_epoch.is_none() {
                target.server_epoch = Some(ep.clone());
                epoch_key = ep.clone();
                analytics_cursor_key = replica_analytics_cursor_key(&target_ns, &epoch_key);
                analytics_applied_seq =
                    AnalyticsStore::meta_i64(&analytics_db, &analytics_cursor_key).unwrap_or(0);
                // Persist newly adopted server_epoch BEFORE publishing any projections!
                state.targets.insert(target_key.clone(), target.clone());
                save_replica_state(paths, &state)?;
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
            let mut analytics = AnalyticsWriter::open(&analytics_db)?;
            // Track machines deleted AND `(machine_id, session_id, hub_path)` scopes replaced
            // earlier in THIS page so subsequent incremental appends in the same page are NEVER
            // skipped during crash replay after a deletion or full replacement queued on `writer`!
            let mut deleted_machines_in_page: HashSet<String> = HashSet::new();
            let mut replaced_scopes_in_page: HashSet<(String, String, String)> = HashSet::new();
            // Scopes where an incremental record is ALREADY present in Tantivy while the analytics
            // cursor lags behind (crash between Tantivy commit and analytics flush, possibly with
            // `memex analytics-backfill` run in between!). Rather than blindly adding +1 (which
            // would double-count after backfill), we deterministically recompute these scopes from
            // Tantivy right after `writer.commit(); index.publish_generation();`!
            let mut recompute_analytics_scopes: HashSet<(SourceKind, String, String)> =
                HashSet::new();
            let mut analytics_mutated = false;

            for entry in page.entries {
                total_entries += 1;
                let entry_needs_analytics = entry.seq > analytics_applied_seq;
                if entry.deleted {
                    saw_delete = true;
                    // Explicit prune deletion event: purge ONLY this target's replicated records
                    // for this machine (never touching another target's copy!).
                    let prefix = format!("{target_prefix}{}/", entry.machine_id);
                    for sp in collect_hub_paths_for_prefix(paths, &prefix)? {
                        index.delete_by_source_path(&mut writer, &sp);
                    }
                    if entry_needs_analytics {
                        analytics.delete_source_path_prefix(&prefix)?;
                        analytics_mutated = true;
                    }
                    deleted_machines_in_page.insert(entry.machine_id.clone());
                    replaced_scopes_in_page.retain(|(m, _, _)| m != &entry.machine_id);
                    recompute_analytics_scopes.retain(|(_, _, sp)| !sp.starts_with(&prefix));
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
                    .map(|r| encode_replica_path(&target_ns, &entry.machine_id, &r.source_path))
                    .collect();
                if !entry.incremental {
                    // Also retire moved/deleted previous paths recorded for this session replacement!
                    for prev_origin in &entry.previous_paths {
                        let prev_hub_path =
                            encode_replica_path(&target_ns, &entry.machine_id, prev_origin);
                        if !paths_for_entry.contains(&prev_hub_path) {
                            let scope = crate::state::SessionScope {
                                session_id: entry.session_id.clone(),
                                source_path: prev_hub_path.clone(),
                            };
                            index.delete_by_source_scope(&mut writer, &scope)?;
                            if entry_needs_analytics {
                                analytics.delete_session_for_source(source_kind, &scope)?;
                                analytics_mutated = true;
                            }
                            replaced_scopes_in_page.insert((
                                entry.machine_id.clone(),
                                entry.session_id.clone(),
                                prev_hub_path.clone(),
                            ));
                            recompute_analytics_scopes.remove(&(
                                source_kind,
                                entry.session_id.clone(),
                                prev_hub_path,
                            ));
                        }
                    }
                }
                for hub_path in &paths_for_entry {
                    if !entry.incremental {
                        let scope = crate::state::SessionScope {
                            session_id: entry.session_id.clone(),
                            source_path: hub_path.clone(),
                        };
                        index.delete_by_source_scope(&mut writer, &scope)?;
                        if entry_needs_analytics {
                            analytics.delete_session_for_source(source_kind, &scope)?;
                            analytics_mutated = true;
                        }
                        replaced_scopes_in_page.insert((
                            entry.machine_id.clone(),
                            entry.session_id.clone(),
                            hub_path.clone(),
                        ));
                        recompute_analytics_scopes.remove(&(
                            source_kind,
                            entry.session_id.clone(),
                            hub_path.clone(),
                        ));
                    }
                    if entry_needs_analytics && let Some(cwd_str) = &entry.cwd {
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
                    let doc_id = replica_doc_id(&target_ns, &epoch_key, entry.seq, rec_idx);
                    let hub_path =
                        encode_replica_path(&target_ns, &entry.machine_id, &record.source_path);
                    let was_invalidated_in_page = deleted_machines_in_page
                        .contains(&entry.machine_id)
                        || replaced_scopes_in_page.contains(&(
                            entry.machine_id.clone(),
                            entry.session_id.clone(),
                            hub_path.clone(),
                        ));
                    // Coherent exactly-once crash & backfill-safe replay:
                    // - Tantivy skips incremental docs already committed unless their machine was
                    //   deleted or their scope was replaced earlier in THIS page.
                    // - Analytics checks its own transactional cursor (`analytics_applied_seq`).
                    // - If a doc is ALREADY in Tantivy while analytics lags (crash window where
                    //   `analytics-backfill` may have ALREADY counted it!), schedule an exact
                    //   Tantivy-derived recompute of that scope instead of blind additive +1!
                    let skip_tantivy = entry.incremental
                        && !was_invalidated_in_page
                        && index.get_by_doc_id(doc_id)?.is_some();
                    let skip_analytics = !entry_needs_analytics;
                    if skip_tantivy && skip_analytics {
                        continue;
                    }
                    record.doc_id = doc_id;
                    record.source_path = hub_path.clone();
                    if skip_tantivy && !skip_analytics {
                        recompute_analytics_scopes.insert((
                            source_kind,
                            entry.session_id.clone(),
                            hub_path,
                        ));
                        analytics_mutated = true;
                        target.has_applied_foreign_records = true;
                        continue;
                    }
                    if !skip_analytics {
                        analytics.record(&record)?;
                        analytics_mutated = true;
                    }
                    if !skip_tantivy {
                        index.add_record_owned(&mut writer, record)?;
                        total_records += 1;
                    }
                    target.has_applied_foreign_records = true;
                }
            }

            writer.commit()?;
            index.publish_generation()?;

            // Deterministically recompute any incremental scope that was already present in
            // Tantivy while `analytics_applied_seq` lagged (backfill-safe!).
            for (source_kind, session_id, hub_path) in recompute_analytics_scopes {
                let scope = crate::state::SessionScope {
                    session_id: session_id.clone(),
                    source_path: hub_path.clone(),
                };
                analytics.delete_session_for_source(source_kind, &scope)?;
                for rec in index.records_by_session_id(&session_id)? {
                    if rec.source == source_kind && rec.source_path == hub_path {
                        analytics.record(&rec)?;
                    }
                }
                analytics_mutated = true;
            }

            if analytics_mutated || next_cursor > analytics_applied_seq {
                analytics.set_meta(&analytics_cursor_key, next_cursor.to_string());
                // Only mark analytics complete on pure replicas (with NO unbackfilled local
                // non-hub rows) so we never suppress an incomplete workstation's local backfill!
                if !local_has_non_hub_rows(paths) {
                    analytics.mark_complete_on_flush();
                }
                analytics.flush()?;
                analytics_applied_seq = next_cursor;
            }
            target.analytics_seq = analytics_applied_seq;
            if saw_delete {
                // If pruning deleted the last foreign machine for THIS target, clear
                // `has_applied_foreign_records` so future idle ticks do not mistake an empty
                // replica for a wiped local index!
                target.has_applied_foreign_records =
                    local_has_replicated_rows_for_prefix(paths, &target_prefix);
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

    // If an epoch reset happened, re-fetch metadata and vector shards from the NEW epoch so we
    // never apply stale pre-reset metadata or vector listings!
    let (remote_meta, meta_digest, remote_shards) = if epoch_changed_during_pull {
        let fresh_meta = client.metadata().ok();
        let fresh_digest = fresh_meta.as_ref().map(|m| {
            let payload = super::meta::MetadataSyncPayload {
                session_meta: m.session_meta.clone(),
                ..Default::default()
            };
            payload.digest()
        });
        let fresh_shards = client.vectors().unwrap_or_default();
        (fresh_meta, fresh_digest, fresh_shards)
    } else {
        (remote_meta, meta_digest, remote_shards)
    };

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
        let mut any_download_failed = false;
        for shard_ref in current_shards {
            match client.get_vector_shard(&shard_ref.shard_sha) {
                Ok(Some(bytes)) => {
                    match super::vectors::VectorShard::decode_zst_verified(
                        &bytes,
                        &shard_ref.shard_sha,
                    ) {
                        Ok(shard)
                            if shard.model == shard_ref.model
                                && shard.dimensions == shard_ref.dimensions =>
                        {
                            decoded.push(shard);
                            fetched_shas.push(shard_ref.shard_sha);
                        }
                        _ => {
                            any_download_failed = true;
                        }
                    }
                }
                Ok(None) | Err(_) => {
                    any_download_failed = true;
                }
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
            // ONLY mark shards whose ENTIRE set of valid entries matched local documents!
            // Partially matched shards stay pending so remaining entries import when their
            // records arrive.
            for (idx, sha) in fetched_shas.into_iter().enumerate() {
                if outcome.fully_satisfied_indices.contains(&idx) {
                    target.imported_vector_shards.insert(sha);
                }
            }
            if !any_download_failed {
                target.last_vector_probe_key =
                    Some(vector_probe_key(paths, cursor, &remote_shards));
            }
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
