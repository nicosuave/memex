//! Cursor-based incremental pull-replica for persistent workstations (`[sync] pull_replica = true`).
//!
//! Ephemeral sandboxes keep `pull_replica = false` (0 local download; federated HTTP RPC to the
//! hub). Persistent laptops that want 100% offline search across all machines opt into
//! `pull_replica = true`: each cycle pulls only new entries from `GET /v1/records?since=<seq>`
//! and applies them directly into the local `SearchIndex` and `AnalyticsStore` under
//! `hub://<machine_id>/<origin_path>` using non-colliding high-bit `doc_id`s.

use super::client::HubClient;
use super::hub::{HUB_PATH_PREFIX, HubRecordLogEntry, encode_hub_path};
use crate::analytics::{AnalyticsStore, AnalyticsWriter, analytics_path};
use crate::config::Paths;
use crate::index::SearchIndex;
use crate::lease::IngestLease;
use crate::machine_identity::MachineIdentity;
use crate::types::SourceKind;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::time::Duration;

/// High-bit namespace for replicated remote documents so their `doc_id`s can never collide with
/// local `IngestState.next_doc_id` allocations (which start at 1).
const REPLICA_DOC_ID_BASE: u64 = 1u64 << 62;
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
    next_doc_offset: u64,
}

fn load_replica_state(paths: &Paths) -> ReplicaState {
    let path = paths.root.join("sync").join("replica-state.json");
    fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn save_replica_state(paths: &Paths, state: &ReplicaState) {
    let sync_dir = paths.root.join("sync");
    if fs::create_dir_all(&sync_dir).is_err() {
        return;
    }
    let target = sync_dir.join("replica-state.json");
    if let Ok(json) = serde_json::to_vec(state)
        && let Ok(mut tmp) = tempfile::NamedTempFile::new_in(&sync_dir)
        && tmp.write_all(&json).is_ok()
    {
        let _ = tmp.persist(target);
    }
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
    let pattern = format!("{HUB_PATH_PREFIX}%");
    conn.query_row(
        "SELECT 1 FROM sessions WHERE source_path LIKE ?1 LIMIT 1",
        rusqlite::params![pattern],
        |_| Ok(()),
    )
    .is_ok()
}

/// Pull incremental remote records from `GET /v1/records?since=<seq>` into the local index so
/// normal `memex search`, `memex sessions`, `memex show`, and `memex context` work 100% offline.
///
/// When already caught up, performs 0 local disk writes (never touches Tantivy, Analytics, or
/// `replica-state.json`).
pub fn pull_replica(
    paths: &Paths,
    client: &HubClient,
    ephemeral: bool,
    label: Option<&str>,
) -> Result<PullReplicaReport> {
    let identity = MachineIdentity::resolve(paths, ephemeral, label)?;
    let mut state = load_replica_state(paths);
    let target_key = format!("hub:{}", client.base_url());
    let target = state.targets.entry(target_key).or_default();

    // Auto-recover if the local index was rebuilt since the last replica pull.
    if target.last_seq > 0 && !local_has_replicated_rows(paths) {
        target.last_seq = 0;
        target.next_doc_offset = 0;
    }

    let previous_seq = target.last_seq;
    let mut cursor = previous_seq;
    let mut entries: Vec<HubRecordLogEntry> = Vec::new();

    loop {
        let page = client.records(cursor, REPLICA_PAGE_LIMIT, Some(&identity.uuid))?;
        let advanced = page.next_seq > cursor;
        cursor = page.next_seq;
        entries.extend(page.entries);
        if !page.has_more || !advanced {
            break;
        }
    }

    // Idle short-circuit: nothing new on the hub → 0 disk writes.
    if entries.is_empty() && cursor == previous_seq {
        return Ok(PullReplicaReport {
            entries_applied: 0,
            records_applied: 0,
            previous_seq,
            current_seq: cursor,
            up_to_date: true,
        });
    }

    let mut records_applied = 0usize;
    let entries_applied = entries.len();

    if !entries.is_empty() {
        // Pull and merge user-owned `session-metadata.sqlite` (LWW project overrides + tags)
        // alongside the replicated search records so offline laptops see remote tags/projects too!
        if let Ok(remote_meta) = client.metadata()
            && !remote_meta.session_meta.is_empty()
        {
            let _ = super::meta::merge_session_meta(paths, &remote_meta.session_meta);
        }
        paths.ensure_dirs()?;
        let lease = IngestLease::acquire(paths, "sync pull-replica", REPLICA_LEASE_TIMEOUT)
            .context("acquire ingest lease for sync pull-replica")?;
        // Ensure the local ingest checkpoint exists before populating a fresh index so
        // subsequent `memex index` / `memex sync push` runs see a valid initialized checkpoint.
        let state_path = paths.state.join("ingest.json");
        if !crate::state::checkpoint::has_authority(&state_path)? {
            let _ = crate::state::checkpoint::CheckpointWriter::open(&state_path, &lease, true)?;
        }

        let index = SearchIndex::open_or_create_for_continuous_ingest(&paths.index)?;
        let mut writer = index.writer()?;
        let mut analytics = AnalyticsWriter::open(analytics_path(&paths.state))?;

        for entry in entries {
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
                    analytics.delete_session_scope(&scope)?;
                }
                if let Some(cwd_str) = &entry.cwd {
                    analytics.set_session_cwd(source_kind, hub_path, &entry.session_id, cwd_str);
                }
            }

            let mut seen_ids = HashSet::with_capacity(entry.records.len());
            for mut record in entry.records {
                let cid = crate::retrieval::canonical_record_id(&record);
                if !seen_ids.insert(cid) {
                    continue;
                }
                target.next_doc_offset = target.next_doc_offset.saturating_add(1);
                record.doc_id = REPLICA_DOC_ID_BASE.saturating_add(target.next_doc_offset);
                record.source_path = encode_hub_path(&entry.machine_id, &record.source_path);
                analytics.record(&record)?;
                index.add_record_owned(&mut writer, record)?;
                records_applied += 1;
            }
        }

        writer.commit()?;
        index.publish_generation()?;
        if let Ok(live) = SearchIndex::open_existing(&paths.index)
            && live.needs_compaction().unwrap_or(false)
            && let Ok(compact) = SearchIndex::open_or_create_for_continuous_ingest(&paths.index)
            && compact
                .compact_small_segments(crate::index::COMPACTION_RETAINED_SEGMENTS)
                .unwrap_or(0)
                > 0
        {
            let _ = compact.publish_generation();
        }
        analytics.flush()?;
        let store = AnalyticsStore::open(analytics_path(&paths.state))?;
        store.mark_complete()?;

        // Pull and import any content-addressed vector shards from the hub/DO without inference.
        if let Ok(shards) = client.vectors() {
            for shard_ref in shards {
                if let Ok(Some(bytes)) = client.get_r2(&shard_ref.r2_key)
                    && let Ok(shard) = super::vectors::VectorShard::decode_zst(&bytes)
                {
                    let _ = super::vectors::import_shard(paths, &shard);
                }
            }
        }
    }

    target.last_seq = cursor;
    save_replica_state(paths, &state);

    Ok(PullReplicaReport {
        entries_applied,
        records_applied,
        previous_seq,
        current_seq: cursor,
        up_to_date: entries_applied == 0,
    })
}
