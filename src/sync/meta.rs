//! Full Memex SQLite metadata & auxiliary artifact sync:
//! - `state/session-metadata.sqlite` (`session_projects` LWW overrides + `session_tags`)
//! - `state/usage-cache.sqlite3` (compact per-session/model token & USD cost rollups)
//! - `memory/snapshot.json` (agent memory documents)
//! - `dreams/generations/<CURRENT>/dreams.json` (durable cross-session dreams)
//!
//! Shared identically across Cloudflare SQLite Durable Objects (`deploy/cloudflare/`),
//! local `memex sync serve`, and S3/R2 CAS (`metadata/`).

use crate::config::Paths;
use crate::dream::store::DreamStore;
use crate::machine::LOCAL_MACHINE_ID;
use crate::session_meta::{SessionMetaStore, session_meta_path};
use anyhow::Result;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncedProjectOverride {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine_id: String,
    pub source: String,
    pub session_id: String,
    pub project: String,
    pub updated_at: i64,
    #[serde(default)]
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncedSessionTag {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine_id: String,
    pub source: String,
    pub session_id: String,
    pub tag: String,
    pub created_at: i64,
    #[serde(default)]
    pub deleted: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMetaBundle {
    #[serde(default)]
    pub projects: Vec<SyncedProjectOverride>,
    #[serde(default)]
    pub tags: Vec<SyncedSessionTag>,
}

impl SessionMetaBundle {
    pub fn is_empty(&self) -> bool {
        self.projects.is_empty() && self.tags.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsageRollupRow {
    pub source: String,
    pub session_id: String,
    pub model: String,
    pub provider: String,
    pub first_ts_ms: i64,
    pub last_ts_ms: i64,
    pub event_count: i64,
    pub raw_input: i64,
    pub uncached_input: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub output: i64,
    pub reasoning: i64,
    pub cost_usd: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncedArtifact {
    pub sha256: String,
    pub updated_ms: i64,
    pub json: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MetadataSyncPayload {
    #[serde(default)]
    pub session_meta: SessionMetaBundle,
    #[serde(default)]
    pub usage_rollups: Vec<UsageRollupRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_snapshot: Option<SyncedArtifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dream_snapshot: Option<SyncedArtifact>,
}

impl MetadataSyncPayload {
    pub fn is_empty(&self) -> bool {
        self.session_meta.is_empty()
            && self.usage_rollups.is_empty()
            && self.memory_snapshot.is_none()
            && self.dream_snapshot.is_none()
    }

    pub fn digest(&self) -> String {
        let mut hasher = Sha256::new();
        for p in &self.session_meta.projects {
            hasher.update(p.machine_id.as_bytes());
            hasher.update(b"@");
            hasher.update(p.source.as_bytes());
            hasher.update(b":");
            hasher.update(p.session_id.as_bytes());
            hasher.update(b"=");
            hasher.update(p.project.as_bytes());
            hasher.update(p.updated_at.to_le_bytes());
            hasher.update([u8::from(p.deleted)]);
        }
        for t in &self.session_meta.tags {
            hasher.update(t.machine_id.as_bytes());
            hasher.update(b"@");
            hasher.update(t.source.as_bytes());
            hasher.update(b":");
            hasher.update(t.session_id.as_bytes());
            hasher.update(b"#");
            hasher.update(t.tag.as_bytes());
            hasher.update(t.created_at.to_le_bytes());
            hasher.update([u8::from(t.deleted)]);
        }
        for u in &self.usage_rollups {
            hasher.update(u.source.as_bytes());
            hasher.update(b"|");
            hasher.update(u.session_id.as_bytes());
            hasher.update(b"|");
            hasher.update(u.model.as_bytes());
            hasher.update(b"|");
            hasher.update(u.provider.as_bytes());
            hasher.update(u.first_ts_ms.to_le_bytes());
            hasher.update(u.last_ts_ms.to_le_bytes());
            hasher.update(u.event_count.to_le_bytes());
            hasher.update(u.raw_input.to_le_bytes());
            hasher.update(u.uncached_input.to_le_bytes());
            hasher.update(u.cache_read.to_le_bytes());
            hasher.update(u.cache_write.to_le_bytes());
            hasher.update(u.output.to_le_bytes());
            hasher.update(u.reasoning.to_le_bytes());
            hasher.update(u.cost_usd.to_bits().to_le_bytes());
        }
        if let Some(m) = &self.memory_snapshot {
            hasher.update(b"mem:");
            hasher.update(m.sha256.as_bytes());
        }
        if let Some(d) = &self.dream_snapshot {
            hasher.update(b"dream:");
            hasher.update(d.sha256.as_bytes());
        }
        format!("{:x}", hasher.finalize())
    }
}

/// Export all user-owned `session-metadata.sqlite` project overrides, tags, and tombstones
/// from ONE consistent read transaction snapshot.
pub fn export_session_meta(paths: &Paths) -> Result<SessionMetaBundle> {
    export_session_meta_for_machine(paths, "")
}

/// Export local `session-metadata.sqlite` assignments stamped with the originating `machine_id`
/// so remote stores and replicas preserve per-machine ownership without colliding across machines.
pub fn export_session_meta_for_machine(
    paths: &Paths,
    machine_id: &str,
) -> Result<SessionMetaBundle> {
    let db_path = session_meta_path(&paths.state);
    if !db_path.exists() {
        return Ok(SessionMetaBundle::default());
    }
    let mut conn = Connection::open_with_flags(
        &db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let tx = conn.transaction()?;

    let mut projects = Vec::new();
    if let Ok(mut stmt) = tx.prepare(
        "SELECT source, session_id, project, updated_at
         FROM session_projects
         WHERE machine = ?1
         ORDER BY source, session_id",
    ) {
        let rows = stmt.query_map(params![LOCAL_MACHINE_ID], |row| {
            Ok(SyncedProjectOverride {
                machine_id: machine_id.to_string(),
                source: row.get(0)?,
                session_id: row.get(1)?,
                project: row.get(2)?,
                updated_at: row.get(3)?,
                deleted: false,
            })
        })?;
        for r in rows {
            projects.push(r?);
        }
    }

    let mut tags = Vec::new();
    if let Ok(mut stmt) = tx.prepare(
        "SELECT source, session_id, tag, created_at
         FROM session_tags
         WHERE machine = ?1
         ORDER BY source, session_id, tag",
    ) {
        let rows = stmt.query_map(params![LOCAL_MACHINE_ID], |row| {
            Ok(SyncedSessionTag {
                machine_id: machine_id.to_string(),
                source: row.get(0)?,
                session_id: row.get(1)?,
                tag: row.get(2)?,
                created_at: row.get(3)?,
                deleted: false,
            })
        })?;
        for r in rows {
            tags.push(r?);
        }
    }

    // Export persisted deletion tombstones (`clear_project` / `remove_tags`) so deletions sync!
    if let Ok(mut stmt) = tx.prepare(
        "SELECT kind, source, session_id, tag, deleted_at
         FROM session_meta_tombstones
         WHERE machine = ?1
         ORDER BY kind, source, session_id, tag",
    ) {
        let rows = stmt.query_map(params![LOCAL_MACHINE_ID], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?;
        for r in rows {
            let (kind, source, session_id, tag, deleted_at) = r?;
            if kind == "project" {
                projects.push(SyncedProjectOverride {
                    machine_id: machine_id.to_string(),
                    source,
                    session_id,
                    project: String::new(),
                    updated_at: deleted_at,
                    deleted: true,
                });
            } else if kind == "tag" {
                tags.push(SyncedSessionTag {
                    machine_id: machine_id.to_string(),
                    source,
                    session_id,
                    tag,
                    created_at: deleted_at,
                    deleted: true,
                });
            }
        }
    }

    tx.commit()?;
    Ok(SessionMetaBundle { projects, tags })
}

/// Merge remote `session_projects` (LWW by `updated_at`) and `session_tags` (CRDT with
/// deletion tombstones) directly into local `state/session-metadata.sqlite`, preserving each
/// entry's originating `machine_id` so assignments from different machines never collide or
/// overwrite `LOCAL_MACHINE_ID`.
/// Returns `(projects_merged, tags_merged)`.
pub fn merge_session_meta(paths: &Paths, bundle: &SessionMetaBundle) -> Result<(usize, usize)> {
    if bundle.is_empty() {
        return Ok((0, 0));
    }
    // Ensure schema exists using Memex's canonical store initializer.
    let _init = SessionMetaStore::open(&paths.state)?;
    drop(_init);

    let mut conn = Connection::open(session_meta_path(&paths.state))?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    let tx = conn.transaction()?;
    let mut projects_merged = 0usize;
    let mut tags_merged = 0usize;

    for p in &bundle.projects {
        let machine_key = if p.machine_id.trim().is_empty() {
            LOCAL_MACHINE_ID
        } else {
            p.machine_id.trim()
        };
        if p.deleted {
            let deleted = tx.execute(
                "DELETE FROM session_projects
                 WHERE machine = ?1 AND source = ?2 AND session_id = ?3 AND updated_at <= ?4",
                params![machine_key, p.source, p.session_id, p.updated_at],
            )?;
            let still_live: bool = tx
                .query_row(
                    "SELECT 1 FROM session_projects
                     WHERE machine = ?1 AND source = ?2 AND session_id = ?3",
                    params![machine_key, p.source, p.session_id],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
            if !still_live {
                tx.execute(
                    "INSERT INTO session_meta_tombstones(machine, kind, source, session_id, tag, deleted_at)
                     VALUES(?1, 'project', ?2, ?3, '', ?4)
                     ON CONFLICT(machine, kind, source, session_id, tag) DO UPDATE SET
                        deleted_at = MAX(session_meta_tombstones.deleted_at, excluded.deleted_at)",
                    params![machine_key, p.source, p.session_id, p.updated_at],
                )?;
            }
            projects_merged += deleted;
        } else {
            let tomb_ts: Option<i64> = tx
                .query_row(
                    "SELECT deleted_at FROM session_meta_tombstones
                     WHERE machine = ?1 AND kind = 'project' AND source = ?2 AND session_id = ?3 AND tag = ''",
                    params![machine_key, p.source, p.session_id],
                    |row| row.get(0),
                )
                .optional()?;
            if tomb_ts.is_some_and(|dt| dt >= p.updated_at) {
                continue;
            }
            if tomb_ts.is_some() {
                tx.execute(
                    "DELETE FROM session_meta_tombstones
                     WHERE machine = ?1 AND kind = 'project' AND source = ?2 AND session_id = ?3 AND tag = ''",
                    params![machine_key, p.source, p.session_id],
                )?;
            }
            let changed = tx.execute(
                "INSERT INTO session_projects(machine, source, session_id, project, updated_at)
                 VALUES(?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(machine, source, session_id) DO UPDATE SET
                    project = excluded.project,
                    updated_at = excluded.updated_at
                 WHERE excluded.updated_at > session_projects.updated_at
                    OR (excluded.updated_at = session_projects.updated_at
                        AND excluded.project > session_projects.project)",
                params![machine_key, p.source, p.session_id, p.project, p.updated_at],
            )?;
            projects_merged += changed;
        }
    }

    for t in &bundle.tags {
        let machine_key = if t.machine_id.trim().is_empty() {
            LOCAL_MACHINE_ID
        } else {
            t.machine_id.trim()
        };
        if t.deleted {
            let deleted = tx.execute(
                "DELETE FROM session_tags
                 WHERE machine = ?1 AND source = ?2 AND session_id = ?3 AND tag = ?4 AND created_at <= ?5",
                params![machine_key, t.source, t.session_id, t.tag, t.created_at],
            )?;
            let still_live: bool = tx
                .query_row(
                    "SELECT 1 FROM session_tags
                     WHERE machine = ?1 AND source = ?2 AND session_id = ?3 AND tag = ?4",
                    params![machine_key, t.source, t.session_id, t.tag],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
            if !still_live {
                tx.execute(
                    "INSERT INTO session_meta_tombstones(machine, kind, source, session_id, tag, deleted_at)
                     VALUES(?1, 'tag', ?2, ?3, ?4, ?5)
                     ON CONFLICT(machine, kind, source, session_id, tag) DO UPDATE SET
                        deleted_at = MAX(session_meta_tombstones.deleted_at, excluded.deleted_at)",
                    params![machine_key, t.source, t.session_id, t.tag, t.created_at],
                )?;
            }
            tags_merged += deleted;
        } else {
            let tomb_ts: Option<i64> = tx
                .query_row(
                    "SELECT deleted_at FROM session_meta_tombstones
                     WHERE machine = ?1 AND kind = 'tag' AND source = ?2 AND session_id = ?3 AND tag = ?4",
                    params![machine_key, t.source, t.session_id, t.tag],
                    |row| row.get(0),
                )
                .optional()?;
            if tomb_ts.is_some_and(|dt| dt >= t.created_at) {
                continue;
            }
            if tomb_ts.is_some() {
                tx.execute(
                    "DELETE FROM session_meta_tombstones
                     WHERE machine = ?1 AND kind = 'tag' AND source = ?2 AND session_id = ?3 AND tag = ?4",
                    params![machine_key, t.source, t.session_id, t.tag],
                )?;
            }
            let changed = tx.execute(
                "INSERT INTO session_tags(machine, source, session_id, tag, created_at)
                 VALUES(?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(machine, source, session_id, tag) DO UPDATE SET
                    created_at = excluded.created_at
                 WHERE excluded.created_at > session_tags.created_at",
                params![machine_key, t.source, t.session_id, t.tag, t.created_at],
            )?;
            tags_merged += changed;
        }
    }
    tx.commit()?;

    Ok((projects_merged, tags_merged))
}

fn usage_cache_path(paths: &Paths) -> PathBuf {
    paths.state.join("usage-cache.sqlite3")
}

/// Export compact per-session/model token & USD cost rollups from `usage-cache.sqlite3` when present.
pub fn export_usage_rollups(paths: &Paths) -> Result<Vec<UsageRollupRow>> {
    let db_path = usage_cache_path(paths);
    if !db_path.exists() {
        return Ok(Vec::new());
    }
    let conn = Connection::open_with_flags(
        &db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let Ok(mut stmt) = conn.prepare(
        "SELECT source,
                COALESCE(session_id, ''),
                COALESCE(model, ''),
                COALESCE(provider, ''),
                MIN(timestamp_ms),
                MAX(timestamp_ms),
                COUNT(*),
                SUM(raw_input),
                SUM(uncached_input),
                SUM(cache_read),
                SUM(cache_write),
                SUM(output),
                SUM(reasoning),
                SUM(COALESCE(source_cost_usd, 0.0))
         FROM usage_facts
         GROUP BY source, COALESCE(session_id, ''), COALESCE(model, ''), COALESCE(provider, '')
         ORDER BY source, COALESCE(session_id, ''), COALESCE(model, '')",
    ) else {
        return Ok(Vec::new());
    };
    let rows = stmt.query_map([], |row| {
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
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

/// Export the durable agent memory snapshot (`<root>/memory/documents.json`, with legacy
/// fallback to `<root>/memory/snapshot.json`) if present.
pub fn export_memory_snapshot(paths: &Paths) -> Option<SyncedArtifact> {
    let primary = paths.root.join("memory").join("documents.json");
    let fallback = paths.root.join("memory").join("snapshot.json");
    let path = if primary.is_file() {
        primary
    } else if fallback.is_file() {
        fallback
    } else {
        return None;
    };
    let raw = fs::read(&path).ok()?;
    let json = String::from_utf8(raw).ok()?;
    let sha256 = super::sha256_hex(json.as_bytes());
    let updated_ms = fs::metadata(&path)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or_else(super::now_ms);
    Some(SyncedArtifact {
        sha256,
        updated_ms,
        json,
    })
}

/// Export the current durable dream generation (`<root>/dreams/generations/<CURRENT>/dreams.json`) if present.
pub fn export_dream_snapshot(paths: &Paths) -> Option<SyncedArtifact> {
    let store = DreamStore::new(paths);
    let current = store.current().ok()??;
    let json = serde_json::to_string(&current).ok()?;
    let sha256 = super::sha256_hex(json.as_bytes());
    Some(SyncedArtifact {
        sha256,
        updated_ms: super::now_ms(),
        json,
    })
}

/// Collect all local Memex SQLite metadata + memories + dreams for sync, stamping user
/// session assignments with `machine_id` so multi-machine assignments stay isolated.
pub fn collect_local_metadata(paths: &Paths, machine_id: &str) -> Result<MetadataSyncPayload> {
    Ok(MetadataSyncPayload {
        session_meta: export_session_meta_for_machine(paths, machine_id)?,
        usage_rollups: export_usage_rollups(paths)?,
        memory_snapshot: export_memory_snapshot(paths),
        dream_snapshot: export_dream_snapshot(paths),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SourceKind;

    #[test]
    fn session_meta_lww_merge_preserves_newer_projects_and_unions_tags() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(dir.path().to_path_buf())).unwrap();
        paths.ensure_dirs().unwrap();

        let store = SessionMetaStore::open(&paths.state).unwrap();
        store
            .set_project(SourceKind::Claude, "s1", "local-proj")
            .unwrap();
        store
            .add_tags(SourceKind::Claude, "s1", &["local-tag".to_string()])
            .unwrap();
        drop(store);

        let exported = export_session_meta(&paths).unwrap();
        assert_eq!(exported.projects.len(), 1);
        let local_ts = exported.projects[0].updated_at;

        // Stale remote project override (older timestamp) must NOT overwrite local-proj;
        // newer remote override for s2 + new remote tags must merge cleanly.
        let remote = SessionMetaBundle {
            projects: vec![
                SyncedProjectOverride {
                    machine_id: String::new(),
                    source: "claude".into(),
                    session_id: "s1".into(),
                    project: "stale-remote-proj".into(),
                    updated_at: local_ts - 10_000,
                    deleted: false,
                },
                SyncedProjectOverride {
                    machine_id: String::new(),
                    source: "claude".into(),
                    session_id: "s2".into(),
                    project: "remote-proj".into(),
                    updated_at: local_ts + 5_000,
                    deleted: false,
                },
            ],
            tags: vec![
                SyncedSessionTag {
                    machine_id: String::new(),
                    source: "claude".into(),
                    session_id: "s1".into(),
                    tag: "remote-tag".into(),
                    created_at: local_ts,
                    deleted: false,
                },
                SyncedSessionTag {
                    machine_id: String::new(),
                    source: "claude".into(),
                    session_id: "s1".into(),
                    tag: "local-tag".into(),
                    created_at: local_ts,
                    deleted: false,
                },
            ],
        };
        let (p_merged, t_merged) = merge_session_meta(&paths, &remote).unwrap();
        assert_eq!(p_merged, 1);
        assert_eq!(t_merged, 1);

        let store = SessionMetaStore::open(&paths.state).unwrap();
        let s1 = store.own_assignment(SourceKind::Claude, "s1").unwrap();
        assert_eq!(s1.project.as_deref(), Some("local-proj"));
        assert_eq!(s1.tags, vec!["local-tag", "remote-tag"]);
        let s2 = store.own_assignment(SourceKind::Claude, "s2").unwrap();
        assert_eq!(s2.project.as_deref(), Some("remote-proj"));

        // Newer remote project override DOES win over local-proj.
        let newer = SessionMetaBundle {
            projects: vec![SyncedProjectOverride {
                machine_id: String::new(),
                source: "claude".into(),
                session_id: "s1".into(),
                project: "newer-remote-proj".into(),
                updated_at: local_ts + 60_000,
                deleted: false,
            }],
            tags: Vec::new(),
        };
        let (p2, _) = merge_session_meta(&paths, &newer).unwrap();
        assert_eq!(p2, 1);
        let s1_after = store.own_assignment(SourceKind::Claude, "s1").unwrap();
        assert_eq!(s1_after.project.as_deref(), Some("newer-remote-proj"));

        // Explicit deletion tombstone removes the project override cleanly.
        let tomb = SessionMetaBundle {
            projects: vec![SyncedProjectOverride {
                machine_id: String::new(),
                source: "claude".into(),
                session_id: "s1".into(),
                project: String::new(),
                updated_at: local_ts + 70_000,
                deleted: true,
            }],
            tags: Vec::new(),
        };
        let (p3, _) = merge_session_meta(&paths, &tomb).unwrap();
        assert_eq!(p3, 1);
        let s1_deleted = store.own_assignment(SourceKind::Claude, "s1").unwrap();
        assert_eq!(s1_deleted.project, None);
    }
}
