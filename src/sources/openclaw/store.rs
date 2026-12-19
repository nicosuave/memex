//! Project each OpenClaw session window onto the same Pi stream as legacy JSONL.
//! Read only transcript tables. The agent database also holds unrelated state.
use super::{DELIVERY_MIRROR_MODEL, cold, split_virtual_path};
use crate::sources::{UsageDependency, UsageParseOutput, pi};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::path::{Path, PathBuf};

const MAX_COMPRESSED_EVENT: usize = 4 * 1024 * 1024;

struct Store<'a> {
    path: &'a Path,
    db: Connection,
    has_active_index: bool,
    has_cold_archives: bool,
    payload_columns: &'static str,
}

impl<'a> Store<'a> {
    fn open(path: &'a Path) -> Result<Self> {
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        db.busy_timeout(std::time::Duration::from_millis(500))?;
        // Pin one read snapshot for the inventory, index state and payloads.
        db.execute_batch("begin")?;
        let columns = db
            .prepare("select * from transcript_events limit 0")?
            .column_names()
            .into_iter()
            .map(str::to_owned)
            .collect::<HashSet<_>>();
        let payload_columns = if columns.contains("event_zstd") {
            "e.event_zstd, e.event_utf8_bytes"
        } else {
            "null, null"
        };
        let has_active_index = cold::table_exists(&db, "session_transcript_active_events")?
            && cold::table_exists(&db, "session_transcript_index_state")?;
        Ok(Self {
            path,
            has_cold_archives: cold::table_exists(&db, "session_transcript_cold_archives")?,
            db,
            has_active_index,
            payload_columns,
        })
    }

    fn windows(&self) -> Result<Vec<String>> {
        let mut stmt = self
            .db
            .prepare("select session_id from session_windows order by session_id")?;
        Ok(stmt
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    fn archived(&self) -> Result<HashSet<String>> {
        if !cold::table_exists(&self.db, "session_transcript_archives")? {
            return Ok(HashSet::new());
        }
        let mut stmt = self
            .db
            .prepare("select distinct session_id from session_transcript_archives")?;
        Ok(stmt
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    fn active_index_current(&self, id: &str) -> Result<bool> {
        if !self.has_active_index {
            return Ok(false);
        }
        Ok(self.db.query_row(
            "select exists(select 1 from session_transcript_index_state
             where session_id=?1 and needs_rebuild=0
               and indexed_seq=(select max(seq) from transcript_events where session_id=?1)
               and active_event_count=(select count(*) from session_transcript_active_events where session_id=?1))",
            [id], |row| row.get(0))?)
    }

    // Keep refreshes proportional to the live store. A sealed archive already
    // has a content digest. Verify its bytes when we actually read it instead
    // of unpacking the entire cold history on every WAL commit.
    fn fingerprint(&self, id: &str) -> Result<(String, u64)> {
        if self.has_cold_archives
            && let Some((digest, size)) = self.db.query_row(
                "select archive_sha256, raw_bytes from session_transcript_cold_archives where session_id=?1",
                [id], |row| Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
            ).optional()? {
            return Ok((format!("cold:{digest}"), size));
        }
        let mut hash = Sha256::new();
        let mut size = 0;
        self.hot_events(id, &mut |event, selected| {
            hash.update([u8::from(selected)]);
            hash.update((event.len() as u64).to_le_bytes());
            hash.update(event);
            size += event.len() as u64 + 1;
            Ok(())
        })?;
        Ok((format!("{:x}", hash.finalize()), size))
    }

    fn project(&self, id: &str) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let mut append = |event: &[u8], selected: bool| -> Result<()> {
            // JSONL requires one line per event. Give the SQLite window's id
            // precedence over stale headers carried over from another session.
            let mut value: Value = serde_json::from_slice(event)?;
            if value["type"] == "session" {
                value["id"] = Value::String(id.to_owned());
            } else if !selected {
                return Ok(());
            } else if bytes.is_empty() {
                serde_json::to_writer(&mut bytes, &json!({"type":"session", "id": id}))?;
                bytes.push(b'\n');
            }
            serde_json::to_writer(&mut bytes, &value)?;
            bytes.push(b'\n');
            Ok(())
        };
        // A cold archive is authoritative even during a partial backfill of
        // the navigation rows. Earlier stores have no rows at all.
        if let Some(window) = cold::load(&self.db, self.path, id)? {
            window.project(append)?;
        } else {
            self.hot_events(id, &mut append)?;
        }
        Ok(bytes)
    }

    fn hot_events(&self, id: &str, emit: &mut impl FnMut(&[u8], bool) -> Result<()>) -> Result<()> {
        // The session header can sit outside the active branch. Never replay
        // an abandoned first message just because it occupies the first row.
        let active = self.active_index_current(id)?;
        let branch = if active {
            "left join session_transcript_active_events a
               on e.session_id=a.session_id and e.seq=a.event_seq
             where e.session_id=?1 and (a.event_seq is not null or
               e.seq=(select min(seq) from transcript_events where session_id=?1))
             order by a.active_position"
        } else {
            "where e.session_id=?1 order by e.seq"
        };
        let selected = if active {
            "a.event_seq is not null"
        } else {
            "1"
        };
        let mut stmt = self.db.prepare_cached(&format!(
            "select e.event_json, {}, {selected} from transcript_events e {branch}",
            self.payload_columns
        ))?;
        let mut rows = stmt.query([id])?;
        while let Some(row) = rows.next()? {
            let selected = row.get(3)?;
            if let Some(text) = row.get_ref(0)?.as_str_or_null()? {
                emit(text.as_bytes(), selected)?;
                continue;
            }
            let size: usize = row.get(2)?;
            let blob = row
                .get_ref(1)?
                .as_blob_or_null()?
                .context("missing OpenClaw event payload")?;
            ensure!(
                (1..=MAX_COMPRESSED_EVENT).contains(&size) && blob.len() <= MAX_COMPRESSED_EVENT,
                "invalid OpenClaw event size"
            );
            let decoded = zstd::bulk::decompress(blob, size)?;
            ensure!(decoded.len() == size, "invalid OpenClaw event length");
            emit(&decoded, selected)?;
        }
        Ok(())
    }
}

pub(crate) fn owned_sessions(path: &Path) -> Result<HashSet<String>> {
    let store = Store::open(path)?;
    let mut ids = store.archived()?;
    ids.extend(store.windows()?);
    Ok(ids)
}

pub(crate) struct Inventory {
    pub archived: HashSet<String>,
    pub sessions: Vec<Session>,
}

pub(crate) struct Session {
    pub id: String,
    pub fingerprint: Option<(String, u64)>,
}

pub(crate) fn inventory(path: &Path) -> Result<Inventory> {
    let store = Store::open(path)?;
    let archived = store.archived()?;
    let sessions = store
        .windows()?
        .into_iter()
        .map(|id| {
            // A malformed frame must not retire this window
            // or prevent indexing other conversations in the same database.
            let fingerprint = store.fingerprint(&id).ok();
            Session { id, fingerprint }
        })
        .collect();
    Ok(Inventory { archived, sessions })
}

pub(super) fn read_session(path: &Path, id: &str) -> Result<Vec<u8>> {
    let store = Store::open(path)?;
    store.db.query_row(
        "select 1 from session_windows where session_id=?1",
        [id],
        |_| Ok(()),
    )?;
    store.project(id)
}

pub(crate) fn session_cwd(path: &Path) -> Option<String> {
    let (database, id) = split_virtual_path(path)?;
    let bytes = read_session(&database, &id).ok()?;
    let header: Value = serde_json::from_slice(bytes.split(|b| *b == b'\n').next()?).ok()?;
    Some(header["cwd"].as_str()?.to_owned())
}

pub(super) fn usage(path: &Path) -> Result<UsageParseOutput> {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let mut deps = vec![UsageDependency::from_path_or_absent(&PathBuf::from(wal))];
    let store = Store::open(path)?;
    let mut events = Vec::new();
    let mut skipped_sessions = 0;
    for id in store.windows()? {
        let projection = cold::dependencies(&store.db, path, &id).and_then(|files| {
            deps.extend(
                files
                    .iter()
                    .map(|file| UsageDependency::from_path_or_absent(file)),
            );
            store.project(&id)
        });
        let Ok(bytes) = projection else {
            skipped_sessions += 1;
            continue;
        };
        let mut session_events =
            pi::parse_usage_bytes_for(path, &bytes, "openclaw", &[DELIVERY_MIRROR_MODEL])?;
        for event in &mut session_events {
            if let Some(record) = &mut event.source_record_id {
                *record = format!("{id}:{record}");
            }
        }
        events.extend(session_events);
    }
    Ok(UsageParseOutput {
        events,
        skipped_sessions,
        cacheable: deps.iter().all(UsageDependency::is_current),
        deps,
    })
}
