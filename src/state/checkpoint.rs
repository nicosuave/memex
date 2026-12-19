use super::{FileState, IngestState, OpencodeDatabaseState, PendingIngest, ScanCache};
use crate::lease::IngestLease;
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};

/// How `load_files` may read the files table.
///
/// A full-table scan decodes every stored payload, so it must be requested
/// explicitly for batches known to cover a large share of history (for example
/// full-refresh preloads). Targeted batches always use indexed point lookups,
/// no matter how many paths they hold.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum FileLoadScope {
    Targeted,
    Bulk,
}

mod codec;
mod lifecycle;
#[cfg(test)]
mod tests;

#[cfg(test)]
thread_local! {
    static KEY_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

const DATABASE: &str = "checkpoints.sqlite";
const LOCK: &str = ".checkpoints.lock";
const FORMAT_VERSION: i64 = 2;
const INGEST: &str = "ingest.json";
const PENDING: &str = "ingest.pending.json";
const SCAN_CACHE: &str = "scan_cache.json";
const JSON_ARTIFACTS: &[&str] = &[INGEST, PENDING, SCAN_CACHE];
const ACTIVE_ARTIFACTS: &[&str] = &[
    DATABASE,
    "checkpoints.sqlite-wal",
    "checkpoints.sqlite-shm",
    "checkpoints.sqlite-journal",
    INGEST,
    PENDING,
    SCAN_CACHE,
];
const MARKER_PREFIX: &str = "memex-checkpoints:";

#[derive(Debug)]
pub(crate) struct CheckpointHeader {
    pub next_doc_id: u64,
    pub opencode_databases: HashMap<String, OpencodeDatabaseState>,
    pub pending: Option<PendingIngest>,
    pub scan_cache: ScanCache,
}

#[derive(Default)]
pub(crate) enum PendingChange {
    #[default]
    Keep,
    Replace(PendingIngest),
    Clear,
}

#[derive(Default)]
pub(crate) struct CheckpointDelta {
    pub upserts: HashMap<String, FileState>,
    pub deletes: HashSet<String>,
    pub clear_files: bool,
    pub next_doc_id: Option<u64>,
    pub opencode_databases: Option<HashMap<String, OpencodeDatabaseState>>,
    pub pending: PendingChange,
    pub scan_cache: Option<ScanCache>,
    pub directory_stamps: Option<crate::ingest::directories::DirectoryStampUpdate>,
    pub journal_cursor: Option<crate::ingest::journal::JournalCursorUpdate>,
}

pub(crate) struct CheckpointReader {
    backend: Backend,
    state_path: PathBuf,
}

enum Backend {
    Legacy(Value),
    Sqlite {
        connection: Connection,
        version: i64,
        _lease: File,
    },
}

pub(crate) struct CheckpointWriter {
    reader: CheckpointReader,
}

impl CheckpointReader {
    pub(crate) fn open(state_path: &Path) -> Result<Self> {
        lifecycle::open_reader(state_path)
    }

    pub(super) fn is_v2(&self) -> bool {
        matches!(self.backend, Backend::Sqlite { version: 2, .. })
    }

    pub(super) fn validate_sidecar_authority(&self) -> Result<()> {
        lifecycle::validate_sidecar_authority(self)
    }

    pub(crate) fn header(&self) -> Result<CheckpointHeader> {
        if let Backend::Sqlite {
            connection,
            version: 2,
            ..
        } = &self.backend
        {
            let (next_id, databases, pending, cache): (String, String, Option<String>, Option<String>) = connection.query_row(
                "SELECT next_doc_id,opencode_databases,pending_json,CASE WHEN length(CAST(scancache_json AS BLOB)) <= ?1 THEN scancache_json END FROM metadata WHERE singleton=1", [ScanCache::MAX_JSON_BYTES],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
            return Ok(CheckpointHeader {
                next_doc_id: parse_next_id(&next_id)?,
                opencode_databases: serde_json::from_str(&databases)?,
                pending: pending.as_deref().map(serde_json::from_str).transpose()?,
                scan_cache: codec::scan_cache(cache.as_deref()),
            });
        }
        let (next_doc_id, opencode_databases) = match &self.backend {
            Backend::Legacy(value) => {
                let state: IngestState = serde_json::from_value(value.clone())?;
                (state.next_doc_id, state.opencode_databases)
            }
            Backend::Sqlite { connection, .. } => {
                let (next_id, databases): (String, String) = connection.query_row(
                    "SELECT next_doc_id,opencode_databases FROM metadata WHERE singleton=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                (parse_next_id(&next_id)?, serde_json::from_str(&databases)?)
            }
        };
        Ok(CheckpointHeader {
            next_doc_id,
            opencode_databases,
            pending: self
                .export_pending_json()?
                .map(serde_json::from_value)
                .transpose()?,
            scan_cache: self
                .export_scan_cache_json()?
                .and_then(|value| serde_json::from_value(value).ok())
                .unwrap_or_default(),
        })
    }

    pub(crate) fn export_pending_json(&self) -> Result<Option<Value>> {
        let raw = match &self.backend {
            Backend::Sqlite {
                connection,
                version: 2,
                ..
            } => connection
                .query_row(
                    "SELECT pending_json FROM metadata WHERE singleton=1",
                    [],
                    |row| row.get::<_, Option<String>>(0),
                )?
                .map(String::into_bytes),
            _ => lifecycle::read_sidecar(&self.state_path, PENDING)?,
        };
        self.validate_sidecar_authority()?;
        codec::pending_document(raw.as_deref())
    }

    pub(crate) fn export_scan_cache_json(&self) -> Result<Option<Value>> {
        let raw = match &self.backend {
            Backend::Sqlite {
                connection,
                version: 2,
                ..
            } => connection
                .query_row(
                    "SELECT CASE WHEN length(CAST(scancache_json AS BLOB)) <= ?1 THEN scancache_json END FROM metadata WHERE singleton=1",
                    [ScanCache::MAX_JSON_BYTES],
                    |row| row.get::<_, Option<String>>(0),
                )?
                .map(String::into_bytes),
            _ => lifecycle::read_sidecar(&self.state_path, SCAN_CACHE)?,
        };
        self.validate_sidecar_authority()?;
        Ok(codec::scan_cache_document(raw.as_deref()))
    }

    pub(crate) fn load_files(
        &self,
        paths: &[String],
        scope: FileLoadScope,
    ) -> Result<HashMap<String, Option<FileState>>> {
        crate::profiling::span!("state.checkpoint.load_files");
        let mut result = HashMap::with_capacity(paths.len());
        match &self.backend {
            Backend::Legacy(value) => {
                for path in paths {
                    let file = value["files"]
                        .get(path)
                        .cloned()
                        .map(serde_json::from_value)
                        .transpose()?;
                    result.insert(path.clone(), file);
                }
            }
            Backend::Sqlite { connection, .. } => {
                let transaction = connection.unchecked_transaction()?;
                if scope == FileLoadScope::Bulk {
                    let wanted = paths.iter().map(String::as_str).collect::<HashSet<_>>();
                    let mut statement =
                        transaction.prepare_cached("SELECT path, payload FROM files")?;
                    let mut rows = statement.query([])?;
                    while let Some(row) = rows.next()? {
                        let path: String = row.get(0)?;
                        if !wanted.contains(path.as_str()) {
                            continue;
                        }
                        let payload: String = row.get(1)?;
                        crate::profiling::count!("state.checkpoint.rows_decoded", 1);
                        result.insert(path, Some(serde_json::from_str(&payload)?));
                    }
                    for path in paths {
                        result.entry(path.clone()).or_insert(None);
                    }
                } else {
                    let mut statement =
                        transaction.prepare_cached("SELECT payload FROM files WHERE path=?1")?;
                    for path in paths {
                        let payload: Option<String> =
                            statement.query_row([path], |row| row.get(0)).optional()?;
                        crate::profiling::count!(
                            "state.checkpoint.rows_decoded",
                            usize::from(payload.is_some())
                        );
                        let file = payload
                            .map(|json| serde_json::from_str(&json))
                            .transpose()?;
                        result.insert(path.clone(), file);
                    }
                }
                transaction.commit()?;
            }
        }
        Ok(result)
    }

    pub(crate) fn contains_file(&self, path: &str) -> Result<bool> {
        match &self.backend {
            Backend::Legacy(value) => Ok(value["files"].get(path).is_some()),
            Backend::Sqlite { connection, .. } => Ok(connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM files WHERE path=?1)",
                [path],
                |row| row.get(0),
            )?),
        }
    }

    pub(crate) fn load_directory_stamps(
        &self,
        fingerprint: &str,
    ) -> Result<HashMap<PathBuf, crate::ingest::directories::DirectoryStamp>> {
        crate::profiling::span!("state.checkpoint.load_directories");
        let Backend::Sqlite { connection, .. } = &self.backend else {
            return Ok(HashMap::new());
        };
        let present: i64 = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='directories')",
            [],
            |row| row.get(0),
        )?;
        if present == 0 {
            return Ok(HashMap::new());
        }
        let mut statement = connection.prepare_cached(
            "SELECT path, device, inode, mtime_secs, mtime_nanos, ctime_secs, ctime_nanos FROM directories WHERE fingerprint=?1",
        )?;
        let rows = statement.query_map([fingerprint], |row| {
            Ok((
                PathBuf::from(row.get::<_, String>(0)?),
                crate::ingest::directories::DirectoryStamp {
                    device: row.get::<_, i64>(1)? as u64,
                    inode: row.get::<_, i64>(2)? as u64,
                    mtime_secs: row.get(3)?,
                    mtime_nanos: row.get(4)?,
                    ctime_secs: row.get(5)?,
                    ctime_nanos: row.get(6)?,
                },
            ))
        })?;
        rows.collect::<rusqlite::Result<HashMap<_, _>>>()
            .context("read directory stamps")
    }

    pub(crate) fn load_journal_cursor(
        &self,
        fingerprint: &str,
    ) -> Result<Option<crate::ingest::journal::JournalCursor>> {
        let Backend::Sqlite { connection, .. } = &self.backend else {
            return Ok(None);
        };
        let present: i64 = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='journal')",
            [],
            |row| row.get(0),
        )?;
        if present == 0 {
            return Ok(None);
        }
        let mut statement = connection
            .prepare_cached("SELECT device_uuid, event_id FROM journal WHERE fingerprint=?1")?;
        statement
            .query_row([fingerprint], |row| {
                Ok(crate::ingest::journal::JournalCursor {
                    device_uuid: row.get(0)?,
                    event_id: row.get::<_, i64>(1)? as u64,
                })
            })
            .optional()
            .context("read journal cursor")
    }

    pub(crate) fn file_keys(&self) -> Result<Vec<String>> {
        #[cfg(test)]
        KEY_SCANS.set(KEY_SCANS.get() + 1);
        crate::profiling::count!("state.checkpoint.key_scans", 1);
        match &self.backend {
            Backend::Legacy(value) => Ok(value["files"]
                .as_object()
                .context("invalid legacy files")?
                .keys()
                .cloned()
                .collect()),
            Backend::Sqlite { connection, .. } => {
                let mut statement = connection.prepare("SELECT path FROM files")?;
                Ok(statement
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()?)
            }
        }
    }

    /// Read indexed Bob ownership entries. Legacy inventory is collected during the
    /// existing `sqlite_backed_paths` pass, without adding another history traversal.
    pub(crate) fn bob_database_paths(&self) -> Result<HashSet<String>> {
        match &self.backend {
            Backend::Legacy(_) => Ok(HashSet::new()),
            Backend::Sqlite { connection, .. } => {
                // Older checkpoints acquire the index on the next writer open. Configured
                // roots seed the watcher until discovery backfills ownership metadata.
                let indexed: bool = connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='files_bob_database')",
                    [], |row| row.get(0),
                )?;
                if !indexed {
                    return Ok(HashSet::new());
                }
                let mut statement = connection.prepare(
                    "SELECT DISTINCT json_extract(payload, '$.identity.bob_database')
                     FROM files INDEXED BY files_bob_database
                     WHERE json_extract(payload, '$.identity.bob_database') IS NOT NULL",
                )?;
                Ok(statement
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()?)
            }
        }
    }

    /// Read indexed ZCode ownership entries. Legacy inventory is collected during the
    /// existing `sqlite_backed_paths` pass, without adding another history traversal.
    pub(crate) fn zcode_database_paths(&self) -> Result<HashSet<String>> {
        match &self.backend {
            Backend::Legacy(_) => Ok(HashSet::new()),
            Backend::Sqlite { connection, .. } => {
                // Older checkpoints acquire the index on the next writer open. Configured
                // roots seed the watcher until discovery backfills ownership metadata.
                let indexed: bool = connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='files_zcode_database')",
                    [], |row| row.get(0),
                )?;
                if !indexed {
                    return Ok(HashSet::new());
                }
                let mut statement = connection.prepare(
                    "SELECT DISTINCT json_extract(payload, '$.identity.zcode_database')
                     FROM files INDEXED BY files_zcode_database
                     WHERE json_extract(payload, '$.identity.zcode_database') IS NOT NULL",
                )?;
                Ok(statement
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()?)
            }
        }
    }

    /// Read indexed KiloCode ownership entries, like the ZCode inventory above.
    pub(crate) fn kilocode_database_paths(&self) -> Result<HashSet<String>> {
        match &self.backend {
            Backend::Legacy(_) => Ok(HashSet::new()),
            Backend::Sqlite { connection, .. } => {
                let indexed: bool = connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='files_kilocode_database')",
                    [], |row| row.get(0),
                )?;
                if !indexed {
                    return Ok(HashSet::new());
                }
                let mut statement = connection.prepare(
                    "SELECT DISTINCT json_extract(payload, '$.identity.kilocode_database')
                     FROM files INDEXED BY files_kilocode_database
                     WHERE json_extract(payload, '$.identity.kilocode_database') IS NOT NULL",
                )?;
                Ok(statement
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()?)
            }
        }
    }

    /// Read indexed goose ownership entries, like the KiloCode inventory above.
    pub(crate) fn goose_database_paths(&self) -> Result<HashSet<String>> {
        match &self.backend {
            Backend::Legacy(_) => Ok(HashSet::new()),
            Backend::Sqlite { connection, .. } => {
                let indexed: bool = connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='files_goose_database')",
                    [], |row| row.get(0),
                )?;
                if !indexed {
                    return Ok(HashSet::new());
                }
                let mut statement = connection.prepare(
                    "SELECT DISTINCT json_extract(payload, '$.identity.goose_database')
                     FROM files INDEXED BY files_goose_database
                     WHERE json_extract(payload, '$.identity.goose_database') IS NOT NULL",
                )?;
                Ok(statement
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()?)
            }
        }
    }

    pub(crate) fn has_files_excluding(&self, excluded: &HashSet<String>) -> Result<bool> {
        crate::profiling::count!("state.checkpoint.key_scans", 1);
        match &self.backend {
            Backend::Legacy(value) => Ok(value["files"]
                .as_object()
                .context("invalid legacy files")?
                .keys()
                .any(|path| !excluded.contains(path))),
            Backend::Sqlite { connection, .. } => {
                let mut statement = connection.prepare("SELECT path FROM files")?;
                let mut rows = statement.query([])?;
                while let Some(row) = rows.next()? {
                    let path: String = row.get(0)?;
                    if !excluded.contains(&path) {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
    }

    pub(crate) fn hot_files_since(&self, since: i64) -> Result<HashMap<String, FileState>> {
        match &self.backend {
            Backend::Legacy(value) => {
                let state: IngestState = serde_json::from_value(value.clone())?;
                Ok(state
                    .files
                    .into_iter()
                    .filter(|(_, file)| file.mtime >= since)
                    .collect())
            }
            Backend::Sqlite { connection, .. } => {
                let mut statement =
                    connection.prepare("SELECT path, payload FROM files WHERE mtime >= ?1")?;
                decode_rows(&mut statement, [since])
            }
        }
    }

    /// Paths whose source is a SQLite store. Their main file's mtime can stay cold for a
    /// whole session because commits live in the write-ahead log, so they are watched
    /// through the log rather than stat-compared with ordinary transcripts.
    pub(crate) fn sqlite_backed_paths(&self) -> Result<Vec<String>> {
        match &self.backend {
            Backend::Legacy(value) => {
                let state: IngestState = serde_json::from_value(value.clone())?;
                Ok(state
                    .files
                    .into_iter()
                    .filter_map(|(path, file)| {
                        if file.identity.sqlite_wal.is_some() {
                            Some(path)
                        } else {
                            file.identity
                                .zcode_database
                                .or(file.identity.kilocode_database)
                                .or(file.identity.bob_database)
                                .or_else(|| {
                                    crate::sources::bob::split_virtual_path(Path::new(&path)).map(
                                        |(database, _)| database.to_string_lossy().into_owned(),
                                    )
                                })
                        }
                    })
                    .collect())
            }
            Backend::Sqlite { connection, .. } => {
                let mut statement = connection.prepare(
                    "SELECT path FROM files WHERE json_extract(payload, '$.identity.sqlite_wal') IS NOT NULL",
                )?;
                let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
                Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
            }
        }
    }

    pub(crate) fn snapshot(&self) -> Result<IngestState> {
        Ok(serde_json::from_value(self.export_json()?)?)
    }

    pub(crate) fn export_json(&self) -> Result<Value> {
        match &self.backend {
            Backend::Legacy(value) => Ok(value.clone()),
            Backend::Sqlite { connection, .. } => {
                let transaction = connection.unchecked_transaction()?;
                let (next_id, databases, extras): (String, String, String) = transaction.query_row(
                    "SELECT next_doc_id, opencode_databases, legacy_extras FROM metadata WHERE singleton=1", [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                let mut object: Map<String, Value> = serde_json::from_str(&extras)?;
                object.insert("next_doc_id".into(), Value::from(parse_next_id(&next_id)?));
                object.insert(
                    "opencode_databases".into(),
                    serde_json::from_str(&databases)?,
                );
                let mut files = Map::new();
                {
                    let mut statement = transaction.prepare("SELECT path, payload FROM files")?;
                    let mut rows = statement.query([])?;
                    while let Some(row) = rows.next()? {
                        let path: String = row.get(0)?;
                        let payload: String = row.get(1)?;
                        crate::profiling::count!("state.checkpoint.rows_decoded", 1);
                        files.insert(path, serde_json::from_str(&payload)?);
                    }
                }
                object.insert("files".into(), Value::Object(files));
                transaction.commit()?;
                Ok(Value::Object(object))
            }
        }
    }
}

impl CheckpointWriter {
    pub(crate) fn open(
        state_path: &Path,
        lease: &IngestLease,
        allow_initialize: bool,
    ) -> Result<Self> {
        lifecycle::open_writer(
            state_path,
            lease,
            allow_initialize,
            lifecycle::MigrationFailure::None,
        )
    }

    pub(crate) fn reader(&self) -> &CheckpointReader {
        &self.reader
    }

    pub(crate) fn commit_intent(&mut self, pending: &PendingIngest) -> Result<()> {
        crate::profiling::span!("state.checkpoint.commit_intent");
        let Backend::Sqlite { connection, .. } = &mut self.reader.backend else {
            bail!("checkpoint writer is not SQLite");
        };
        let transaction = connection.transaction()?;
        replace_pending(&transaction, &PendingChange::Replace(pending.clone()))?;
        transaction.commit()?;
        crate::profiling::count!("state.checkpoint.early_intent_writes", 1);
        Ok(())
    }

    pub(crate) fn commit_delta(&mut self, delta: &CheckpointDelta) -> Result<bool> {
        crate::profiling::span!("state.checkpoint.commit_delta");
        if delta.upserts.is_empty()
            && delta.deletes.is_empty()
            && !delta.clear_files
            && delta.next_doc_id.is_none()
            && delta.opencode_databases.is_none()
            && matches!(delta.pending, PendingChange::Keep)
            && delta.scan_cache.is_none()
            && delta
                .directory_stamps
                .as_ref()
                .is_none_or(|stamps| stamps.upserts.is_empty() && stamps.deletes.is_empty())
            && delta.journal_cursor.is_none()
        {
            return Ok(false);
        }
        let Backend::Sqlite { connection, .. } = &mut self.reader.backend else {
            bail!("checkpoint writer is not SQLite");
        };
        let transaction = connection.transaction()?;
        if delta.clear_files {
            transaction.execute("DELETE FROM files", [])?;
        }
        {
            let mut delete = transaction.prepare_cached("DELETE FROM files WHERE path=?1")?;
            for path in &delta.deletes {
                delete.execute([path])?;
            }
            let mut previous =
                transaction.prepare_cached("SELECT payload FROM files WHERE path=?1")?;
            let mut upsert = transaction.prepare_cached("INSERT INTO files(path,payload) VALUES(?1,?2) ON CONFLICT(path) DO UPDATE SET payload=excluded.payload")?;
            for (path, file) in &delta.upserts {
                let old: Option<String> =
                    previous.query_row([path], |row| row.get(0)).optional()?;
                crate::profiling::count!(
                    "state.checkpoint.rows_decoded",
                    usize::from(old.is_some())
                );
                let payload = codec::file_payload(file, old.as_deref())?;
                upsert.execute(params![path, payload])?;
            }
        }
        if let Some(next_id) = delta.next_doc_id {
            transaction.execute(
                "UPDATE metadata SET next_doc_id=?1 WHERE singleton=1",
                [next_id.to_string()],
            )?;
        }
        if let Some(databases) = &delta.opencode_databases {
            let old: String = transaction.query_row(
                "SELECT opencode_databases FROM metadata WHERE singleton=1",
                [],
                |row| row.get(0),
            )?;
            transaction.execute(
                "UPDATE metadata SET opencode_databases=?1 WHERE singleton=1",
                [codec::database_payload(databases, &old)?],
            )?;
        }
        replace_pending(&transaction, &delta.pending)?;
        if let Some(stamps) = &delta.directory_stamps {
            transaction.execute(
                "DELETE FROM directories WHERE fingerprint<>?1",
                [&stamps.fingerprint],
            )?;
            let mut delete = transaction.prepare_cached("DELETE FROM directories WHERE path=?1")?;
            for path in &stamps.deletes {
                delete.execute([path.to_string_lossy().as_ref()])?;
            }
            let mut upsert = transaction.prepare_cached(
                "INSERT INTO directories(path,fingerprint,device,inode,mtime_secs,mtime_nanos,ctime_secs,ctime_nanos) VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(path) DO UPDATE SET fingerprint=excluded.fingerprint, device=excluded.device, inode=excluded.inode, mtime_secs=excluded.mtime_secs, mtime_nanos=excluded.mtime_nanos, ctime_secs=excluded.ctime_secs, ctime_nanos=excluded.ctime_nanos",
            )?;
            for (path, stamp) in &stamps.upserts {
                upsert.execute(params![
                    path.to_string_lossy().as_ref(),
                    stamps.fingerprint,
                    stamp.device as i64,
                    stamp.inode as i64,
                    stamp.mtime_secs,
                    stamp.mtime_nanos,
                    stamp.ctime_secs,
                    stamp.ctime_nanos,
                ])?;
            }
            crate::profiling::count!(
                "state.checkpoint.directories_upserted",
                stamps.upserts.len()
            );
        }
        if let Some(journal) = &delta.journal_cursor {
            transaction.execute("DELETE FROM journal", [])?;
            transaction.execute(
                "INSERT INTO journal(fingerprint,device_uuid,event_id) VALUES(?1,?2,?3)",
                params![
                    journal.fingerprint,
                    journal.cursor.device_uuid,
                    journal.cursor.event_id as i64
                ],
            )?;
        }
        if let Some(cache) = &delta.scan_cache {
            let old: Option<String> = transaction.query_row(
                "SELECT CASE WHEN length(CAST(scancache_json AS BLOB)) <= ?1 THEN scancache_json END FROM metadata WHERE singleton=1",
                [ScanCache::MAX_JSON_BYTES],
                |row| row.get(0),
            )?;
            transaction.execute(
                "UPDATE metadata SET scancache_json=?1 WHERE singleton=1",
                [codec::scan_cache_payload(cache, old.as_deref())?],
            )?;
        }
        transaction.commit()?;
        crate::profiling::count!("state.checkpoint.transactions", 1);
        crate::profiling::count!("state.checkpoint.rows_upserted", delta.upserts.len());
        crate::profiling::count!("state.checkpoint.rows_deleted", delta.deletes.len());
        crate::profiling::count!("state.checkpoint.clear_files", u64::from(delta.clear_files));
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) fn checkpoint(&mut self) -> Result<()> {
        let Backend::Sqlite { connection, .. } = &self.reader.backend else {
            bail!("checkpoint writer is not SQLite");
        };
        lifecycle::checkpoint(connection)
    }

    pub(crate) fn replace_snapshot(&mut self, state: &IngestState) -> Result<()> {
        let keys = self.reader.file_keys()?;
        self.commit_delta(&CheckpointDelta {
            upserts: state.files.clone(),
            deletes: keys
                .into_iter()
                .filter(|path| !state.files.contains_key(path))
                .collect(),
            next_doc_id: Some(state.next_doc_id),
            opencode_databases: Some(state.opencode_databases.clone()),
            ..Default::default()
        })?;
        Ok(())
    }
}

fn replace_pending(connection: &Connection, change: &PendingChange) -> Result<()> {
    let payload = match change {
        PendingChange::Keep => return Ok(()),
        PendingChange::Clear => None,
        PendingChange::Replace(pending) => {
            let old: Option<String> = connection.query_row(
                "SELECT pending_json FROM metadata WHERE singleton=1",
                [],
                |row| row.get(0),
            )?;
            Some(codec::pending_payload(pending, old.as_deref())?)
        }
    };
    connection.execute(
        "UPDATE metadata SET pending_json=?1 WHERE singleton=1",
        [payload],
    )?;
    Ok(())
}

pub(super) fn sidecar_reader(path: &Path) -> Result<Option<CheckpointReader>> {
    let reader = CheckpointReader::open(&path.with_file_name("ingest.json"))?;
    Ok(reader.is_v2().then_some(reader))
}

pub(super) fn save_sidecar(path: &Path, data: Option<&[u8]>) -> Result<()> {
    lifecycle::save_sidecar(path, data)
}

pub(super) fn save_legacy(state: &IngestState, state_path: &Path) -> Result<()> {
    lifecycle::save_legacy(state, state_path)
}

pub(crate) fn reset(
    state_path: &Path,
    lease: &IngestLease,
    remove_derived_data: impl FnOnce() -> Result<()>,
) -> Result<()> {
    lifecycle::reset(state_path, lease, remove_derived_data)
}

pub(crate) fn has_authority(state_path: &Path) -> Result<bool> {
    lifecycle::has_authority(state_path)
}

pub(crate) fn is_checkpoint_artifact_name(name: &OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    ACTIVE_ARTIFACTS.contains(&name)
        || name == LOCK
        || JSON_ARTIFACTS.iter().any(|artifact| {
            let stem = artifact.trim_end_matches(".json");
            name.strip_prefix(&format!("{stem}.legacy-"))
                .and_then(|suffix| suffix.strip_suffix(".json"))
                .is_some_and(|digest| {
                    digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
        })
}

fn parse_next_id(value: &str) -> Result<u64> {
    let id: u64 = value.parse().context("invalid checkpoint next_doc_id")?;
    ensure!(
        id.to_string() == value,
        "noncanonical checkpoint next_doc_id"
    );
    Ok(id)
}

fn decode_rows(
    statement: &mut rusqlite::Statement<'_>,
    parameters: impl rusqlite::Params,
) -> Result<HashMap<String, FileState>> {
    let mut result = HashMap::new();
    let mut rows = statement.query(parameters)?;
    while let Some(row) = rows.next()? {
        let payload: String = row.get(1)?;
        crate::profiling::count!("state.checkpoint.rows_decoded", 1);
        result.insert(row.get(0)?, serde_json::from_str(&payload)?);
    }
    Ok(result)
}
