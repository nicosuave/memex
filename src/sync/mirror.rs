//! A local copy of other machines' session lists and edits, in the databases that this version
//! of Memex already knows how to query.

use super::data::{self, EDITS, SESSIONS, SessionRecord, kind_of};
use super::directory::cached_files;
use super::{Depot, fold, hex};
use crate::analytics::{AnalyticsStore, analytics_path};
use crate::config::Paths;
use crate::session_meta::{SessionEdit, SessionMetaStore, merge_edits, session_meta_path};
use anyhow::{Context, Result};
use memex_depot::{FOLDS, FileSpan};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::time::Duration;
use tantivy::directory::OwnedBytes;

/// Raise this when the tables below change. Copies in another format are deleted.
const FORMAT: &str = "1";

/// One item some machine published.
pub(super) struct Remote {
    pub machine: String,
    /// Whether what it says about other machines' sessions counts.
    pub trusted: bool,
    pub name: String,
    pub digest: String,
    contents: Contents,
}

enum Contents {
    Stored(FileSpan),
    Loaded(Vec<u8>),
}

impl Remote {
    pub fn read(&self, depot: &Depot) -> Result<Vec<u8>> {
        match &self.contents {
            Contents::Stored(span) => depot.client.read(
                &self.machine,
                &span.blob,
                span.offset..span.offset + span.bytes,
            ),
            Contents::Loaded(bytes) => Ok(bytes.clone()),
        }
    }
}

/// Every current item that `wanted` accepts, given its machine, whether that is trusted, and
/// the item's kind.
pub(super) fn items(
    depot: &Depot,
    wanted: impl Fn(&str, bool, &str) -> bool,
) -> Result<Vec<Remote>> {
    let mut items = Vec::new();
    for head in depot.snapshot.heads.iter().filter(|h| h.machine != FOLDS) {
        for (name, span) in &head.data {
            if wanted(&head.machine, head.trusted, kind_of(name)) {
                items.push(Remote {
                    machine: head.machine.clone(),
                    trusted: head.trusted,
                    name: name.clone(),
                    digest: span.digest.clone().unwrap_or_default(),
                    contents: Contents::Stored(span.clone()),
                });
            }
        }
    }
    let archives: Vec<_> = depot
        .folds()
        .filter_map(|fold| Some((fold, fold.archive.as_ref()?)))
        .collect();
    let spans: Vec<_> = archives.iter().map(|(_, span)| (FOLDS, *span)).collect();
    let files = cached_files(&depot.client, &depot.cache, &spans)?;
    for ((fold, _), bytes) in archives.iter().zip(files) {
        let current: BTreeMap<&str, bool> = fold
            .origins
            .iter()
            .filter(|origin| super::view::is_current(&depot.snapshot, origin))
            .map(|origin| (origin.machine.as_str(), origin.trusted))
            .collect();
        for entry in fold::unpack(&bytes)? {
            if let Some(&trusted) = current.get(entry.machine.as_str())
                && wanted(&entry.machine, trusted, kind_of(&entry.name))
            {
                items.push(Remote {
                    machine: entry.machine,
                    trusted,
                    name: entry.name,
                    digest: entry.digest,
                    contents: Contents::Loaded(entry.bytes),
                });
            }
        }
    }
    Ok(items)
}

/// The contents of `items`, in order, kept on disk for the next time.
pub(super) fn read_cached(depot: &Depot, items: &[Remote]) -> Result<Vec<OwnedBytes>> {
    let stored: Vec<_> = items
        .iter()
        .filter_map(|item| match &item.contents {
            Contents::Stored(span) => Some((item.machine.as_str(), span)),
            Contents::Loaded(_) => None,
        })
        .collect();
    let mut stored = cached_files(&depot.client, &depot.cache, &stored)?.into_iter();
    items
        .iter()
        .map(|item| match &item.contents {
            Contents::Stored(_) => stored.next().context("a published item was not read"),
            Contents::Loaded(bytes) => Ok(OwnedBytes::new(bytes.clone())),
        })
        .collect()
}

/// Edits by machines that may edit any session.
pub(super) fn trusted_edits(depot: &Depot) -> Result<Vec<SessionEdit>> {
    let items = items(depot, |_, trusted, kind| trusted && kind == EDITS)?;
    let mut edits = Vec::new();
    for (item, bytes) in items.iter().zip(read_cached(depot, &items)?) {
        edits.extend(data::decode::<SessionEdit>(&item.machine, &bytes)?);
    }
    Ok(edits)
}

/// Bring the copy of `depot`'s machines up to date, and return where it is.
pub(super) fn refresh(depot: &Depot) -> Result<Paths> {
    let name = match &depot.only {
        Some(machine) => format!("only-{machine}"),
        None => "all".into(),
    };
    let mirrors = depot.paths.root.join("sync").join("mirror");
    for entry in std::fs::read_dir(&mirrors).into_iter().flatten().flatten() {
        if entry.file_name() != FORMAT {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
    let mirror = Paths::new(Some(mirrors.join(FORMAT).join(name)))?;
    std::fs::create_dir_all(&mirror.state)?;
    // Creates the tables.
    drop(AnalyticsStore::open(analytics_path(&mirror.state))?);
    copy_sessions(depot, &mirror).context("copy published session lists")?;
    copy_edits(depot, &mirror).context("copy published tags and projects")?;
    Ok(mirror)
}

fn connect(database: PathBuf) -> Result<Connection> {
    let connection = Connection::open(database)?;
    connection.busy_timeout(Duration::from_secs(30))?;
    Ok(connection)
}

/// Let the session table hold the same session of several machines, and say whose each is.
fn name_machines(connection: &mut Connection) -> Result<()> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let done: bool = transaction.query_row(
        "select exists(select 1 from pragma_table_info('sessions') where name = 'machine')",
        [],
        |row| row.get(0),
    )?;
    if done {
        return Ok(());
    }
    let indexes: Vec<String> = transaction
        .prepare(
            "select sql from sqlite_master
             where type = 'index' and tbl_name = 'sessions' and sql is not null",
        )?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    transaction.execute_batch(
        "create table named as
             select *, cast('' as text) as machine, cast(0 as integer) as item
             from sessions limit 0;
         drop table sessions;
         alter table named rename to sessions;
         create index sessions_item on sessions(item);
         create table items (id integer primary key, item text not null unique);",
    )?;
    for index in indexes {
        transaction.execute_batch(&index)?;
    }
    Ok(transaction.commit()?)
}

fn copy_sessions(depot: &Depot, mirror: &Paths) -> Result<()> {
    let mut connection = connect(analytics_path(&mirror.state))?;
    name_machines(&mut connection)?;
    let items = items(depot, |machine, _, kind| {
        depot.selected(machine) && kind == SESSIONS
    })?;
    let wanted: BTreeMap<String, Remote> = items
        .into_iter()
        .map(|item| ([&*item.machine, &item.name, &item.digest].join("\t"), item))
        .collect();
    // Copies to drop, and items to copy.
    let compare = |connection: &Connection| -> Result<(Vec<i64>, Vec<&String>)> {
        let mut statement = connection.prepare("select id, item from items")?;
        let copied = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        let copied: Vec<(i64, String)> = copied.collect::<rusqlite::Result<_>>()?;
        let known: HashSet<&str> = copied.iter().map(|(_, item)| item.as_str()).collect();
        let missing = wanted
            .keys()
            .filter(|item| !known.contains(item.as_str()))
            .collect();
        let gone = copied
            .iter()
            .filter(|(_, item)| !wanted.contains_key(item))
            .map(|(id, _)| *id)
            .collect();
        Ok((gone, missing))
    };
    let (gone, missing) = compare(&connection)?;
    if gone.is_empty() && missing.is_empty() {
        return Ok(());
    }
    // Download before taking the write lock.
    let loaded = std::sync::Mutex::new(BTreeMap::new());
    crate::index::in_parallel(super::client::PARALLEL_REQUESTS, &missing, |item| {
        let remote = &wanted[*item];
        let sessions = data::decode::<SessionRecord>(&remote.machine, &remote.read(depot)?)?;
        let mut loaded = loaded.lock().unwrap_or_else(|error| error.into_inner());
        loaded.insert(item.as_str(), sessions);
        Ok(())
    })?;
    let loaded = loaded
        .into_inner()
        .unwrap_or_else(|error| error.into_inner());
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    // Another process may have copied some of these meanwhile.
    let (gone, missing) = compare(&transaction)?;
    for id in gone {
        transaction.execute("delete from sessions where item = ?1", [id])?;
        transaction.execute("delete from items where id = ?1", [id])?;
    }
    for item in missing {
        // Anything not downloaded is copied by the next refresh.
        if let Some(sessions) = loaded.get(item.as_str()) {
            transaction.execute("insert into items(item) values (?1)", [item])?;
            let id = transaction.last_insert_rowid();
            insert_sessions(&transaction, id, &wanted[item].machine, sessions)?;
        }
    }
    Ok(transaction.commit()?)
}

fn insert_sessions(
    transaction: &Transaction,
    item: i64,
    machine: &str,
    sessions: &[SessionRecord],
) -> Result<()> {
    let mut statement = transaction.prepare(
        "insert into sessions(source, session_id, source_path, project, repo_project, cwd,
             git_root, started_at, last_at, message_count, label, conversation_kind,
             parent_session_id, resolution_status, machine, item)
         values (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, '', ?14, ?15)",
    )?;
    for session in sessions {
        statement.execute(params![
            session.source,
            session.session_id,
            session.path,
            session.project,
            session.repository,
            session.directory,
            session.git_root,
            session.started_at_ms as i64,
            session.last_at_ms as i64,
            session.messages as i64,
            session.title,
            session.kind,
            session.parent_session_id,
            machine,
            item,
        ])?;
    }
    Ok(())
}

/// Merge the edits that apply to the shown machines: any by trusted machines, including this
/// one's own, and those that the others made to sessions that only they have. An untrusted
/// machine could publish a session under the id of another machine's.
fn copy_edits(depot: &Depot, mirror: &Paths) -> Result<()> {
    let own = if session_meta_path(&depot.paths.state).exists() {
        SessionMetaStore::open(&depot.paths.state)?.edits()?
    } else {
        Vec::new()
    };
    let items = items(depot, |machine, trusted, kind| {
        kind == EDITS && (trusted || depot.selected(machine))
    })?;
    let mut sources = Sha256::new();
    sources.update(serde_json::to_vec(&own)?);
    for item in &items {
        let source = (&item.machine, item.trusted, &item.digest);
        sources.update(serde_json::to_vec(&source)?);
    }
    let sources = hex(&sources.finalize());

    // Creates the table.
    drop(SessionMetaStore::open(&mirror.state)?);
    let mut connection = connect(session_meta_path(&mirror.state))?;
    connection.execute_batch("create table if not exists copied (sources text not null)")?;
    let copied: Option<String> = connection
        .query_row("select sources from copied", [], |row| row.get(0))
        .optional()?;
    if copied.as_ref() == Some(&sources) {
        return Ok(());
    }
    let sessions = connect(analytics_path(&mirror.state))?;
    let contents = read_cached(depot, &items)?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch("delete from session_edits; delete from copied;")?;
    merge_edits(&transaction, &own)?;
    for (item, bytes) in items.iter().zip(contents) {
        let mut edits = data::decode::<SessionEdit>(&item.machine, &bytes)?;
        if !item.trusted {
            let ids: HashSet<String> = sessions
                .prepare(
                    "select session_id from sessions where machine = ?1
                     except select session_id from sessions where machine <> ?1",
                )?
                .query_map([&item.machine], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            edits.retain(|edit| ids.contains(&edit.session_id));
        }
        merge_edits(&transaction, &edits)?;
    }
    transaction.execute("insert into copied values (?1)", [sources])?;
    Ok(transaction.commit()?)
}

pub(super) fn session_directory(mirror: &Paths, session_id: &str) -> Result<Option<PathBuf>> {
    let connection = connect(analytics_path(&mirror.state))?;
    let query = "select cwd from sessions where session_id = ?1 and cwd is not null limit 1";
    let directory = connection.query_row(query, [session_id], |row| row.get::<_, String>(0));
    Ok(directory.optional()?.map(PathBuf::from))
}
