//! A local copy of other machines' session lists and edits, in a database that this version
//! of Memex already knows how to query.

use super::client::{DepotClient, PARALLEL_REQUESTS};
use super::data::{self, EDITS, SESSIONS, SessionRecord, kind_of};
use super::directory::cached_files;
use super::{Depot, Shown, fold, hex};
use crate::analytics::{AnalyticsStore, analytics_path};
use crate::config::Paths;
use crate::session_meta::{SessionEdit, SessionMetaStore, merge_edits, session_meta_path};
use anyhow::{Context, Result, bail};
use memex_depot::{FOLDS, FileSpan};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;
use tantivy::directory::OwnedBytes;

/// Raise this when the tables below change, or what is read from published items. Copies in
/// another format are deleted.
const FORMAT: &str = "2";
/// How often to start over when other processes change the copy at the same time.
const COPY_ATTEMPTS: usize = 3;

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
    pub fn read(&self, client: &DepotClient) -> Result<Vec<u8>> {
        match &self.contents {
            Contents::Stored(span) => client.read(
                &self.machine,
                &span.blob,
                span.offset..span.offset + span.bytes,
            ),
            Contents::Loaded(bytes) => Ok(bytes.clone()),
        }
    }

    /// At most the first `bytes` of the contents.
    pub fn read_start(&self, client: &DepotClient, bytes: u64) -> Result<Vec<u8>> {
        match &self.contents {
            Contents::Stored(span) => client.read(
                &self.machine,
                &span.blob,
                span.offset..span.offset + span.bytes.min(bytes),
            ),
            Contents::Loaded(contents) => {
                Ok(contents[..contents.len().min(bytes as usize)].to_vec())
            }
        }
    }

    /// Where the contents are, unless they came with an archive and are in memory.
    pub fn span(&self) -> Option<&FileSpan> {
        match &self.contents {
            Contents::Stored(span) => Some(span),
            Contents::Loaded(_) => None,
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

/// The contents of `items`, in order, kept on disk in `cache` for the next time.
pub(super) fn read_cached(
    depot: &Depot,
    cache: &Path,
    items: &[Remote],
) -> Result<Vec<OwnedBytes>> {
    let stored: Vec<_> = items
        .iter()
        .filter_map(|item| match &item.contents {
            Contents::Stored(span) => Some((item.machine.as_str(), span)),
            Contents::Loaded(_) => None,
        })
        .collect();
    let mut stored = cached_files(&depot.client, cache, &stored)?.into_iter();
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
    for (item, bytes) in items.iter().zip(read_cached(depot, &depot.cache, &items)?) {
        edits.extend(data::decode::<SessionEdit>(&item.machine, &bytes)?);
    }
    Ok(edits)
}

/// Bring the copy of `depot`'s machines up to date, and return where it is.
///
/// Several processes may do this at once, each knowing the depot as of another moment. The copy
/// always is what one of them asked for as a whole: one transaction replaces sessions and edits.
pub(super) fn refresh(depot: &Depot) -> Result<Paths> {
    let name = match &depot.shown {
        Shown::One(machine) => format!("only-{machine}"),
        Shown::Others => "others".into(),
        Shown::All => "all".into(),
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
    drop(SessionMetaStore::open_catalog(&mirror.state)?);
    let mut connection = connect(analytics_path(&mirror.state))?;
    add_tables(&mut connection)?;
    let published = Published::list(depot)?;
    published
        .copy(depot, &mut connection)
        .context("copy published session lists, tags and projects")?;
    Ok(mirror)
}

/// Sessions that machines other than `this_machine` published, as far as the copies here know.
pub(super) fn sessions_elsewhere(paths: &Paths, this_machine: &str) -> Result<HashSet<String>> {
    let mut sessions = HashSet::new();
    let copies = paths.root.join("sync").join("mirror").join(FORMAT);
    for copy in std::fs::read_dir(copies).into_iter().flatten() {
        let database = analytics_path(&Paths::new(Some(copy?.path()))?.state);
        if !database.exists() {
            continue;
        }
        let connection = connect(database)?;
        // Another process may not have finished setting it up.
        let query = "select distinct session_id from sessions where machine <> ?1";
        let Ok(mut statement) = connection.prepare(query) else {
            continue;
        };
        for session in statement.query_map([this_machine], |row| row.get(0))? {
            sessions.insert(session?);
        }
    }
    Ok(sessions)
}

fn connect(database: PathBuf) -> Result<Connection> {
    let connection = Connection::open(database)?;
    connection.busy_timeout(Duration::from_secs(30))?;
    Ok(connection)
}

/// Let the session table hold the same session of several machines, and say whose each is.
fn add_tables(connection: &mut Connection) -> Result<()> {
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
         create index sessions_parent on sessions(parent_session_id);
         create table items (id integer primary key, item text not null unique);
         -- Sessions that machines which are not shown have, or that are parents of theirs.
         create table elsewhere (session_id text not null, item integer not null);
         create index elsewhere_session on elsewhere(session_id);
         create index elsewhere_item on elsewhere(item);
         -- What the edits were made from, and which they are.
         create table copied (sources text not null, edits text not null);",
    )?;
    for index in indexes {
        transaction.execute_batch(&index)?;
    }
    Ok(transaction.commit()?)
}

/// What a mirror is made from.
struct Published {
    /// Session lists, by a name that changes with what is copied from them.
    lists: BTreeMap<String, List>,
    edits: Vec<Remote>,
    /// Whether some of the edits count only for sessions that no other machine has.
    limited: bool,
}

struct List {
    item: Remote,
    /// Otherwise only which sessions it names is of interest.
    shown: bool,
}

/// Downloaded session lists, by name.
type Downloaded<'a> = BTreeMap<&'a str, Vec<SessionRecord>>;

/// How a mirror differs from what it should be.
struct Difference<'a> {
    gone: Vec<i64>,
    missing: Vec<&'a str>,
}

impl Published {
    fn list(depot: &Depot) -> Result<Self> {
        let (edits, lists): (Vec<_>, Vec<_>) = items(depot, |machine, trusted, kind| match kind {
            SESSIONS => true,
            EDITS => trusted || depot.selected(machine),
            _ => false,
        })?
        .into_iter()
        .partition(|item| kind_of(&item.name) == EDITS);
        let limited = edits.iter().any(|item| !item.trusted);
        let lists = lists
            .into_iter()
            .map(|item| (depot.selected(&item.machine), item))
            .filter(|(shown, _)| *shown || limited)
            .map(|(shown, item)| {
                let part = if shown { "all" } else { "ids" };
                let name = [part, &item.machine, &item.name, &item.digest].join("\t");
                (name, List { item, shown })
            })
            .collect();
        Ok(Self {
            lists,
            edits,
            limited,
        })
    }

    fn copy(&self, depot: &Depot, connection: &mut Connection) -> Result<()> {
        let mut wanted = {
            let transaction = connection.transaction()?;
            let Difference { gone, missing } = self.compare(&transaction)?;
            let sources = self.sources(&own_edits(depot)?)?;
            let copied = copied(&transaction)?;
            if gone.is_empty()
                && missing.is_empty()
                && copied.is_some_and(|(from, _)| from == sources)
            {
                return Ok(());
            }
            missing
        };
        // Download before taking the write lock.
        let mut edits = Vec::new();
        for (item, bytes) in self
            .edits
            .iter()
            .zip(read_cached(depot, &depot.cache, &self.edits)?)
        {
            edits.push(data::decode::<SessionEdit>(&item.machine, &bytes)?);
        }
        let mut downloaded = Downloaded::new();
        for attempt in 1..=COPY_ATTEMPTS {
            wanted.retain(|name| !downloaded.contains_key(name));
            self.download(depot, &wanted, &mut downloaded)?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let Difference { gone, missing } = self.compare(&transaction)?;
            if missing.iter().all(|name| downloaded.contains_key(name)) {
                self.replace_lists(&transaction, &gone, &missing, &downloaded)?;
                self.replace_edits(&transaction, own_edits(depot)?, &edits)?;
                return Ok(transaction.commit()?);
            }
            // Meanwhile another process dropped lists that were here, because its depot did not
            // have them. With every list at hand, the last attempt does not depend on others.
            wanted = if attempt + 1 == COPY_ATTEMPTS {
                self.lists.keys().map(String::as_str).collect()
            } else {
                missing
            };
        }
        bail!("other processes kept changing the copy")
    }

    fn compare(&self, connection: &Connection) -> Result<Difference<'_>> {
        let mut statement = connection.prepare("select id, item from items")?;
        let copied = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        let copied: Vec<(i64, String)> = copied.collect::<rusqlite::Result<_>>()?;
        let known: HashSet<&str> = copied.iter().map(|(_, name)| name.as_str()).collect();
        let names = self.lists.keys().map(String::as_str);
        Ok(Difference {
            gone: copied
                .iter()
                .filter(|(_, name)| !self.lists.contains_key(name))
                .map(|(id, _)| *id)
                .collect(),
            missing: names.filter(|name| !known.contains(name)).collect(),
        })
    }

    fn download<'a>(
        &'a self,
        depot: &Depot,
        names: &[&'a str],
        downloaded: &mut Downloaded<'a>,
    ) -> Result<()> {
        let downloaded = Mutex::new(downloaded);
        crate::index::in_parallel(PARALLEL_REQUESTS, names, |name| {
            let item = &self.lists[*name].item;
            let sessions = data::decode(&item.machine, &item.read(&depot.client)?)?;
            let mut downloaded = downloaded.lock().unwrap_or_else(|error| error.into_inner());
            downloaded.insert(*name, sessions);
            Ok(())
        })
    }

    fn replace_lists(
        &self,
        transaction: &Transaction,
        gone: &[i64],
        missing: &[&str],
        downloaded: &Downloaded,
    ) -> Result<()> {
        for id in gone {
            transaction.execute("delete from sessions where item = ?1", [id])?;
            transaction.execute("delete from elsewhere where item = ?1", [id])?;
            transaction.execute("delete from items where id = ?1", [id])?;
        }
        for name in missing {
            transaction.execute("insert into items(item) values (?1)", [name])?;
            let id = transaction.last_insert_rowid();
            let (list, sessions) = (&self.lists[*name], &downloaded[name]);
            if list.shown {
                insert_sessions(transaction, id, &list.item.machine, sessions)?;
                continue;
            }
            let ids: BTreeSet<&str> = sessions
                .iter()
                .flat_map(|session| {
                    [
                        Some(&session.session_id),
                        session.parent_session_id.as_ref(),
                    ]
                })
                .flatten()
                .map(String::as_str)
                .collect();
            let mut statement = transaction.prepare("insert into elsewhere values (?1, ?2)")?;
            for session in ids {
                statement.execute(params![session, id])?;
            }
        }
        Ok(())
    }

    /// Everything that decides which edits count.
    fn sources(&self, own: &[SessionEdit]) -> Result<String> {
        let mut sources = Sha256::new();
        sources.update(serde_json::to_vec(own)?);
        for item in &self.edits {
            let source = (&item.machine, item.trusted, &item.digest);
            sources.update(serde_json::to_vec(&source)?);
        }
        if self.limited {
            sources.update(serde_json::to_vec(&self.lists.keys().collect::<Vec<_>>())?);
        }
        Ok(hex(&sources.finalize()))
    }

    /// Merge the edits that count: any by trusted machines, including this one's own, and those
    /// that the others made to sessions that only they have. An untrusted machine could publish
    /// a session under the id of another machine's, or of the parent that one inherits tags
    /// from. The depot cannot tell who had it first, so then neither may tag it.
    ///
    /// Call this after the session lists were replaced.
    fn replace_edits(
        &self,
        transaction: &Transaction,
        own: Vec<SessionEdit>,
        published: &[Vec<SessionEdit>],
    ) -> Result<()> {
        let sources = self.sources(&own)?;
        let copied = copied(transaction)?;
        if copied.as_ref().is_some_and(|(from, _)| *from == sources) {
            return Ok(());
        }
        let mut only_there = transaction.prepare(
            "select exists(select 1 from sessions where session_id = ?1 and machine = ?2)
                 and not exists(select 1 from sessions where session_id = ?1 and machine <> ?2)
                 and not exists(
                     select 1 from sessions where parent_session_id = ?1 and machine <> ?2)
                 and not exists(select 1 from elsewhere where session_id = ?1)",
        )?;
        let mut edits = own;
        for (item, published) in self.edits.iter().zip(published) {
            for edit in published {
                let counts = item.trusted
                    || only_there.query_row([&edit.session_id, &item.machine], |row| row.get(0))?;
                if counts {
                    edits.push(edit.clone());
                }
            }
        }
        // Trusted machines publish each other's edits too.
        edits.sort();
        edits.dedup();
        let digest = hex(&Sha256::digest(serde_json::to_vec(&edits)?));
        if copied.is_none_or(|(_, before)| before != digest) {
            transaction.execute("delete from session_edits", [])?;
            merge_edits(transaction, &edits)?;
        }
        transaction.execute("delete from copied", [])?;
        transaction.execute("insert into copied values (?1, ?2)", [sources, digest])?;
        Ok(())
    }
}

fn copied(connection: &Connection) -> Result<Option<(String, String)>> {
    let query = "select sources, edits from copied";
    let row = connection.query_row(query, [], |row| Ok((row.get(0)?, row.get(1)?)));
    Ok(row.optional()?)
}

/// Edits made on this machine, whether published or not, and those it took over.
fn own_edits(depot: &Depot) -> Result<Vec<SessionEdit>> {
    if session_meta_path(&depot.paths.state).exists() {
        SessionMetaStore::open(&depot.paths.state)?.edits()
    } else {
        Ok(Vec::new())
    }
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

pub(super) fn session_directory(mirror: &Paths, session_id: &str) -> Result<Option<PathBuf>> {
    let connection = connect(analytics_path(&mirror.state))?;
    let query = "select cwd from sessions where session_id = ?1 and cwd is not null limit 1";
    let directory = connection.query_row(query, [session_id], |row| row.get::<_, String>(0));
    Ok(directory.optional()?.map(PathBuf::from))
}

#[cfg(test)]
mod tests {
    use super::super::testing::FakeDepot;
    use super::*;
    use crate::session_meta::TAG;
    use memex_depot::Head;
    use std::sync::Arc;

    fn records<T: serde::Serialize>(records: &[T]) -> Vec<u8> {
        let json = serde_json::json!({ "version": 1, "records": records });
        data::compress(json.to_string().as_bytes()).unwrap()
    }

    /// A list with one session per (id, parent), all in `project`.
    fn list(project: &str, sessions: &[(&str, Option<&str>)]) -> Vec<u8> {
        let sessions: Vec<_> = sessions
            .iter()
            .map(|(id, parent)| SessionRecord {
                source: "claude".into(),
                session_id: id.to_string(),
                path: format!("/{id}.jsonl"),
                project: project.into(),
                repository: None,
                directory: None,
                git_root: None,
                started_at_ms: 1,
                last_at_ms: 2,
                messages: 1,
                title: None,
                kind: None,
                parent_session_id: parent.map(str::to_owned),
            })
            .collect();
        records(&sessions)
    }

    fn tagged(session: &str, tag: &str) -> SessionEdit {
        SessionEdit {
            source: "claude".into(),
            session_id: session.into(),
            kind: TAG.into(),
            name: tag.into(),
            value: Some(String::new()),
            edited_at: 5,
        }
    }

    /// (machine, session, project, tags) of everything in a mirror.
    type Seen = Vec<(String, String, String, Vec<String>)>;

    fn contents(mirror: &Paths) -> Seen {
        let store = AnalyticsStore::open_read_only(analytics_path(&mirror.state)).unwrap();
        let mut seen: Seen = store
            .without_titles()
            .query_sessions_detailed(None, None, None, None, None)
            .unwrap()
            .into_iter()
            .map(|row| {
                let machine = row.machine.unwrap_or_default();
                (machine, row.session_id, row.project, row.tags)
            })
            .collect();
        seen.sort();
        seen
    }

    fn seen(machine: &str, session: &str, project: &str, tags: &[&str]) -> Seen {
        let tags = tags.iter().map(|tag| tag.to_string()).collect();
        vec![(machine.into(), session.into(), project.into(), tags)]
    }

    #[test]
    fn what_a_reader_sees_depends_only_on_the_depot() {
        let depot = FakeDepot::start();
        let sandbox = |sessions: &[(&str, Option<&str>)], edits: &[SessionEdit]| {
            let data = [
                ("sessions/1", list("p", sessions)),
                ("edits/0", records(edits)),
            ];
            depot.head("sandbox", false, &data)
        };
        let tagging = sandbox(&[("s", None)], &[tagged("s", "boxed")]);
        let untagged = sandbox(&[("s", None)], &[]);
        let copy = depot.head("copy", false, &[("sessions/1", list("p", &[("s", None)]))]);
        let child = list("p", &[("child", Some("s"))]);
        let child = depot.head("child", false, &[("sessions/1", child)]);
        let laptop_edits = ("edits/0", records(&[tagged("s", "kept")]));
        let laptop = depot.head("laptop", true, &[laptop_edits]);
        // The reader's own published sessions count as well, even in a mirror without them.
        let reader = depot.head("reader", true, &[("sessions/1", list("p", &[("s", None)]))]);
        // What the depot holds, and the tags that its copies of `s` then have.
        let states: Vec<(Vec<Head>, &[&str])> = vec![
            (vec![tagging.clone()], &["boxed"]),
            (vec![tagging.clone(), copy.clone()], &[]),
            (vec![tagging.clone(), child.clone()], &[]),
            (vec![tagging.clone(), reader.clone()], &[]),
            (vec![untagged, copy.clone()], &[]),
            (vec![copy.clone()], &[]),
            (vec![tagging.clone(), laptop.clone()], &["boxed", "kept"]),
            (vec![tagging, copy, laptop], &["kept"]),
        ];
        for shown in [Shown::All, Shown::Others, Shown::One("sandbox".into())] {
            let look = |root: &Path, heads: &[Head]| {
                contents(&refresh(&depot.seen_by("reader", root, &shown, heads)).unwrap())
            };
            let mut fresh = Vec::new();
            for (at, (heads, tags)) in states.iter().enumerate() {
                let found = look(tempfile::tempdir().unwrap().path(), heads);
                for (machine, session, _, found) in &found {
                    assert_eq!(found, tags, "state {at}, {shown:?}: {session} of {machine}");
                }
                fresh.push(found);
            }
            // One reader that goes from every state to every other one.
            let warm = tempfile::tempdir().unwrap();
            let count = states.len();
            let route = (0..count).flat_map(|from| (from..count).flat_map(move |to| [from, to]));
            let route: Vec<usize> = route.collect();
            for (step, at) in route.iter().enumerate() {
                let found = look(warm.path(), &states[*at].0);
                let before = &route[..step];
                assert_eq!(found, fresh[*at], "state {at} after {before:?}, {shown:?}");
            }
        }
    }

    #[test]
    fn a_reader_is_complete_even_if_another_drops_what_it_counted_on() {
        let depot = FakeDepot::start();
        let root = tempfile::tempdir().unwrap();
        let [old, new, other] = ["old", "new", "other"].map(|id| list(id, &[(id, None)]));
        let look = |data: &[(&str, Vec<u8>)]| {
            let head = depot.head("author", false, data);
            depot.seen_by("reader", root.path(), &Shown::All, &[head])
        };
        refresh(&look(&[("sessions/1", old.clone())])).unwrap();
        // While one reader downloads `new`, another that does not list `old` replaces it.
        let interrupting = look(&[("sessions/1", other)]);
        depot.before_sending(&new, move || drop(refresh(&interrupting).unwrap()));
        let mirror = refresh(&look(&[("sessions/1", old), ("sessions/2", new)])).unwrap();
        let expected = [
            seen("author", "new", "new", &[]),
            seen("author", "old", "old", &[]),
        ];
        assert_eq!(contents(&mirror), expected.concat());
    }

    #[test]
    fn sessions_and_their_edits_appear_together() {
        let depot = FakeDepot::start();
        let root = tempfile::tempdir().unwrap();
        let look = |name: &str| {
            let sessions = list(name, &[("s", None)]);
            let edits = records(&[tagged("s", name)]);
            let data = [("sessions/1", sessions.clone()), ("edits/0", edits.clone())];
            let head = depot.head("author", true, &data);
            let depot = depot.seen_by("reader", root.path(), &Shown::All, &[head]);
            (depot, sessions, edits)
        };
        let mirror = refresh(&look("before").0).unwrap();
        // Look at the mirror whenever the next refresh waits for the network.
        let (next, sessions, edits) = look("after");
        let during = Arc::new(Mutex::new(Vec::new()));
        for bytes in [sessions, edits] {
            let (mirror, during) = (mirror.clone(), during.clone());
            depot.before_sending(&bytes, move || {
                during.lock().unwrap().push(contents(&mirror));
            });
        }
        refresh(&next).unwrap();
        let before = seen("author", "s", "before", &["before"]);
        assert_eq!(*during.lock().unwrap(), [before.clone(), before]);
        let after = seen("author", "s", "after", &["after"]);
        assert_eq!(contents(&mirror), after);
    }
}
