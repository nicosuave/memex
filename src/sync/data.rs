//! What a machine publishes besides its index: its session list, edits of tags and projects,
//! hourly usage and vectors.
//!
//! Each kind is cut into items that rarely change once they are old, such as a week of
//! sessions, so a push sends only the items that did.

use super::exclude::{JudgedSegment, Numbers, Selection};
use super::push::{Listed, Memory};
use super::{hex, mirror, vectors};
use crate::analytics::{AnalyticsStore, SessionDetailRow, analytics_path};
use crate::config::{Paths, UserConfig};
use crate::index::PublishedFiles;
use crate::session_meta::{SessionMetaStore, session_meta_path};
use crate::usage::HOURLY_METHOD;
use crate::vector::VectorIndex;
use anyhow::{Result, anyhow};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::cell::OnceCell;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Once;
use std::time::Duration;

const WEEK_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// Measuring usage reads every fact of a changed agent, so background pushes do it this often.
const USAGE_INTERVAL_MS: i64 = 60 * 60 * 1000;

/// How current the published data has to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Freshness {
    /// Someone is waiting for it.
    Now,
    /// The daemon will be back in a few minutes.
    Background,
}

/// A session as other machines see it. Not every column of the local table: the rest only helps
/// this machine keep its own list up to date.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct SessionRecord {
    pub source: String,
    pub session_id: String,
    pub path: String,
    pub project: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_root: Option<String>,
    pub started_at_ms: u64,
    pub last_at_ms: u64,
    pub messages: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// How the session came about, such as a sub-agent. `None` for an ordinary one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
}

/// Raised only when older versions would misread the records. They ignore added fields.
const RECORDS_VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
struct Records<T> {
    version: u32,
    records: Vec<T>,
}

#[derive(Deserialize)]
struct Version {
    version: u32,
}

fn encode<T: Serialize>(records: Vec<T>) -> Result<Vec<u8>> {
    let version = RECORDS_VERSION;
    Ok(serde_json::to_vec(&Records { version, records })?)
}

/// The records of an item that `machine` published. Those of a much newer Memex are skipped, so
/// that upgrading one machine does not stop the others from reading the rest.
pub(super) fn decode<T: DeserializeOwned>(machine: &str, item: &[u8]) -> Result<Vec<T>> {
    let json = decompress(item)?;
    let Version { version } = serde_json::from_slice(&json)?;
    if version > RECORDS_VERSION {
        static TOLD: Once = Once::new();
        TOLD.call_once(|| eprintln!("sync: upgrade memex to see all that '{machine}' published"));
        return Ok(Vec::new());
    }
    Ok(serde_json::from_slice::<Records<T>>(&json)?.records)
}

pub(super) const SESSIONS: &str = "sessions";
pub(super) const EDITS: &str = "edits";
pub(super) const USAGE: &str = "usage";
pub(super) const VECTORS: &str = "vectors";

fn usage_path(state: &Path) -> PathBuf {
    state.join("usage-cache.sqlite3")
}

/// The kind of a published item: everything before the slash.
pub(super) fn kind_of(item: &str) -> &str {
    item.split('/').next().unwrap_or(item)
}

type Produce = Box<dyn Fn() -> Result<Vec<u8>>>;

pub(super) struct Item {
    pub name: String,
    /// Changes whenever the contents do.
    pub digest: String,
    /// Build the contents. Called only for items the depot does not have.
    pub produce: Produce,
}

#[derive(Default)]
pub(super) struct Published {
    pub items: Vec<Item>,
}

/// What may be published when some sessions are held back.
pub(super) struct Selected {
    pub sessions: Selection,
    records: Numbers,
    /// Changes when any of this does.
    digest: String,
}

impl Selected {
    pub fn new(
        sessions: Selection,
        published: &PublishedFiles,
        judged: &[JudgedSegment],
    ) -> Result<Self> {
        let index = serde_json::to_vec(&(&published.meta, &sessions.digest))?;
        Ok(Self {
            records: Numbers::published(judged)?,
            digest: hex(&Sha256::digest(index))[..32].to_string(),
            sessions,
        })
    }
}

/// List this machine's items, without what is not `selected` if anything is held back. A kind
/// whose source is as `memory` describes it is listed from there without reading it again.
pub(super) fn collect(
    paths: &Paths,
    config: &UserConfig,
    freshness: Freshness,
    memory: &mut Memory,
    machine: &str,
    selected: Option<&Rc<Selected>>,
) -> Result<Published> {
    let mut published = Published::default();
    let selection = selected.map(|selected| &selected.sessions);
    sessions(paths, config, selection, &mut published)?;
    edits(paths, config, machine, selection, &mut published)?;

    if config.token_usage_enabled() {
        let now = chrono::Utc::now().timestamp_millis();
        let recent = memory
            .usage_refreshed_at_ms
            .is_some_and(|at| (0..USAGE_INTERVAL_MS).contains(&(now - at)));
        if freshness == Freshness::Now || !recent {
            crate::machine::refresh_usage(paths, config)?;
            memory.usage_refreshed_at_ms = Some(now);
        }
        let database = usage_path(&paths.state);
        if let Some(mut note) = usage_note(&database)? {
            if let Some(selection) = selection {
                note = format!("{note}:{}", selection.digest);
            }
            for (name, digest) in listed(memory, USAGE, note, || usage_weeks(&database, selection))?
            {
                let (database, week) = (database.clone(), number_of(&name)?);
                let selected = selected.cloned();
                published.items.push(Item {
                    name,
                    digest,
                    produce: Box::new(move || {
                        let selection = selected.as_ref().map(|selected| &selected.sessions);
                        usage_week(&database, week, selection)
                    }),
                });
            }
        }
    }

    if let Some(mut note) = vectors::note(&paths.vectors)? {
        if let Some(selected) = selected {
            note = format!("{note}:{}", selected.digest);
        }
        let list = || {
            vectors::shards(&paths.vectors, |id| {
                selected.is_none_or(|selected| selected.records.contains(id))
            })
        };
        // Loaded at most once, and only if there is a shard to build.
        let loaded = Rc::new(OnceCell::new());
        for (name, digest) in listed(memory, VECTORS, note, list)? {
            let (directory, shard) = (paths.vectors.clone(), number_of(&name)?);
            let (loaded, selected) = (loaded.clone(), selected.cloned());
            published.items.push(Item {
                name,
                digest,
                produce: Box::new(move || {
                    if loaded.get().is_none() {
                        let _ = loaded.set(VectorIndex::open(&directory)?);
                    }
                    let index = loaded.get().ok_or_else(|| anyhow!("vectors not loaded"))?;
                    vectors::shard(index, shard as u64, |id| {
                        let selected = selected.as_ref();
                        selected.is_none_or(|selected| selected.records.contains(id))
                    })
                }),
            });
        }
    }
    Ok(published)
}

/// The names and digests of a kind's items: what `list` returned when `note` was last the same.
fn listed(
    memory: &mut Memory,
    kind: &str,
    note: String,
    list: impl FnOnce() -> Result<Vec<(String, String)>>,
) -> Result<BTreeMap<String, String>> {
    if let Some(known) = memory.listed.get(kind)
        && known.note == note
    {
        return Ok(known.items.clone());
    }
    let items: BTreeMap<_, _> = list()?.into_iter().collect();
    let known = Listed {
        note,
        items: items.clone(),
    };
    memory.listed.insert(kind.into(), known);
    Ok(items)
}

fn number_of(item: &str) -> Result<i64> {
    item.rsplit('/')
        .next()
        .and_then(|number| number.parse().ok())
        .ok_or_else(|| anyhow!("unexpected published item {item}"))
}

fn sessions(
    paths: &Paths,
    config: &UserConfig,
    selection: Option<&Selection>,
    published: &mut Published,
) -> Result<()> {
    let rows: Vec<SessionDetailRow> = match selection {
        // Exactly the entries that were decided about, not what they may have become since.
        Some(selection) => {
            let rows = selection.rows.iter();
            rows.filter(|row| selection.publishes(&row.session_id))
                .cloned()
                .collect()
        }
        None => {
            let database = analytics_path(&paths.state);
            if !database.exists() {
                return Ok(());
            }
            AnalyticsStore::open_read_only(&database)?
                .query_sessions_detailed(None, None, None, None, None)?
        }
    };
    let redactor = config.redactor()?;
    let mut weeks: BTreeMap<u64, Vec<SessionRecord>> = BTreeMap::new();
    for row in rows {
        let record = SessionRecord {
            source: row.source.storage_label().to_string(),
            session_id: row.session_id,
            path: row.source_path,
            project: row.project,
            repository: row.repo_project,
            directory: row.cwd,
            git_root: row.git_root,
            started_at_ms: row.started_at,
            last_at_ms: row.last_at,
            messages: row.message_count,
            // The only text of a session that is not already in the redacted index.
            title: row
                .label
                .map(|title| redactor.redact(&title).text.into_owned()),
            kind: row.conversation_kind,
            parent_session_id: row.parent_session_id,
        };
        let week = record.started_at_ms / WEEK_MS as u64;
        weeks.entry(week).or_default().push(record);
    }
    for (week, mut records) in weeks {
        records.sort_by(|a, b| {
            (&a.source, &a.session_id, &a.path).cmp(&(&b.source, &b.session_id, &b.path))
        });
        published
            .items
            .push(whole(format!("{SESSIONS}/{week}"), records)?);
    }
    Ok(())
}

/// Every edit of tags and projects this machine knows, its own and those it took over.
///
/// An edit names its session, so one of a session this machine does not know is published only
/// if another machine published that session.
fn edits(
    paths: &Paths,
    config: &UserConfig,
    machine: &str,
    selection: Option<&Selection>,
    published: &mut Published,
) -> Result<()> {
    if !session_meta_path(&paths.state).exists() {
        return Ok(());
    }
    let redactor = config.redactor()?;
    let mut edits = SessionMetaStore::open(&paths.state)?.edits()?;
    // Publishing the redacted text instead would come back as a different tag.
    edits.retain(|edit| {
        let secret = |text: &str| redactor.redact(text).text != text;
        !secret(&edit.name) && !edit.value.as_deref().is_some_and(secret)
    });
    if let Some(selection) = selection {
        let elsewhere = mirror::sessions_elsewhere(paths, machine)?;
        let rules = &selection.rules;
        edits.retain(|edit| {
            let session = if selection.knows(&edit.session_id) {
                selection.publishes(&edit.session_id)
            } else {
                elsewhere.contains(&edit.session_id)
            };
            let excluded = |text: &str| rules.excludes_project(text);
            session && !excluded(&edit.name) && !edit.value.as_deref().is_some_and(excluded)
        });
    }
    if !edits.is_empty() {
        published.items.push(whole(format!("{EDITS}/0"), edits)?);
    }
    Ok(())
}

/// An item identified by its contents.
fn whole<T: Serialize>(name: String, records: Vec<T>) -> Result<Item> {
    let json = encode(records)?;
    Ok(Item {
        name,
        digest: hex(&Sha256::digest(&json))[..32].to_string(),
        produce: Box::new(move || compress(&json)),
    })
}

/// Changes whenever usage facts are rebuilt or appended to, or would be summed up differently.
fn usage_note(database: &Path) -> Result<Option<String>> {
    if !database.exists() {
        return Ok(None);
    }
    let query = "select source || ':' || generation from usage_fact_sync order by source";
    let connection = open(database)?;
    let mut statement = connection.prepare(query)?;
    let generations = statement.query_map([], |row| row.get::<_, String>(0))?;
    let generations = generations.collect::<rusqlite::Result<Vec<_>>>()?;
    let state = format!("{HOURLY_METHOD}\n{}", generations.join("\n"));
    Ok(Some(hex(&Sha256::digest(state))[..32].to_string()))
}

/// A digest per week of everything its published records are worked out from.
///
/// That is every column of the week's requests, and of the earlier ones in the same files,
/// because cache waste compares each request with the one before. Hashing them in one pass takes
/// far less than working out the records.
fn usage_weeks(database: &Path, selection: Option<&Selection>) -> Result<Vec<(String, String)>> {
    let connection = open(database)?;
    let mut statement = connection.prepare("select * from usage_facts")?;
    let columns = statement.column_count();
    let [source, path, session, project, time] =
        ["source", "path", "session_id", "project", "timestamp_ms"]
            .map(|name| statement.column_index(name));
    let (source, path, session, project, time) = (source?, path?, session?, project?, time?);
    // Requests follow each other in a file, or in OpenCode's case in a session.
    let mut threads: HashMap<(String, String), BTreeMap<i64, SetDigest>> = HashMap::new();
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let text = |column| -> Result<Option<&str>> { Ok(row.get_ref(column)?.as_str_or_null()?) };
        if let Some(selection) = selection
            && !selection.publishes_usage(
                text(path)?.unwrap_or_default(),
                text(session)?,
                text(project)?,
            )
        {
            continue;
        }
        let source = text(source)?.unwrap_or_default();
        let thread = match text(session)? {
            Some(session) if source == "opencode" => session,
            _ => text(path)?.unwrap_or_default(),
        };
        let mut digest = Sha256::new();
        for column in 0..columns {
            let (kind, number, bytes): (u8, [u8; 8], &[u8]) = match row.get_ref(column)? {
                ValueRef::Null => (0, [0; 8], &[]),
                ValueRef::Integer(value) => (1, value.to_le_bytes(), &[]),
                ValueRef::Real(value) => (2, value.to_le_bytes(), &[]),
                ValueRef::Text(value) => (3, value.len().to_le_bytes(), value),
                ValueRef::Blob(value) => (4, value.len().to_le_bytes(), value),
            };
            digest.update([kind]);
            digest.update(number);
            digest.update(bytes);
        }
        let week = row.get::<_, i64>(time)? / WEEK_MS;
        threads
            .entry((source.to_string(), thread.to_string()))
            .or_default()
            .entry(week)
            .or_default()
            .add(digest);
    }
    let mut weeks: BTreeMap<i64, SetDigest> = BTreeMap::new();
    for ((source, thread), by_week) in threads {
        let mut so_far = SetDigest::default();
        for (week, requests) in by_week {
            so_far.merge(requests);
            let mut digest = Sha256::new();
            digest.update(format!("{source}\0{thread}\0{so_far:?}"));
            weeks.entry(week).or_default().add(digest);
        }
    }
    Ok(weeks
        .into_iter()
        .map(|(week, digest)| {
            let digest = Sha256::digest(format!("{HOURLY_METHOD}\n{digest:?}"));
            (format!("{USAGE}/{week}"), hex(&digest)[..32].to_string())
        })
        .collect())
}

/// A digest of a set, whatever the order its members are added in: the sum of theirs.
#[derive(Debug, Default)]
struct SetDigest([u128; 2]);

impl SetDigest {
    fn add(&mut self, member: Sha256) {
        let bytes = member.finalize();
        let half = |at: usize| {
            let bytes = bytes[at..at + 16].try_into();
            u128::from_le_bytes(bytes.expect("half of a SHA-256 digest is 16 bytes"))
        };
        self.merge(Self([half(0), half(16)]));
    }

    fn merge(&mut self, other: Self) {
        for (sum, more) in self.0.iter_mut().zip(other.0) {
            *sum = sum.wrapping_add(more);
        }
    }
}

fn usage_week(database: &Path, week: i64, selection: Option<&Selection>) -> Result<Vec<u8>> {
    let start = (week * WEEK_MS).max(0) as u64;
    let mut hours = crate::usage::measure_hourly(database, start, start + WEEK_MS as u64)?;
    if let Some(selection) = selection {
        hours.retain(|hour| {
            let (session, project) = (hour.session_id.as_deref(), hour.project.as_deref());
            selection.publishes_usage(&hour.path, session, project)
        });
    }
    compress(&encode(hours)?)
}

fn open(database: &Path) -> Result<Connection> {
    let connection = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    connection.busy_timeout(Duration::from_secs(5))?;
    connection.pragma_update(None, "query_only", true)?;
    Ok(connection)
}

pub(super) fn compress(bytes: &[u8]) -> Result<Vec<u8>> {
    Ok(zstd::encode_all(bytes, 3)?)
}

pub(super) fn decompress(bytes: &[u8]) -> Result<Vec<u8>> {
    Ok(zstd::decode_all(bytes)?)
}
