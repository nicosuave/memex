//! What a machine publishes besides its index: its session list, edits of tags and projects,
//! hourly usage and vectors.
//!
//! Each kind is cut into items that rarely change once they are old, such as a week of
//! sessions, so a push sends only the items that did.

use super::{hex, vectors};
use crate::analytics::{AnalyticsStore, analytics_path};
use crate::config::{Paths, UserConfig};
use crate::session_meta::{SessionMetaStore, session_meta_path};
use crate::usage::HOURLY_METHOD;
use crate::vector::VectorIndex;
use anyhow::{Result, anyhow};
use rusqlite::{Connection, OpenFlags};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Once;
use std::time::Duration;

const WEEK_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// Measuring usage reads every fact of a changed agent, so background pushes do it this often.
const USAGE_INTERVAL_MS: i64 = 60 * 60 * 1000;
const USAGE_REFRESHED: &str = "usage_refreshed_at";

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
    pub notes: BTreeMap<String, String>,
}

/// List this machine's items. `notes` and `known` come from its last push: an item kind whose
/// source has not changed since then is listed from `known` without reading it again.
pub(super) fn collect(
    paths: &Paths,
    config: &UserConfig,
    freshness: Freshness,
    notes: &BTreeMap<String, String>,
    known: &BTreeMap<String, String>,
) -> Result<Published> {
    let mut published = Published::default();
    sessions(paths, config, &mut published)?;
    edits(paths, config, &mut published)?;
    let unchanged = |kind: &str, note: &str| notes.get(kind).is_some_and(|last| last == note);
    let listed = |kind: &'static str| {
        known
            .iter()
            .filter(move |(name, _)| kind_of(name) == kind)
            .map(|(name, digest)| (name.clone(), digest.clone()))
            .collect::<Vec<_>>()
    };

    if config.token_usage_enabled() {
        let now = chrono::Utc::now().timestamp_millis();
        let last = notes
            .get(USAGE_REFRESHED)
            .and_then(|at| at.parse::<i64>().ok());
        let recent = last.filter(|at| (0..USAGE_INTERVAL_MS).contains(&(now - at)));
        if freshness == Freshness::Now || recent.is_none() {
            crate::machine::refresh_usage(paths, config)?;
        }
        let refreshed = match (freshness, recent) {
            (Freshness::Background, Some(at)) => at,
            _ => now,
        };
        published
            .notes
            .insert(USAGE_REFRESHED.into(), refreshed.to_string());
        let database = usage_path(&paths.state);
        if let Some(note) = usage_note(&database)? {
            let weeks = if unchanged(USAGE, &note) {
                listed(USAGE)
            } else {
                usage_weeks(&database)?
            };
            for (name, digest) in weeks {
                let (database, week) = (database.clone(), number_of(&name)?);
                published.items.push(Item {
                    name,
                    digest,
                    produce: Box::new(move || usage_week(&database, week)),
                });
            }
            published.notes.insert(USAGE.into(), note);
        }
    }

    if let Some(note) = vectors::note(&paths.vectors)? {
        let shards = if unchanged(VECTORS, &note) {
            listed(VECTORS)
        } else {
            vectors::shards(&paths.vectors)?
        };
        // Loaded at most once, and only if there is a shard to build.
        let loaded = Rc::new(OnceCell::new());
        for (name, digest) in shards {
            let (directory, shard) = (paths.vectors.clone(), number_of(&name)?);
            let loaded = loaded.clone();
            published.items.push(Item {
                name,
                digest,
                produce: Box::new(move || {
                    if loaded.get().is_none() {
                        let _ = loaded.set(VectorIndex::open(&directory)?);
                    }
                    let index = loaded.get().ok_or_else(|| anyhow!("vectors not loaded"))?;
                    vectors::shard(index, shard as u64)
                }),
            });
        }
        published.notes.insert(VECTORS.into(), note);
    }
    Ok(published)
}

fn number_of(item: &str) -> Result<i64> {
    item.rsplit('/')
        .next()
        .and_then(|number| number.parse().ok())
        .ok_or_else(|| anyhow!("unexpected published item {item}"))
}

fn sessions(paths: &Paths, config: &UserConfig, published: &mut Published) -> Result<()> {
    let database = analytics_path(&paths.state);
    if !database.exists() {
        return Ok(());
    }
    let redactor = config.redactor()?;
    let mut weeks: BTreeMap<u64, Vec<SessionRecord>> = BTreeMap::new();
    for row in AnalyticsStore::open_read_only(&database)?
        .query_sessions_detailed(None, None, None, None, None)?
    {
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
fn edits(paths: &Paths, config: &UserConfig, published: &mut Published) -> Result<()> {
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

/// Facts are only ever rebuilt from transcripts, so counts and sums tell two versions of a week
/// apart without reading every row out.
fn usage_weeks(database: &Path) -> Result<Vec<(String, String)>> {
    let query = "
        select timestamp_ms / ?1 as week,
               count(*) || ':' || sum(timestamp_ms % 1000003) || ':'
               || sum(uncached_input + 3 * cache_read + 5 * cache_write + 7 * output) || ':'
               || sum(reasoning + 3 * cache_write_1h + 5 * sidechain + 7 * permission_review
                      + 11 * cache_chain_excluded + 13 * conservative_undercount) || ':'
               || sum(length(path) + 3 * length(coalesce(session_id, ''))
                      + 5 * length(coalesce(project, '')) + 7 * length(coalesce(model, ''))) || ':'
               || total(source_cost_usd) || ':' || total(credits)
        from usage_facts group by week";
    let connection = open(database)?;
    let mut statement = connection.prepare(query)?;
    let weeks = statement.query_map([WEEK_MS], |row| {
        let (week, facts): (i64, String) = (row.get(0)?, row.get(1)?);
        Ok((
            format!("{USAGE}/{week}"),
            format!("{HOURLY_METHOD}:{facts}"),
        ))
    })?;
    Ok(weeks.collect::<rusqlite::Result<_>>()?)
}

fn usage_week(database: &Path, week: i64) -> Result<Vec<u8>> {
    let start = (week * WEEK_MS).max(0) as u64;
    let hours = crate::usage::measure_hourly(database, start, start + WEEK_MS as u64)?;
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
