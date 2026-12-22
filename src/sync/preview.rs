//! `memex sync preview`: what a push would publish, decided by the same code.

use super::exclude::{self, Reason, Rules, Selection};
use super::filtered;
use crate::analytics::{AnalyticsStore, analytics_path};
use crate::config::{Paths, UserConfig};
use crate::index::SearchIndex;
use anyhow::Result;
use serde::Serialize;
use std::collections::BTreeMap;

/// Which sessions to list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Listing {
    Published,
    Held,
}

#[derive(Debug, Default, Serialize)]
struct Count {
    sessions: u64,
    records: u64,
}

#[derive(Debug, Default, Serialize)]
struct Counts {
    published: Count,
    held: Count,
    held_by_reason: BTreeMap<Reason, Count>,
}

impl Counts {
    /// What to count something under that is held back for `reason`, or published without one.
    fn of(&mut self, reason: Option<Reason>) -> Vec<&mut Count> {
        match reason {
            None => vec![&mut self.published],
            Some(reason) => vec![
                &mut self.held,
                self.held_by_reason.entry(reason).or_default(),
            ],
        }
    }
}

#[derive(Debug, Serialize)]
struct Session {
    source: String,
    session_id: String,
    project: Option<String>,
    directory: Option<String>,
    title: Option<String>,
    reason: Option<Reason>,
}

/// Needs neither a depot nor a token. Returns one row of counts, or the sessions of `list`.
pub fn preview(
    paths: &Paths,
    config: &UserConfig,
    list: Option<Listing>,
) -> Result<Vec<serde_json::Value>> {
    if let Err(error) = super::check_redaction(config) {
        eprintln!("sync: a push would stop: {error:#}");
    }
    let published = SearchIndex::published_files(&paths.index)?;
    let mut counts = Counts::default();
    let selection: Option<Selection>;
    let rows = match Rules::read(&config.sync)? {
        Some(rules) => {
            let directory = filtered::directory_in(&super::directory_of(paths)?);
            let (mut decided, judged) = exclude::judge(paths, rules, &published, &directory)?;
            for judged in &judged {
                let segment = &judged.segment;
                let alive = |record: &usize| !segment.is_deleted(*record);
                let mut unnamed = (0..segment.len()).filter(alive).count() as u64;
                segment.each_session(|id, records| {
                    let records = records.iter().map(|record| *record as usize);
                    let records = records.filter(alive).count() as u64;
                    unnamed = unnamed.saturating_sub(records);
                    for count in counts.of(decided.reason(id)) {
                        count.records += records;
                    }
                })?;
                if unnamed > 0 {
                    for count in counts.of(Some(Reason::Unknown)) {
                        count.records += unnamed;
                    }
                }
            }
            let rows = std::mem::take(&mut decided.rows);
            selection = Some(decided);
            rows
        }
        None => {
            for segment in published.open_segments()? {
                let records = (0..segment.len()).filter(|record| !segment.is_deleted(*record));
                counts.published.records += records.count() as u64;
            }
            selection = None;
            let database = analytics_path(&paths.state);
            if database.exists() {
                AnalyticsStore::open_read_only(&database)?
                    .query_sessions_detailed(None, None, None, None, None)?
            } else {
                Vec::new()
            }
        }
    };

    // Newest first, so a session with several transcripts is described by its latest.
    let mut sessions: BTreeMap<(String, String), Session> = BTreeMap::new();
    for row in rows {
        let source = row.source.storage_label().to_string();
        let reason = selection
            .as_ref()
            .and_then(|selection| selection.reason(&row.session_id));
        sessions
            .entry((source.clone(), row.session_id.clone()))
            .or_insert(Session {
                source,
                session_id: row.session_id,
                project: Some(row.assigned_project.unwrap_or(row.project)),
                directory: row.cwd.or(row.git_root),
                title: row.label,
                reason,
            });
    }
    for (id, unlisted) in selection.iter().flat_map(|selection| &selection.unlisted) {
        sessions.insert(
            (unlisted.source.clone(), id.clone()),
            Session {
                source: unlisted.source.clone(),
                session_id: id.clone(),
                project: unlisted.project.clone(),
                directory: None,
                title: None,
                reason: selection.as_ref().and_then(|decided| decided.reason(id)),
            },
        );
    }
    let Some(list) = list else {
        for session in sessions.values() {
            for count in counts.of(session.reason) {
                count.sessions += 1;
            }
        }
        return Ok(vec![serde_json::to_value(counts)?]);
    };
    let wanted = |session: &&Session| session.reason.is_some() == (list == Listing::Held);
    let listed = sessions.values().filter(wanted);
    Ok(listed.map(serde_json::to_value).collect::<Result<_, _>>()?)
}
