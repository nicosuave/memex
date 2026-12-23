//! User-owned session assignments: project overrides and free-form tags.
//!
//! These live in their own SQLite file beside the analytics cache, never in it, so
//! `memex index rebuild`, schema migrations, and analytics backfills cannot drop them.
//! Rows are keyed by provider and session ID rather than transcript path or machine:
//! continuation files that share a session ID share its assignment, moved transcripts keep
//! theirs, and so do copies of a session on other machines.
//!
//! Each row is the latest edit of one tag or of the project, with its time. Removing a tag is an
//! edit too. Stores of different machines can therefore be merged in any order, any number of
//! times, and agree: for every tag and project, the latest edit wins. See docs/sync-internals.md.
use crate::config::Paths;
use crate::machine::LOCAL_MACHINE_ID;
use crate::types::SourceKind;
use anyhow::{Result, bail};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Schema name the analytics connection attaches this store under.
pub(crate) const ATTACHED_SCHEMA: &str = "user_meta";
const MAX_TAG_CHARS: usize = 64;
const MAX_PROJECT_CHARS: usize = 200;

const TABLES: &str = "
    CREATE TABLE IF NOT EXISTS {schema}.session_edits (
        source TEXT NOT NULL,
        session_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        name TEXT NOT NULL,
        value TEXT,
        edited_at INTEGER NOT NULL,
        PRIMARY KEY (source, session_id, kind, name)
    );
    CREATE INDEX IF NOT EXISTS {schema}.session_edits_name_idx ON session_edits(kind, name);
";

/// Keeps the later of two edits. Edits made in the same millisecond need some order that every
/// machine agrees on, whichever it saw first.
const LATEST_WINS: &str = "
    ON CONFLICT(source, session_id, kind, name) DO UPDATE SET
        value = excluded.value, edited_at = excluded.edited_at
    WHERE (excluded.edited_at, excluded.value IS NOT NULL, coalesce(excluded.value, ''))
        > (session_edits.edited_at, session_edits.value IS NOT NULL,
           coalesce(session_edits.value, ''))";

/// Before edits, each assignment was a row that removing it deleted.
const FORMER_TABLES: [(&str, &str); 2] = [
    (
        "session_projects",
        "source, session_id, 'project', '', project, updated_at",
    ),
    (
        "session_tags",
        "source, session_id, 'tag', tag, '', created_at",
    ),
];

pub(crate) const PROJECT: &str = "project";
pub(crate) const TAG: &str = "tag";

/// The latest change to one session's project, or to one of its tags.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SessionEdit {
    pub source: String,
    pub session_id: String,
    /// [`PROJECT`] or [`TAG`].
    pub kind: String,
    /// Which tag. Empty for a project.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    /// The project's name, or nothing much for a tag. `None` when it was removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    pub edited_at: i64,
}

impl SessionEdit {
    /// Whether this machine could have made the edit. Others may be newer, or misbehave.
    fn is_valid(&self) -> bool {
        // Leaves room for edits after this one.
        const LATEST_TIME: i64 = 1 << 53;
        if !(0..LATEST_TIME).contains(&self.edited_at) {
            return false;
        }
        match self.kind.as_str() {
            PROJECT => {
                let project = self.value.as_deref();
                self.name.is_empty()
                    && project.is_none_or(|name| normalize_project(name).is_ok_and(|n| n == name))
            }
            TAG => normalize_tag(&self.name).is_ok_and(|name| name == self.name),
            _ => false,
        }
    }
}

pub fn session_meta_path(state_dir: &Path) -> PathBuf {
    state_dir.join("session-metadata.sqlite")
}

fn create_tables(conn: &Connection, schema: &str) -> Result<()> {
    conn.execute_batch(&TABLES.replace("{schema}", schema))?;
    if former_tables(conn, schema)?.is_empty() {
        return Ok(());
    }
    conn.execute_batch("BEGIN IMMEDIATE")?;
    let migrated = (|| {
        // Another process may have been here first.
        for (table, columns) in former_tables(conn, schema)? {
            copy_former(conn, schema, table, columns, schema)?;
            conn.execute_batch(&format!("DROP TABLE {schema}.{table}"))?;
        }
        Ok(())
    })();
    conn.execute_batch(if migrated.is_ok() {
        "COMMIT"
    } else {
        "ROLLBACK"
    })?;
    migrated
}

fn former_tables(conn: &Connection, schema: &str) -> Result<Vec<(&'static str, &'static str)>> {
    let mut found = Vec::new();
    for (table, columns) in FORMER_TABLES {
        if table_exists(conn, schema, table)? {
            found.push((table, columns));
        }
    }
    Ok(found)
}

fn table_exists(conn: &Connection, schema: &str, table: &str) -> Result<bool> {
    Ok(conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM {schema}.sqlite_master WHERE type = 'table' AND name = ?1)"
        ),
        [table],
        |row| row.get(0),
    )?)
}

fn copy_former(conn: &Connection, from: &str, table: &str, columns: &str, to: &str) -> Result<()> {
    conn.execute(
        &format!(
            "INSERT INTO {to}.session_edits(source, session_id, kind, name, value, edited_at)
             SELECT {columns} FROM {from}.{table} WHERE machine = 'local' {LATEST_WINS}"
        ),
        [],
    )?;
    Ok(())
}

/// Attach the assignment store to a writable analytics connection. Queries name
/// its tables unqualified, which SQLite resolves to the attached store.
pub(crate) fn attach(conn: &Connection, state_dir: &Path) -> Result<()> {
    let path = session_meta_path(state_dir);
    conn.execute(
        &format!("ATTACH DATABASE ?1 AS {ATTACHED_SCHEMA}"),
        params![path.to_string_lossy()],
    )?;
    create_tables(conn, ATTACHED_SCHEMA)
}

/// Finish setting up the assignment table on a read-only analytics connection. If the attached
/// store lacks it, detach it and use a `TEMP` table instead, so queries can always reference it
/// without creating or modifying the file.
pub(crate) fn finalize_read_only_attach(conn: &Connection, attached: bool) -> Result<()> {
    if attached && table_exists(conn, ATTACHED_SCHEMA, "session_edits")? {
        return Ok(());
    }
    create_tables(conn, "temp")?;
    if attached {
        for (table, columns) in former_tables(conn, ATTACHED_SCHEMA)? {
            copy_former(conn, ATTACHED_SCHEMA, table, columns, "temp")?;
        }
        conn.execute(&format!("DETACH DATABASE {ATTACHED_SCHEMA}"), [])?;
    }
    Ok(())
}

/// Lowercased, trimmed tag. Tags are case-insensitive labels without commas or
/// surrounding whitespace.
pub fn normalize_tag(tag: &str) -> Result<String> {
    let tag = tag.trim().trim_start_matches('#').trim().to_lowercase();
    if tag.is_empty() {
        bail!("tag cannot be empty");
    }
    if tag.contains(',') || tag.chars().any(char::is_control) {
        bail!("tag {tag:?} cannot contain commas or control characters");
    }
    if tag.chars().count() > MAX_TAG_CHARS {
        bail!("tag {tag:?} is longer than {MAX_TAG_CHARS} characters");
    }
    Ok(tag)
}

pub fn normalize_project(project: &str) -> Result<String> {
    let project = project.trim();
    if project.is_empty() {
        bail!("project cannot be empty (use `memex session clear-project` to remove an override)");
    }
    if project.chars().any(char::is_control) {
        bail!("project cannot contain control characters");
    }
    if project.chars().count() > MAX_PROJECT_CHARS {
        bail!("project is longer than {MAX_PROJECT_CHARS} characters");
    }
    Ok(project.to_string())
}

/// What a session itself carries, before parent inheritance.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnAssignment {
    pub project: Option<String>,
    pub tags: Vec<String>,
}

pub struct SessionMetaStore {
    conn: Connection,
}

impl SessionMetaStore {
    pub fn open(state_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(state_dir)?;
        Self::open_file(&session_meta_path(state_dir))
    }

    /// The assignments in a copy of other machines' session lists. They are in the same file as
    /// the sessions, so that both change at once.
    pub(crate) fn open_catalog(state_dir: &Path) -> Result<Self> {
        Self::open_file(&crate::analytics::analytics_path(state_dir))
    }

    fn open_file(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        create_tables(&conn, "main")?;
        Ok(Self { conn })
    }

    /// Returns whether that changed the override.
    pub fn set_project(&self, source: SourceKind, session_id: &str, project: &str) -> Result<bool> {
        self.edit(source, session_id, PROJECT, "", Some(project))
    }

    /// Returns whether an override existed.
    pub fn clear_project(&self, source: SourceKind, session_id: &str) -> Result<bool> {
        self.edit(source, session_id, PROJECT, "", None)
    }

    /// Returns the tags that were not already present.
    pub fn add_tags(
        &self,
        source: SourceKind,
        session_id: &str,
        tags: &[String],
    ) -> Result<Vec<String>> {
        self.edit_tags(source, session_id, tags, Some(""))
    }

    /// Returns the tags that were present and removed.
    pub fn remove_tags(
        &self,
        source: SourceKind,
        session_id: &str,
        tags: &[String],
    ) -> Result<Vec<String>> {
        self.edit_tags(source, session_id, tags, None)
    }

    fn edit_tags(
        &self,
        source: SourceKind,
        session_id: &str,
        tags: &[String],
        value: Option<&str>,
    ) -> Result<Vec<String>> {
        let mut changed = Vec::new();
        for tag in tags {
            if self.edit(source, session_id, TAG, tag, value)? {
                changed.push(tag.clone());
            }
        }
        Ok(changed)
    }

    /// Record a change, unless nothing would change. It is always later than the edit it
    /// replaces, even if that one came from a machine whose clock is ahead.
    fn edit(
        &self,
        source: SourceKind,
        session_id: &str,
        kind: &str,
        name: &str,
        value: Option<&str>,
    ) -> Result<bool> {
        let later = "max(?5, session_edits.edited_at + 1)";
        let query = match value {
            Some(_) => format!(
                "INSERT INTO session_edits(source, session_id, kind, name, edited_at, value)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(source, session_id, kind, name) DO UPDATE SET
                     value = excluded.value, edited_at = {later}
                 WHERE session_edits.value IS NOT excluded.value"
            ),
            None => format!(
                "UPDATE session_edits SET value = ?6, edited_at = {later}
                 WHERE source = ?1 AND session_id = ?2 AND kind = ?3 AND name = ?4
                     AND value IS NOT NULL"
            ),
        };
        let source = source.storage_label();
        let changed = self.conn.execute(
            &query,
            params![source, session_id, kind, name, now_ms(), value],
        )?;
        Ok(changed > 0)
    }

    /// Take over the edits that are later than the ones here.
    pub fn merge<'a>(&self, edits: impl IntoIterator<Item = &'a SessionEdit>) -> Result<()> {
        let transaction = self.conn.unchecked_transaction()?;
        merge_edits(&transaction, edits)?;
        Ok(transaction.commit()?)
    }

    /// Every edit in this store, including removals, in a fixed order.
    pub fn edits(&self) -> Result<Vec<SessionEdit>> {
        self.read_edits("", [])
    }

    pub fn session_edits(&self, source: SourceKind, session_id: &str) -> Result<Vec<SessionEdit>> {
        self.read_edits(
            "WHERE source = ?1 AND session_id = ?2",
            params![source.storage_label(), session_id],
        )
    }

    fn read_edits(&self, filter: &str, values: impl rusqlite::Params) -> Result<Vec<SessionEdit>> {
        let mut statement = self.conn.prepare(&format!(
            "SELECT source, session_id, kind, name, value, edited_at FROM session_edits {filter}
             ORDER BY source, session_id, kind, name"
        ))?;
        let edits = statement.query_map(values, |row| {
            Ok(SessionEdit {
                source: row.get(0)?,
                session_id: row.get(1)?,
                kind: row.get(2)?,
                name: row.get(3)?,
                value: row.get(4)?,
                edited_at: row.get(5)?,
            })
        })?;
        Ok(edits.collect::<rusqlite::Result<_>>()?)
    }

    pub fn own_assignment(&self, source: SourceKind, session_id: &str) -> Result<OwnAssignment> {
        let mut own = OwnAssignment::default();
        for edit in self.session_edits(source, session_id)? {
            match (edit.kind.as_str(), edit.value) {
                (PROJECT, project) => own.project = project,
                (TAG, Some(_)) => own.tags.push(edit.name),
                _ => {}
            }
        }
        Ok(own)
    }
}

/// Merge into the main database of `conn`. Edits this version does not understand are left out.
pub(crate) fn merge_edits<'a>(
    conn: &Connection,
    edits: impl IntoIterator<Item = &'a SessionEdit>,
) -> Result<()> {
    let mut statement = conn.prepare(&format!(
        "INSERT INTO session_edits(source, session_id, kind, name, value, edited_at)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6) {LATEST_WINS}"
    ))?;
    for edit in edits.into_iter().filter(|edit| edit.is_valid()) {
        statement.execute(params![
            edit.source,
            edit.session_id,
            edit.kind,
            edit.name,
            edit.value,
            edit.edited_at
        ])?;
    }
    Ok(())
}

/// A change to, or a read of, one session's assignments.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum AssignmentAction {
    SetProject { project: String },
    ClearProject,
    AddTags { tags: Vec<String> },
    RemoveTags { tags: Vec<String> },
    Inspect,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AssignmentRequest {
    pub session_id: String,
    /// Provider label; required only when several providers share the session ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(flatten)]
    pub action: AssignmentAction,
}

/// One indexed transcript of the session, with its derived (never user-edited) facts.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DerivedTranscript {
    pub source_path: String,
    pub project: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_kind: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InheritedAssignment {
    pub session_id: String,
    #[serde(flatten)]
    pub assignment: OwnAssignment,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AssignmentReport {
    pub machine: String,
    pub source: SourceKind,
    pub session_id: String,
    /// Grouping and filtering use this project.
    pub project: String,
    /// Where `project` comes from: `session`, `parent`, or `derived`.
    pub project_origin: String,
    /// The repository grouping the session would have without any assignment.
    pub derived_project: String,
    /// Own and inherited tags.
    pub tags: Vec<String>,
    /// The session's own assignments.
    pub assigned: OwnAssignment,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<InheritedAssignment>,
    pub transcripts: Vec<DerivedTranscript>,
    /// Tags or project values this request changed; empty for inspect and no-ops.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed: Vec<String>,
}

/// Apply `request` to a session indexed on this machine and report its assignments.
/// Only indexed sessions can be assigned, so typos do not create orphaned rows.
pub fn apply_local(paths: &Paths, request: &AssignmentRequest) -> Result<AssignmentReport> {
    let source = indexed_source(paths, request)?;
    let store = SessionMetaStore::open(&paths.state)?;
    let changed = change(&store, source, request)?;
    let mut report = inspect(paths, &store, source, &request.session_id)?;
    report.changed = changed;
    Ok(report)
}

/// Apply `request` to another machine's session, listed in `catalog`. The edit is kept in this
/// machine's own store, from where the next push publishes it.
pub(crate) fn apply_synced(
    paths: &Paths,
    catalog: &Paths,
    request: &AssignmentRequest,
) -> Result<AssignmentReport> {
    let source = indexed_source(catalog, request)?;
    let shown = SessionMetaStore::open_catalog(&catalog.state)?;
    let mut changed = Vec::new();
    if request.action != AssignmentAction::Inspect {
        let own = SessionMetaStore::open(&paths.state)?;
        // What is being changed may be another machine's edit that has not arrived here yet.
        own.merge(&shown.session_edits(source, &request.session_id)?)?;
        changed = change(&own, source, request)?;
        shown.merge(&own.session_edits(source, &request.session_id)?)?;
    }
    let mut report = inspect(catalog, &shown, source, &request.session_id)?;
    report.changed = changed;
    Ok(report)
}

/// The provider of the session that `request` is about.
fn indexed_source(paths: &Paths, request: &AssignmentRequest) -> Result<SourceKind> {
    let db = crate::analytics::analytics_path(&paths.state);
    if !db.exists() {
        bail!(
            "no analytics cache at {} (run `memex index` first)",
            db.display()
        );
    }
    let analytics = crate::analytics::AnalyticsStore::open_read_only(&db)?;
    let mut sources = analytics.session_sources(&request.session_id)?;
    if let Some(source) = &request.source {
        let wanted = SourceKind::from_label(source)
            .ok_or_else(|| anyhow::anyhow!("unknown source '{source}'"))?;
        sources.retain(|candidate| *candidate == wanted);
    }
    match sources.as_slice() {
        [] => bail!(
            "no indexed session '{}'{}",
            request.session_id,
            request
                .source
                .as_ref()
                .map(|source| format!(" from {source}"))
                .unwrap_or_default()
        ),
        [source] => Ok(*source),
        several => bail!(
            "session '{}' exists in several sources ({}); pass --source",
            request.session_id,
            several
                .iter()
                .map(|source| source.label())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// Returns the tags or project that changed.
fn change(
    store: &SessionMetaStore,
    source: SourceKind,
    request: &AssignmentRequest,
) -> Result<Vec<String>> {
    let session_id = &request.session_id;
    match &request.action {
        AssignmentAction::SetProject { project } => {
            let project = normalize_project(project)?;
            let changed = store.set_project(source, session_id, &project)?;
            Ok(changed.then_some(project).into_iter().collect())
        }
        AssignmentAction::ClearProject => {
            let previous = store.own_assignment(source, session_id)?.project;
            store.clear_project(source, session_id)?;
            Ok(previous.into_iter().collect())
        }
        AssignmentAction::AddTags { tags } => {
            store.add_tags(source, session_id, &normalize_tags(tags)?)
        }
        AssignmentAction::RemoveTags { tags } => {
            store.remove_tags(source, session_id, &normalize_tags(tags)?)
        }
        AssignmentAction::Inspect => Ok(Vec::new()),
    }
}

fn normalize_tags(tags: &[String]) -> Result<Vec<String>> {
    if tags.is_empty() {
        bail!("provide at least one tag");
    }
    let mut out = tags
        .iter()
        .map(|tag| normalize_tag(tag))
        .collect::<Result<Vec<_>>>()?;
    out.sort();
    out.dedup();
    Ok(out)
}

fn inspect(
    paths: &Paths,
    store: &SessionMetaStore,
    source: SourceKind,
    session_id: &str,
) -> Result<AssignmentReport> {
    let analytics = crate::analytics::AnalyticsStore::open_read_only(
        crate::analytics::analytics_path(&paths.state),
    )?
    .without_titles();
    let rows = analytics.query_sessions_detailed_selected(
        None,
        None,
        None,
        None,
        Some(crate::analytics::SessionKindFilter::All),
        &[session_id],
        None,
        None,
        None,
    )?;
    let rows = rows
        .into_iter()
        .filter(|row| row.source == source)
        .collect::<Vec<_>>();
    let latest = rows
        .first()
        .ok_or_else(|| anyhow::anyhow!("no indexed session '{session_id}'"))?;
    let assigned = store.own_assignment(source, session_id)?;
    let parent = match latest.parent_session_id.as_deref() {
        Some(parent) => Some(InheritedAssignment {
            session_id: parent.to_string(),
            assignment: store.own_assignment(source, parent)?,
        }),
        None => None,
    };
    let derived_project = latest
        .repo_project
        .clone()
        .unwrap_or_else(|| crate::analytics::UNFILED_PROJECT.to_string());
    let (project, project_origin) = if let Some(project) = &assigned.project {
        (project.clone(), "session")
    } else if let Some(project) = parent
        .as_ref()
        .and_then(|parent| parent.assignment.project.clone())
    {
        (project, "parent")
    } else {
        (derived_project.clone(), "derived")
    };
    Ok(AssignmentReport {
        machine: LOCAL_MACHINE_ID.to_string(),
        source,
        session_id: session_id.to_string(),
        project,
        project_origin: project_origin.to_string(),
        derived_project,
        tags: latest.tags.clone(),
        assigned,
        parent,
        transcripts: rows
            .iter()
            .map(|row| DerivedTranscript {
                source_path: row.source_path.clone(),
                project: row.project.clone(),
                repo_project: row.repo_project.clone(),
                cwd: row.cwd.clone(),
                git_root: row.git_root.clone(),
                conversation_kind: row.conversation_kind.clone(),
            })
            .collect(),
        changed: Vec::new(),
    })
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_normalize_case_whitespace_and_hash() {
        assert_eq!(normalize_tag("  #Tooling ").unwrap(), "tooling");
        assert!(normalize_tag(" ").is_err());
        assert!(normalize_tag("a,b").is_err());
        assert!(normalize_project("  ").is_err());
        assert_eq!(normalize_project(" ProjectA ").unwrap(), "ProjectA");
    }

    #[test]
    fn stores_that_exchange_edits_in_any_order_agree() {
        let stores: Vec<_> = (0..3)
            .map(|_| {
                let dir = tempfile::tempdir().unwrap();
                (SessionMetaStore::open(dir.path()).unwrap(), dir)
            })
            .collect();
        let edit = |kind: &str, name: &str, value: Option<&str>, edited_at| SessionEdit {
            source: "claude".into(),
            session_id: "s1".into(),
            kind: kind.into(),
            name: name.into(),
            value: value.map(str::to_string),
            edited_at,
        };
        let edits = [
            edit(PROJECT, "", Some("older"), 10),
            edit(PROJECT, "", Some("newer"), 20),
            edit(TAG, "kept", Some(""), 30),
            edit(TAG, "removed", Some(""), 10),
            edit(TAG, "removed", None, 11),
            // The same instant on two machines.
            edit(TAG, "tied", None, 40),
            edit(TAG, "tied", Some(""), 40),
        ];
        stores[0].0.merge(&edits).unwrap();
        stores[1].0.merge(edits.iter().rev()).unwrap();
        for edit in &edits {
            stores[2].0.merge([edit]).unwrap();
            stores[2].0.merge([edit]).unwrap();
        }
        let expected = OwnAssignment {
            project: Some("newer".into()),
            tags: vec!["kept".into(), "tied".into()],
        };
        for (store, _) in &stores {
            assert_eq!(store.edits().unwrap(), stores[0].0.edits().unwrap());
            let own = store.own_assignment(SourceKind::Claude, "s1").unwrap();
            assert_eq!(own, expected);
        }

        // An edit made here wins over one from a machine whose clock is ahead.
        let store = &stores[0].0;
        let ahead = edit(TAG, "kept", Some(""), now_ms() + 1_000_000);
        store.merge([&ahead]).unwrap();
        store
            .remove_tags(SourceKind::Claude, "s1", &["kept".into()])
            .unwrap();
        store.merge([&ahead]).unwrap();
        let own = store.own_assignment(SourceKind::Claude, "s1").unwrap();
        assert_eq!(own.tags, ["tied"]);

        // What this version could not have written is ignored.
        let before = store.edits().unwrap();
        store
            .merge(&[
                edit("mood", "", Some("good"), 50),
                edit(TAG, "Not, normal", Some(""), 50),
                edit(TAG, "forever", Some(""), i64::MAX),
            ])
            .unwrap();
        assert_eq!(store.edits().unwrap(), before);
    }

    #[test]
    fn assignments_from_before_edits_are_kept() {
        let dir = tempfile::tempdir().unwrap();
        let conn = Connection::open(session_meta_path(dir.path())).unwrap();
        conn.execute_batch(
            "CREATE TABLE session_projects (machine, source, session_id, project, updated_at);
             CREATE TABLE session_tags (machine, source, session_id, tag, created_at);
             INSERT INTO session_projects VALUES ('local', 'claude', 's1', 'ProjectA', 5);
             INSERT INTO session_tags VALUES ('local', 'claude', 's1', 'infra', 6);",
        )
        .unwrap();
        let expected = OwnAssignment {
            project: Some("ProjectA".into()),
            tags: vec!["infra".into()],
        };
        // Reading must not need to write.
        let reader = Connection::open_in_memory().unwrap();
        let path = session_meta_path(dir.path());
        reader
            .execute(
                &format!("ATTACH DATABASE ?1 AS {ATTACHED_SCHEMA}"),
                [path.to_string_lossy()],
            )
            .unwrap();
        finalize_read_only_attach(&reader, true).unwrap();
        let reader = SessionMetaStore { conn: reader };
        assert_eq!(
            reader.own_assignment(SourceKind::Claude, "s1").unwrap(),
            expected
        );
        assert_eq!(former_tables(&conn, "main").unwrap().len(), 2);

        for _ in 0..2 {
            let store = SessionMetaStore::open(dir.path()).unwrap();
            let own = store.own_assignment(SourceKind::Claude, "s1").unwrap();
            assert_eq!(own, expected);
        }
        assert!(former_tables(&conn, "main").unwrap().is_empty());
    }

    #[test]
    fn assignments_round_trip_and_report_changes() {
        let dir = tempfile::tempdir().unwrap();
        let store = SessionMetaStore::open(dir.path()).unwrap();
        store
            .set_project(SourceKind::Claude, "s1", "ProjectA")
            .unwrap();
        let tags = vec!["tooling".to_string(), "infra".to_string()];
        assert_eq!(
            store.add_tags(SourceKind::Claude, "s1", &tags).unwrap(),
            tags
        );
        assert!(
            store
                .add_tags(SourceKind::Claude, "s1", &tags)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.own_assignment(SourceKind::Claude, "s1").unwrap(),
            OwnAssignment {
                project: Some("ProjectA".into()),
                tags: vec!["infra".into(), "tooling".into()],
            }
        );
        // Another provider with the same session ID is a different session.
        assert_eq!(
            store.own_assignment(SourceKind::Codex, "s1").unwrap(),
            OwnAssignment::default()
        );
        assert!(store.clear_project(SourceKind::Claude, "s1").unwrap());
        assert!(!store.clear_project(SourceKind::Claude, "s1").unwrap());
        assert_eq!(
            store
                .remove_tags(SourceKind::Claude, "s1", &["infra".into(), "nope".into()])
                .unwrap(),
            vec!["infra".to_string()]
        );
    }
}
