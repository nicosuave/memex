use crate::repository::{RepositoryResolution, RepositoryResolver};
use crate::state::SessionScope;
use crate::types::{
    Record, SourceFilter, SourceKind, jcode_text_is_subagent_directive,
    jcode_tmp_cwd_is_worker_sandbox,
};
use anyhow::{Context, Result, bail};
use rusqlite::{Connection, OptionalExtension, params, params_from_iter};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

mod title_cache;

// File Claude sessions without a recorded cwd by their encoded project directory.
const SCHEMA_VERSION: i64 = 9;
const MAX_LABEL_CHARS: usize = 150;
pub const UNFILED_PROJECT: &str = "Unfiled";
// Read-write opens re-apply the DDL below only when its fingerprint, stored in `meta`,
// changes, so editing it reaches existing stores without bumping `SCHEMA_VERSION`.
const SCHEMA_DDL: &str = r#"
    CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS sessions (
        source TEXT NOT NULL,
        session_id TEXT NOT NULL,
        source_path TEXT NOT NULL,
        project TEXT NOT NULL,
        cwd TEXT,
        git_root TEXT,
        git_common_dir TEXT,
        repo_project TEXT,
        started_at INTEGER NOT NULL,
        last_at INTEGER NOT NULL,
        message_count INTEGER NOT NULL DEFAULT 0,
        resolution_status TEXT NOT NULL DEFAULT '',
        label TEXT,
        conversation_kind TEXT,
        parent_session_id TEXT,
        PRIMARY KEY (source, session_id, source_path)
    );
    CREATE INDEX IF NOT EXISTS sessions_last_at_idx ON sessions(last_at);
    CREATE INDEX IF NOT EXISTS sessions_project_last_at_idx ON sessions(project, last_at);
    CREATE INDEX IF NOT EXISTS sessions_repo_project_last_at_idx ON sessions(repo_project, last_at);
    DROP INDEX IF EXISTS sessions_display_project_last_at_idx;
    CREATE INDEX IF NOT EXISTS sessions_repository_project_last_at_idx
        ON sessions(COALESCE(NULLIF(repo_project, ''), 'Unfiled'), last_at);
    CREATE INDEX IF NOT EXISTS sessions_source_last_at_idx ON sessions(source, last_at);
"#;
// Additive migrations for existing databases: duplicate-column errors are ignored.
const ADDED_COLUMNS: [&str; 3] = [
    "ALTER TABLE sessions ADD COLUMN label TEXT",
    "ALTER TABLE sessions ADD COLUMN conversation_kind TEXT",
    "ALTER TABLE sessions ADD COLUMN parent_session_id TEXT",
];
const SECONDARY_INDEXES_DDL: &str = "
    CREATE INDEX IF NOT EXISTS sessions_conversation_kind_idx ON sessions(conversation_kind);
    CREATE INDEX IF NOT EXISTS sessions_label_idx ON sessions(label);
    CREATE INDEX IF NOT EXISTS sessions_source_path_idx ON sessions(source_path);
    CREATE INDEX IF NOT EXISTS sessions_session_id_idx ON sessions(session_id);
";

fn schema_ddl_fingerprint() -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    for sql in [SCHEMA_DDL]
        .into_iter()
        .chain(ADDED_COLUMNS)
        .chain([SECONDARY_INDEXES_DDL])
    {
        hash.update((sql.len() as u64).to_le_bytes());
        hash.update(sql.as_bytes());
    }
    format!("{:x}", hash.finalize())
}

// The one place a session's project is resolved. A user assignment wins, first the
// session's own and then its parent's (continuations and sub-agents inherit unless
// they have their own); derived facts follow. Assignments live in the attached
// assignment store (see `crate::session_meta`), so rebuilds never drop them.
static ASSIGNED_PROJECT_SQL: LazyLock<String> = LazyLock::new(|| {
    let lookup = |key: &str| {
        format!(
            "(SELECT o.value FROM session_edits o WHERE o.kind = 'project' AND o.name = ''
                AND o.source = {CANONICAL_SOURCE_SQL} AND o.session_id = sessions.{key})"
        )
    };
    format!(
        "COALESCE({}, {})",
        lookup("session_id"),
        lookup("parent_session_id")
    )
});
static REPOSITORY_PROJECT_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "COALESCE({}, NULLIF(repo_project, ''), '{UNFILED_PROJECT}')",
        *ASSIGNED_PROJECT_SQL
    )
});
static FLAT_PROJECT_SQL: LazyLock<String> =
    LazyLock::new(|| format!("COALESCE({}, project)", *ASSIGNED_PROJECT_SQL));
// Assignments are keyed by canonical provider label; legacy Codex rows keep theirs.
const CANONICAL_SOURCE_SQL: &str = "(CASE WHEN sessions.source IN ('codex-session', 'codex-history') THEN 'codex' ELSE sessions.source END)";
// Tags a session carries directly or inherits from its parent.
static SESSION_TAGS_FROM_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "session_edits t WHERE t.kind = 'tag' AND t.value IS NOT NULL
            AND t.source = {CANONICAL_SOURCE_SQL}
            AND t.session_id IN (sessions.session_id, sessions.parent_session_id)"
    )
});
static SESSION_TAGS_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "(SELECT group_concat(tag, ',') FROM (SELECT DISTINCT t.name AS tag FROM {} ORDER BY tag))",
        *SESSION_TAGS_FROM_SQL
    )
});
static TAG_FILTER_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "EXISTS (SELECT 1 FROM {} AND t.name = ?)",
        *SESSION_TAGS_FROM_SQL
    )
});

pub(crate) fn project_sql(grouping: ProjectGrouping) -> &'static str {
    match grouping {
        ProjectGrouping::Flat => &FLAT_PROJECT_SQL,
        ProjectGrouping::Repository => &REPOSITORY_PROJECT_SQL,
    }
}

/// One AND-ed tag predicate per requested tag.
fn push_tag_clauses(
    tags: &[String],
    clauses: &mut Vec<String>,
    values: &mut Vec<rusqlite::types::Value>,
) {
    for tag in tags {
        clauses.push(TAG_FILTER_SQL.clone());
        values.push(rusqlite::types::Value::Text(tag.clone()));
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectGrouping {
    #[default]
    Flat,
    Repository,
}

#[derive(Clone, Debug)]
pub struct SessionRow {
    /// Set in lists that cover several machines.
    pub machine: Option<String>,
    pub source: SourceKind,
    pub session_id: String,
    pub source_path: String,
    pub project: String,
    pub display_project: String,
    pub cwd: Option<String>,
    pub last_at: u64,
    pub message_count: u64,
    pub label: Option<String>,
    pub conversation_kind: Option<String>,
}

/// Full-index repository totals, keyed exactly like the sessions project filter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectSummary {
    pub project: String,
    pub session_count: u64,
    pub last_at: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionKindFilter {
    Primary,
    Subagent,
    #[default]
    Regular,
    All,
}

impl SessionKindFilter {
    /// Shared origin predicate. Regular includes ordinary sessions of every
    /// kind; permission reviews require the explicit All filter.
    pub fn matches_kind(self, kind: Option<&str>) -> bool {
        match self {
            SessionKindFilter::All => true,
            SessionKindFilter::Regular => kind != Some("guardian_review"),
            SessionKindFilter::Primary => kind.is_none() || kind == Some("main"),
            SessionKindFilter::Subagent => {
                kind.is_some() && kind != Some("main") && kind != Some("guardian_review")
            }
        }
    }

    /// Child kinds whose search hits this filter attributes to the parent
    /// session instead of listing or dropping them. Helpers (subagents and
    /// sidechains) always work for a parent, so the default filters show
    /// their matches on that parent. The interactive filter also folds forks,
    /// branches, and compactions into their root because it lists only root
    /// conversations; the regular filter keeps those resumable children as
    /// their own rows. Explicit subagent and all filters list children as-is.
    pub fn rolls_up(self, kind: Option<&str>) -> bool {
        match self {
            SessionKindFilter::Primary => {
                kind.is_some_and(|kind| kind != "main" && kind != "guardian_review")
            }
            SessionKindFilter::Regular => matches!(kind, Some("subagent" | "sidechain")),
            SessionKindFilter::Subagent | SessionKindFilter::All => false,
        }
    }
}

/// Stored kind and parent link for one session transcript.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SessionLineage {
    pub source_path: String,
    pub conversation_kind: Option<String>,
    pub parent_session_id: Option<String>,
}

/// Session ids with the `.git` directory of a repository each.
pub(crate) type SessionRepositories = Vec<(String, String)>;

/// A session row with every stored column, for `memex sessions`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SessionDetailRow {
    /// Set in lists that cover several machines.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    pub source: SourceKind,
    pub session_id: String,
    pub source_path: String,
    pub project: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo_project: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_root: Option<String>,
    pub started_at: u64,
    pub last_at: u64,
    pub message_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conversation_kind: Option<String>,
    /// Claude config directory the session was read from; derived from `source_path`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// User project assignment (the session's own, else its parent's). Overrides
    /// `repo_project` for grouping and filtering without replacing it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_project: Option<String>,
    /// User tags, including those inherited from the parent session.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

impl SessionDetailRow {
    /// The project `grouping` files this session under, as its project filter compares it.
    pub fn grouped_project(&self, grouping: ProjectGrouping) -> &str {
        let assigned = self.assigned_project.as_deref();
        match grouping {
            ProjectGrouping::Flat => assigned.unwrap_or(&self.project),
            ProjectGrouping::Repository => assigned
                .or(self.repo_project.as_deref())
                .unwrap_or(UNFILED_PROJECT),
        }
    }

    /// This session as [`AnalyticsStore::query_sessions`] lists it under `grouping`.
    pub fn into_session_row(self, grouping: ProjectGrouping) -> SessionRow {
        SessionRow {
            display_project: display_project_name(self.grouped_project(grouping)),
            machine: self.machine,
            source: self.source,
            session_id: self.session_id,
            source_path: self.source_path,
            project: self.project,
            cwd: self.cwd,
            last_at: self.last_at,
            message_count: self.message_count,
            label: self.label,
            conversation_kind: self.conversation_kind,
        }
    }
}

fn split_tags(joined: Option<String>) -> Vec<String> {
    joined
        .map(|joined| {
            joined
                .split(',')
                .filter(|tag| !tag.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

/// The Claude config directory (`work` for `~/.claude-profiles/work/projects/...`) a
/// session's transcript lives in. Other sources have no profile.
pub fn session_profile(source: SourceKind, source_path: &str) -> Option<String> {
    (source == SourceKind::Claude)
        .then(|| crate::sources::claude::profile_from_path(Path::new(source_path)))
        .flatten()
}

pub struct AnalyticsStore {
    conn: Connection,
    /// Every session query on this handle requires all of these tags.
    tags: Vec<String>,
    /// Grouping a detailed session selection's project filter compares against.
    selection_grouping: ProjectGrouping,
    /// Session queries on this handle resolve provider titles into `label`.
    resolve_titles: bool,
    /// The store lists sessions of several machines, and says whose each one is.
    names_machines: bool,
    /// Directory of this store; the provider title cache lives beside it.
    state_dir: PathBuf,
}

pub struct AnalyticsWriter {
    store: AnalyticsStore,
    sessions: HashMap<SessionKey, SessionAccumulator>,
    metadata_cache: HashMap<SessionKey, SessionMetadata>,
    repositories: Arc<RepositoryResolver>,
    cwd_overrides: HashMap<SessionKey, String>,
    codex_checkpoints: HashMap<String, (u64, Vec<u64>)>,
    encoded_project_dirs: HashMap<String, Option<crate::sources::claude::ProjectDirMatch>>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct SessionKey {
    source: SourceKind,
    session_id: String,
    source_path: String,
}

#[derive(Clone, Debug)]
struct SessionAccumulator {
    key: SessionKey,
    project: String,
    started_at: u64,
    last_at: u64,
    message_count: u64,
    first_user_text: Option<String>,
    first_user_order: Option<(u32, u64, u64)>,
    conversation_kind: Option<String>,
    parent_session_id: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct SessionMetadata {
    pub cwd: Option<String>,
    pub git_root: Option<String>,
    pub git_common_dir: Option<String>,
    pub repo_project: Option<String>,
    pub resolution_status: String,
}

impl AnalyticsStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(2))?;
        crate::session_meta::attach(&conn, state_dir_of(path))?;
        let store = Self {
            conn,
            tags: Vec::new(),
            selection_grouping: ProjectGrouping::Repository,
            resolve_titles: true,
            names_machines: false,
            state_dir: state_dir_of(path).to_path_buf(),
        };
        store.init()?;
        Ok(store)
    }

    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let state_dir = state_dir_of(path);
        let meta_path = crate::session_meta::session_meta_path(state_dir);
        let meta_exists = match std::fs::metadata(&meta_path) {
            Ok(_) => true,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
            Err(err) => return Err(err.into()),
        };
        let (conn, attached) = if meta_exists {
            match crate::sqlite::open_read_only_with_attach(
                path,
                Some((&meta_path, crate::session_meta::ATTACHED_SCHEMA)),
                Some(Duration::from_secs(2)),
                false,
            ) {
                Ok(conn) => (conn, true),
                Err(err) => match std::fs::metadata(&meta_path) {
                    Err(io_err) if io_err.kind() == std::io::ErrorKind::NotFound => (
                        crate::sqlite::open_read_only_with_attach(
                            path,
                            None,
                            Some(Duration::from_secs(2)),
                            false,
                        )?,
                        false,
                    ),
                    _ => return Err(err.into()),
                },
            }
        } else {
            (
                crate::sqlite::open_read_only_with_attach(
                    path,
                    None,
                    Some(Duration::from_secs(2)),
                    false,
                )?,
                false,
            )
        };
        crate::session_meta::finalize_read_only_attach(&conn, attached)?;
        conn.pragma_update(None, "query_only", true)?;
        let names_machines = conn.prepare("SELECT machine FROM sessions LIMIT 0").is_ok();
        Ok(Self {
            conn,
            tags: Vec::new(),
            selection_grouping: ProjectGrouping::Repository,
            resolve_titles: true,
            names_machines,
            state_dir: state_dir.to_path_buf(),
        })
    }

    /// Restrict every session query on this handle to sessions carrying all `tags`
    /// (directly or through their parent session).
    pub fn with_tags(mut self, tags: Vec<String>) -> Self {
        self.tags = tags;
        self
    }

    /// Match the project filter of detailed session selections on this handle under
    /// `grouping` rather than the default repository grouping.
    pub fn with_selection_grouping(mut self, grouping: ProjectGrouping) -> Self {
        self.selection_grouping = grouping;
        self
    }

    /// Return session rows without labels. Resolving a label can read the session's
    /// transcript or provider store, so callers that only need session identities,
    /// times or counts skip it.
    pub fn without_titles(mut self) -> Self {
        self.resolve_titles = false;
        self
    }

    /// Titles for the given rows, or `None` when this handle does not resolve them.
    fn title_lookup<'a>(
        &self,
        sessions: impl Iterator<Item = (SourceKind, &'a String, &'a String)>,
    ) -> Option<SessionTitleLookup> {
        self.resolve_titles
            .then(|| SessionTitleLookup::new(sessions).cached_in(&self.state_dir))
    }

    /// Whose session a row is, in a store that lists those of several machines.
    fn machine_sql(&self) -> &'static str {
        if self.names_machines {
            "machine"
        } else {
            "NULL"
        }
    }

    /// Distinct user tags with the number of sessions carrying each, most used first.
    pub fn query_tags(&self) -> Result<Vec<(String, u64)>> {
        let mut stmt = self.conn.prepare(
            "SELECT name, count(*) FROM session_edits WHERE kind = 'tag' AND value IS NOT NULL
             GROUP BY name ORDER BY count(*) DESC, name",
        )?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Providers that have indexed a session with this ID.
    pub fn session_sources(&self, session_id: &str) -> Result<Vec<SourceKind>> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT source FROM sessions WHERE session_id = ?1 ORDER BY source",
        )?;
        let labels = stmt
            .query_map([session_id], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut sources = labels
            .iter()
            .filter_map(|label| SourceKind::from_label(label))
            .collect::<Vec<_>>();
        sources.dedup();
        Ok(sources)
    }

    /// Whether any session has a user project assignment.
    pub fn has_project_assignments(&self) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM session_edits
                           WHERE kind = 'project' AND value IS NOT NULL)",
            [],
            |row| row.get(0),
        )?)
    }

    fn init(&self) -> Result<()> {
        // Ingest state advances only after analytics commits. FULL keeps each WAL commit durable
        // before the cross-store publication can clear its recovery marker.
        self.conn
            .execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")?;
        // Every read-write open lands here, including refreshes that change nothing. A store
        // already at this version and DDL needs neither the DDL nor the durable meta write.
        let schema_version = SCHEMA_VERSION.to_string();
        let ddl_fingerprint = schema_ddl_fingerprint();
        let stored = |key: &str| {
            self.conn
                .query_row("SELECT value FROM meta WHERE key = ?1", [key], |row| {
                    row.get::<_, String>(0)
                })
                .ok()
        };
        if stored("schema_version") == Some(schema_version.clone())
            && stored("schema_ddl") == Some(ddl_fingerprint.clone())
        {
            return Ok(());
        }
        self.conn.execute_batch(SCHEMA_DDL)?;
        for sql in ADDED_COLUMNS {
            let _ = self.conn.execute(sql, []);
        }
        self.conn.execute_batch(SECONDARY_INDEXES_DDL)?;
        let previous_schema_version: Option<i64> = self
            .conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'schema_version'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .and_then(|value| value.parse().ok());
        if previous_schema_version != Some(SCHEMA_VERSION) {
            self.conn
                .execute("DELETE FROM meta WHERE key = 'analytics_complete'", [])?;
            // Labels generated before the system-tag stripper was complete contained raw
            // system wrappers and truncated prefixes. Clear them so the next backfill
            // recomputes with comprehensive stripping and suffix-preserving truncation.
            let _ = self.conn.execute(
                "UPDATE sessions SET label = NULL WHERE \
                 label LIKE '%<system-reminder>%' OR \
                 label LIKE '%<command-message>%' OR \
                 label LIKE '%<command-name>%' OR \
                 label LIKE '%<INSTRUCTIONS>%' OR \
                 label LIKE '%<environment_context>%' OR \
                 label LIKE '%<recommended_plugins>%' OR \
                 label LIKE '%<user_instructions>%' OR \
                 label LIKE '%<skill>%' OR \
                 label LIKE '%<%' OR \
                 label LIKE '# AGENTS.md%' OR \
                 label LIKE 'You are a reminder observer%'",
                [],
            );
        }
        self.conn.execute(
            "INSERT INTO meta(key, value) VALUES('schema_version', ?1), ('schema_ddl', ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![schema_version, ddl_fingerprint],
        )?;
        Ok(())
    }

    pub fn session_count(&self) -> Result<u64> {
        let count: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM sessions", [], |row| row.get(0))?;
        Ok(count.max(0) as u64)
    }

    pub(crate) fn pin_sql_catalog(path: &Path) -> Result<Connection> {
        let store = Self::open_read_only(path)?;
        store.conn.execute_batch("BEGIN DEFERRED")?;
        // Reading the completeness marker pins the SQLite snapshot.
        anyhow::ensure!(
            store.complete()?,
            "session catalog is incomplete; run memex analytics-backfill"
        );
        Ok(store.conn)
    }

    pub fn is_ready(path: impl AsRef<Path>) -> bool {
        Self::open_read_only(path)
            .and_then(|store| store.session_count())
            .map(|count| count > 0)
            .unwrap_or(false)
    }

    pub fn is_complete(path: impl AsRef<Path>) -> bool {
        Self::open_read_only(path)
            .and_then(|store| store.complete())
            .unwrap_or(false)
    }

    pub fn complete(&self) -> Result<bool> {
        self.conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM meta WHERE key = 'analytics_complete' AND value = '1')
                 AND EXISTS(SELECT 1 FROM meta WHERE key = 'schema_version' AND value = ?1)",
                [SCHEMA_VERSION.to_string()],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    pub fn mark_complete(&self) -> Result<()> {
        self.conn.execute(
            "INSERT INTO meta(key, value) VALUES('analytics_complete', '1')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )?;
        Ok(())
    }

    pub fn mark_incomplete(&self) -> Result<()> {
        self.conn
            .execute("DELETE FROM meta WHERE key = 'analytics_complete'", [])?;
        Ok(())
    }

    pub fn clear(&self) -> Result<()> {
        self.mark_incomplete()?;
        self.conn.execute("DELETE FROM sessions", [])?;
        Ok(())
    }

    pub(crate) fn paths_for_source(&self, source: SourceKind) -> Result<Vec<String>> {
        let mut stmt = self
            .conn
            .prepare("select distinct source_path from sessions where source = ?1")?;
        let rows = stmt.query_map([source.storage_label()], |row| row.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn source_paths(&self, candidates: &HashSet<String>) -> Result<HashSet<String>> {
        crate::profiling::span!("analytics.source_inventory");
        let candidates = candidates.iter().collect::<Vec<_>>();
        let mut present = HashSet::new();
        for batch in candidates.chunks(500) {
            let placeholders = std::iter::repeat_n("?", batch.len())
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT DISTINCT source_path FROM sessions WHERE source_path IN ({placeholders})"
            );
            let mut statement = self.conn.prepare(&sql)?;
            crate::profiling::count!("analytics.source_inventory_scans", 1);
            let rows = statement.query_map(params_from_iter(batch.iter()), |row| {
                row.get::<_, String>(0)
            })?;
            present.extend(rows.collect::<rusqlite::Result<Vec<_>>>()?);
        }
        Ok(present)
    }

    pub fn delete_source_path(&self, source_path: &str) -> Result<()> {
        delete_path(&self.conn, source_path)
    }

    pub fn delete_session_scope(&self, scope: &SessionScope) -> Result<()> {
        delete_scope(&self.conn, scope)
    }

    pub fn query_sessions(
        &self,
        source: Option<SourceFilter>,
        since_ms: Option<u64>,
        project: Option<&str>,
        grouping: ProjectGrouping,
        limit: Option<usize>,
    ) -> Result<Vec<SessionRow>> {
        self.query_sessions_filtered(source, since_ms, project, grouping, None, limit)
    }

    pub fn query_sessions_filtered(
        &self,
        source: Option<SourceFilter>,
        since_ms: Option<u64>,
        project: Option<&str>,
        grouping: ProjectGrouping,
        kind: Option<SessionKindFilter>,
        limit: Option<usize>,
    ) -> Result<Vec<SessionRow>> {
        let mut sql = format!(
            "SELECT source, session_id, source_path, project,
                    {} AS display_project,
                    cwd, last_at, message_count, label, conversation_kind, {}
             FROM sessions",
            project_sql(grouping),
            self.machine_sql(),
        );
        let mut clauses = Vec::new();
        let mut values: Vec<rusqlite::types::Value> = Vec::new();

        if let Some(source) = source {
            let labels = source.storage_labels();
            let placeholders = std::iter::repeat_n("?", labels.len())
                .collect::<Vec<_>>()
                .join(", ");
            clauses.push(format!("source IN ({placeholders})"));
            values.extend(
                labels
                    .iter()
                    .map(|label| rusqlite::types::Value::Text((*label).to_string())),
            );
        }
        if let Some(since_ms) = since_ms {
            clauses.push("last_at >= ?".to_string());
            values.push(rusqlite::types::Value::Integer(since_ms as i64));
        }
        if let Some(project) = project {
            clauses.push(format!("{} = ?", project_sql(grouping)));
            values.push(rusqlite::types::Value::Text(project.to_string()));
        }
        if let Some(kind) = kind {
            match kind {
                SessionKindFilter::Primary => {
                    clauses.push(
                        "(conversation_kind IS NULL OR conversation_kind = 'main')".to_string(),
                    );
                }
                SessionKindFilter::Subagent => {
                    clauses.push(
                        "conversation_kind IS NOT NULL AND conversation_kind NOT IN ('main', 'guardian_review')".to_string(),
                    );
                }
                SessionKindFilter::Regular => {
                    clauses.push(
                        "(conversation_kind IS NULL OR conversation_kind != 'guardian_review')"
                            .to_string(),
                    );
                }
                SessionKindFilter::All => {}
            }
        }
        push_tag_clauses(&self.tags, &mut clauses, &mut values);
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY last_at DESC");
        if let Some(limit) = limit {
            sql.push_str(" LIMIT ?");
            values.push(rusqlite::types::Value::Integer(limit as i64));
        }

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(values), |row| {
            let source_label: String = row.get(0)?;
            let source = SourceKind::from_label(&source_label).unwrap_or(SourceKind::Claude);
            let project: String = row.get(3)?;
            let display_project = display_project_name(&row.get::<_, String>(4)?);
            Ok(SessionRow {
                machine: row.get(10)?,
                source,
                session_id: row.get(1)?,
                source_path: row.get(2)?,
                project,
                display_project,
                cwd: row.get::<_, Option<String>>(5)?.filter(|v| !v.is_empty()),
                last_at: row.get::<_, i64>(6)?.max(0) as u64,
                message_count: row.get::<_, i64>(7)?.max(0) as u64,
                label: row.get::<_, Option<String>>(8)?.filter(|v| !v.is_empty()),
                conversation_kind: row.get::<_, Option<String>>(9)?.filter(|v| !v.is_empty()),
            })
        })?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        let titles = self.title_lookup(
            out.iter()
                .map(|row| (row.source, &row.session_id, &row.source_path)),
        );
        for row in &mut out {
            row.label = titles.as_ref().and_then(|titles| {
                titles.resolve(
                    row.source,
                    &row.session_id,
                    &row.source_path,
                    row.label.as_deref(),
                )
            });
        }
        Ok(out)
    }

    /// Sessions with full stored metadata, newest first. `cwd` restricts to
    /// sessions whose working directory is the given path, lives under it,
    /// or whose git root is the given path (so a repo path matches sessions
    /// started in any of its subdirectories).
    pub fn query_sessions_detailed(
        &self,
        source: Option<SourceFilter>,
        project: Option<&str>,
        cwd: Option<&str>,
        since_ms: Option<u64>,
        limit: Option<usize>,
    ) -> Result<Vec<SessionDetailRow>> {
        self.query_sessions_detailed_filtered(source, project, cwd, since_ms, None, limit)
    }

    /// All sessions, and the main repository's `.git` directory of each session id that ran in
    /// one, both as of the same moment. A worktree can be anywhere, so its own path does not tell.
    pub(crate) fn sessions_with_repositories(
        &self,
    ) -> Result<(Vec<SessionDetailRow>, SessionRepositories)> {
        let _same_moment = self.conn.unchecked_transaction()?;
        let sessions = self.query_sessions_detailed(None, None, None, None, None)?;
        let mut statement = self.conn.prepare(
            "SELECT DISTINCT session_id, git_common_dir FROM sessions
             WHERE coalesce(git_common_dir, '') <> ''",
        )?;
        let repositories = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        let repositories = repositories.collect::<rusqlite::Result<_>>()?;
        Ok((sessions, repositories))
    }

    pub fn query_sessions_detailed_filtered(
        &self,
        source: Option<SourceFilter>,
        project: Option<&str>,
        cwd: Option<&str>,
        since_ms: Option<u64>,
        kind: Option<SessionKindFilter>,
        limit: Option<usize>,
    ) -> Result<Vec<SessionDetailRow>> {
        self.query_sessions_detailed_selected(
            source,
            project,
            cwd,
            since_ms,
            kind,
            &[],
            None,
            None,
            limit,
        )
    }

    /// Apply exact identity selectors together with all listing filters before limiting rows.
    #[allow(clippy::too_many_arguments)]
    pub fn query_sessions_detailed_selected(
        &self,
        source: Option<SourceFilter>,
        project: Option<&str>,
        cwd: Option<&str>,
        since_ms: Option<u64>,
        kind: Option<SessionKindFilter>,
        session_ids: &[&str],
        source_path: Option<&str>,
        profile: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<SessionDetailRow>> {
        let mut sql = format!(
            "SELECT source, session_id, source_path, project, repo_project,
                    cwd, git_root, started_at, last_at, message_count, label, conversation_kind,
                    parent_session_id, {assigned}, {tags}, {machine}
             FROM sessions",
            machine = self.machine_sql(),
            assigned = *ASSIGNED_PROJECT_SQL,
            tags = *SESSION_TAGS_SQL,
        );
        let (predicate, mut values) = session_selection_sql(
            source,
            project.map(|project| (project, self.selection_grouping)),
            cwd,
            since_ms,
            kind,
            session_ids,
            source_path,
            profile,
            &self.tags,
        );
        sql.push_str(&predicate);
        sql.push_str(" ORDER BY last_at DESC");
        if let Some(limit) = limit.filter(|_| profile.is_none()) {
            sql.push_str(" LIMIT ?");
            values.push(rusqlite::types::Value::Integer(limit as i64));
        }

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(values), |row| {
            let source_label: String = row.get(0)?;
            let source = SourceKind::from_label(&source_label).unwrap_or(SourceKind::Claude);
            let repo_project: Option<String> = row.get(4)?;
            let source_path: String = row.get(2)?;
            Ok(SessionDetailRow {
                machine: row.get(15)?,
                source,
                session_id: row.get(1)?,
                profile: session_profile(source, &source_path),
                source_path,
                project: row.get(3)?,
                repo_project: repo_project.filter(|value| !value.is_empty()),
                cwd: row.get::<_, Option<String>>(5)?.filter(|v| !v.is_empty()),
                git_root: row.get::<_, Option<String>>(6)?.filter(|v| !v.is_empty()),
                started_at: row.get::<_, i64>(7)?.max(0) as u64,
                last_at: row.get::<_, i64>(8)?.max(0) as u64,
                message_count: row.get::<_, i64>(9)?.max(0) as u64,
                label: row.get::<_, Option<String>>(10)?.filter(|v| !v.is_empty()),
                conversation_kind: row.get::<_, Option<String>>(11)?.filter(|v| !v.is_empty()),
                parent_session_id: row.get::<_, Option<String>>(12)?.filter(|v| !v.is_empty()),
                assigned_project: row.get(13)?,
                tags: split_tags(row.get::<_, Option<String>>(14)?),
            })
        })?;

        let mut out = Vec::new();
        for row in rows {
            if limit.is_some_and(|limit| out.len() >= limit) {
                break;
            }
            let row = row?;
            if profile.is_none() || row.profile.as_deref() == profile {
                out.push(row);
            }
        }
        let titles = self.title_lookup(
            out.iter()
                .map(|row| (row.source, &row.session_id, &row.source_path)),
        );
        for row in &mut out {
            row.label = titles.as_ref().and_then(|titles| {
                titles.resolve(
                    row.source,
                    &row.session_id,
                    &row.source_path,
                    row.label.as_deref(),
                )
            });
        }
        Ok(out)
    }

    /// Resolve search scopes from cached metadata without opening source transcripts for titles.
    pub(crate) fn query_search_scopes(
        &self,
        project: Option<&str>,
        grouping: ProjectGrouping,
        cwd: Option<&str>,
    ) -> Result<Vec<crate::index::SessionScopeKey>> {
        self.search_scopes(project, grouping, cwd, |key, _| Ok(key))
    }

    /// As [`Self::query_search_scopes`], with the machine that each session is on.
    pub(crate) fn query_machine_search_scopes(
        &self,
        project: Option<&str>,
        grouping: ProjectGrouping,
        cwd: Option<&str>,
    ) -> Result<Vec<(String, crate::index::SessionScopeKey)>> {
        self.search_scopes(project, grouping, cwd, |key, row| Ok((row.get(3)?, key)))
    }

    fn search_scopes<T>(
        &self,
        project: Option<&str>,
        grouping: ProjectGrouping,
        cwd: Option<&str>,
        scope: impl Fn(crate::index::SessionScopeKey, &rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>> {
        let (mut predicate, mut values) =
            session_selection_sql(None, None, cwd, None, None, &[], None, None, &self.tags);
        if let Some(project) = project {
            predicate.push_str(if predicate.is_empty() {
                " WHERE "
            } else {
                " AND "
            });
            predicate.push_str(&format!("{} = ?", project_sql(grouping)));
            values.push(rusqlite::types::Value::Text(project.to_string()));
        }
        let mut statement = self.conn.prepare(&format!(
            "select source, session_id, source_path, {} from sessions{predicate}",
            self.machine_sql()
        ))?;
        let rows = statement.query_map(params_from_iter(values), |row| {
            let source: String = row.get(0)?;
            let key = crate::index::SessionScopeKey {
                source: SourceKind::from_label(&source).unwrap_or(SourceKind::Claude),
                session_id: row.get(1)?,
                source_path: row.get(2)?,
            };
            scope(key, row)
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Count exactly the same identities and predicates as session listing, without detail rows.
    #[allow(clippy::too_many_arguments)]
    pub fn count_sessions_selected(
        &self,
        source: Option<SourceFilter>,
        project: Option<&str>,
        cwd: Option<&str>,
        since_ms: Option<u64>,
        kind: Option<SessionKindFilter>,
        session_id: Option<&str>,
        source_path: Option<&str>,
        profile: Option<&str>,
    ) -> Result<u64> {
        let (predicate, values) = session_selection_sql(
            source,
            project.map(|project| (project, self.selection_grouping)),
            cwd,
            since_ms,
            kind,
            session_id.as_slice(),
            source_path,
            profile,
            &self.tags,
        );
        let Some(profile) = profile else {
            return Ok(self.conn.query_row(
                &format!("SELECT count(*) FROM sessions{predicate}"),
                params_from_iter(values),
                |row| row.get(0),
            )?);
        };
        let mut stmt = self
            .conn
            .prepare(&format!("SELECT source_path FROM sessions{predicate}"))?;
        let mut count = 0;
        for path in stmt.query_map(params_from_iter(values), |row| row.get::<_, String>(0))? {
            count +=
                u64::from(session_profile(SourceKind::Claude, &path?).as_deref() == Some(profile));
        }
        Ok(count)
    }

    /// Count indexed identities using canonical whole-session origin metadata.
    /// A missing row is distinct from a known primary session with a NULL kind. `machine` is
    /// whose sessions they are, in a store that lists those of several machines.
    pub fn count_session_scopes(
        &self,
        machine: Option<&str>,
        scopes: &HashSet<(SourceKind, String, String)>,
        kind: SessionKindFilter,
    ) -> Result<Option<u64>> {
        if kind == SessionKindFilter::All {
            return Ok(Some(scopes.len() as u64));
        }
        let mut stmt = self.conn.prepare(&format!(
            "SELECT conversation_kind FROM sessions
             WHERE source = ?1 AND session_id = ?2 AND source_path = ?3 AND {} IS ?4",
            self.machine_sql()
        ))?;
        let mut count = 0;
        for (source, session_id, source_path) in scopes {
            let metadata = stmt
                .query_row(
                    params![source.storage_label(), session_id, source_path, machine],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?;
            let Some(metadata) = metadata else {
                return Ok(None);
            };
            if kind.matches_kind(metadata.as_deref().filter(|value| !value.is_empty())) {
                count += 1;
            }
        }
        Ok(Some(count))
    }

    /// Stored conversation kind for one exact session identity, if the
    /// analytics cache has a row for it. Search-result grouping uses this
    /// complete-session truth so a session is never classified from only
    /// the matched records; missing rows yield `None` and callers fall
    /// back to hit-derived kinds.
    pub fn session_conversation_kind(
        &self,
        source: &str,
        session_id: &str,
        source_path: &str,
    ) -> Option<String> {
        self.conn
            .query_row(
                "SELECT conversation_kind FROM sessions
                 WHERE source = ?1 AND session_id = ?2 AND source_path = ?3",
                params![source, session_id, source_path],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .ok()
            .flatten()
            .flatten()
            .filter(|kind| !kind.is_empty())
    }

    /// Kind and parent link of one stored transcript.
    pub fn session_lineage(
        &self,
        source: &str,
        session_id: &str,
        source_path: &str,
    ) -> Option<SessionLineage> {
        self.lineage_row(
            "SELECT source_path, conversation_kind, parent_session_id FROM sessions
             WHERE source = ?1 AND session_id = ?2 AND source_path = ?3",
            params![source, session_id, source_path],
        )
    }

    /// Kind and parent link of a session known only by id, as a child's parent
    /// link names it. A main transcript wins over other transcripts sharing the
    /// id, then the most recently active one.
    pub fn session_lineage_by_id(&self, source: &str, session_id: &str) -> Option<SessionLineage> {
        self.lineage_row(
            "SELECT source_path, conversation_kind, parent_session_id FROM sessions
             WHERE source = ?1 AND session_id = ?2
             ORDER BY (conversation_kind IS NULL OR conversation_kind IN ('', 'main')) DESC,
                      last_at DESC, source_path
             LIMIT 1",
            params![source, session_id],
        )
    }

    fn lineage_row(&self, sql: &str, params: impl rusqlite::Params) -> Option<SessionLineage> {
        let non_empty = |value: Option<String>| value.filter(|value| !value.is_empty());
        self.conn
            .query_row(sql, params, |row| {
                Ok(SessionLineage {
                    source_path: row.get(0)?,
                    conversation_kind: non_empty(row.get(1)?),
                    parent_session_id: non_empty(row.get(2)?),
                })
            })
            .optional()
            .ok()
            .flatten()
    }

    /// Aggregate in SQLite rather than materializing every session in the client.
    /// One stored row is one (source, session_id, source_path) session identity.
    /// Match repository grouping and the default regular-session filter.
    pub fn query_project_summaries(
        &self,
        source: Option<SourceFilter>,
    ) -> Result<Vec<ProjectSummary>> {
        let mut sql = format!(
            "with project_sessions as (
                select {project} as project,
                       last_at
                from sessions
                where (conversation_kind is null or conversation_kind != 'guardian_review')",
            project = *REPOSITORY_PROJECT_SQL,
        );
        let mut values: Vec<rusqlite::types::Value> = Vec::new();
        for tag in &self.tags {
            sql.push_str(&format!(" and {}", *TAG_FILTER_SQL));
            values.push(rusqlite::types::Value::Text(tag.clone()));
        }
        if let Some(source) = source {
            let labels = source.storage_labels();
            let placeholders = std::iter::repeat_n("?", labels.len())
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(" and source in ({placeholders})"));
            values.extend(
                labels
                    .iter()
                    .map(|label| rusqlite::types::Value::Text((*label).to_string())),
            );
        }
        sql.push_str(
            ")
             select project, count(*) as session_count,
                    max(case when last_at > 0 then last_at end) as last_at
             from project_sessions
             group by project
             order by last_at desc, project asc",
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(values), |row| {
            Ok(ProjectSummary {
                project: row.get(0)?,
                session_count: row.get(1)?,
                last_at: row.get(2)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn query_projects(
        &self,
        source: Option<SourceFilter>,
        grouping: ProjectGrouping,
    ) -> Result<Vec<String>> {
        let project_expr = project_sql(grouping);
        let mut sql = format!("SELECT DISTINCT {project_expr} FROM sessions");
        let mut clauses = Vec::new();
        let mut values: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(source) = source {
            let labels = source.storage_labels();
            let placeholders = std::iter::repeat_n("?", labels.len())
                .collect::<Vec<_>>()
                .join(", ");
            clauses.push(format!("source IN ({placeholders})"));
            values.extend(
                labels
                    .iter()
                    .map(|label| rusqlite::types::Value::Text((*label).to_string())),
            );
        }
        push_tag_clauses(&self.tags, &mut clauses, &mut values);
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(values), |row| row.get::<_, String>(0))?;
        let mut projects = Vec::new();
        for row in rows {
            let project = display_project_name(&row?);
            if !project.is_empty() {
                projects.push(project);
            }
        }
        projects.sort_by(|left, right| {
            match (
                left.as_str() == UNFILED_PROJECT,
                right.as_str() == UNFILED_PROJECT,
            ) {
                (true, false) => std::cmp::Ordering::Less,
                (false, true) => std::cmp::Ordering::Greater,
                _ => left.cmp(right),
            }
        });
        projects.dedup();
        Ok(projects)
    }

    pub fn query_source_timestamps(&self, since_ms: Option<u64>) -> Result<Vec<(SourceKind, u64)>> {
        self.query_source_timestamps_filtered(
            None,
            since_ms,
            None,
            None,
            ProjectGrouping::Flat,
            None,
        )
    }

    pub fn query_source_timestamps_filtered(
        &self,
        source: Option<SourceFilter>,
        since_ms: Option<u64>,
        until_ms: Option<u64>,
        project: Option<&str>,
        grouping: ProjectGrouping,
        kind: Option<SessionKindFilter>,
    ) -> Result<Vec<(SourceKind, u64)>> {
        let mut sql = String::from("SELECT source, last_at FROM sessions");
        let mut clauses = Vec::new();
        let mut values: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(source) = source {
            let labels = source.storage_labels();
            let placeholders = std::iter::repeat_n("?", labels.len())
                .collect::<Vec<_>>()
                .join(", ");
            clauses.push(format!("source IN ({placeholders})"));
            values.extend(
                labels
                    .iter()
                    .map(|label| rusqlite::types::Value::Text((*label).to_string())),
            );
        }
        if let Some(since_ms) = since_ms {
            clauses.push("last_at >= ?".to_string());
            values.push(rusqlite::types::Value::Integer(since_ms as i64));
        }
        if let Some(until_ms) = until_ms {
            clauses.push("last_at <= ?".to_string());
            values.push(rusqlite::types::Value::Integer(until_ms as i64));
        }
        if let Some(project) = project {
            let project_expr = project_sql(grouping);
            clauses.push(format!("{project_expr} = ?"));
            values.push(rusqlite::types::Value::Text(project.to_string()));
        }
        if let Some(kind) = kind {
            match kind {
                SessionKindFilter::Primary => {
                    clauses.push(
                        "(conversation_kind IS NULL OR conversation_kind = 'main')".to_string(),
                    );
                }
                SessionKindFilter::Subagent => {
                    clauses.push(
                        "conversation_kind IS NOT NULL AND conversation_kind NOT IN ('main', 'guardian_review')".to_string(),
                    );
                }
                SessionKindFilter::Regular => {
                    clauses.push(
                        "(conversation_kind IS NULL OR conversation_kind != 'guardian_review')"
                            .to_string(),
                    );
                }
                SessionKindFilter::All => {}
            }
        }
        push_tag_clauses(&self.tags, &mut clauses, &mut values);
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(values), |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?.max(0) as u64,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (label, ts) = row?;
            if let Some(kind) = SourceKind::from_label(&label) {
                out.push((kind, ts));
            }
        }
        Ok(out)
    }

    pub fn query_source_labels(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare("SELECT DISTINCT source FROM sessions")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        out.sort();
        Ok(out)
    }

    pub fn query_project_timestamps(
        &self,
        source: Option<SourceFilter>,
        since_ms: Option<u64>,
        grouping: ProjectGrouping,
    ) -> Result<Vec<(String, u64)>> {
        let project_expr = project_sql(grouping);
        let mut sql = format!("SELECT {project_expr}, last_at FROM sessions");
        let mut clauses = Vec::new();
        let mut values: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(source) = source {
            let labels = source.storage_labels();
            let placeholders = std::iter::repeat_n("?", labels.len())
                .collect::<Vec<_>>()
                .join(", ");
            clauses.push(format!("source IN ({placeholders})"));
            values.extend(
                labels
                    .iter()
                    .map(|label| rusqlite::types::Value::Text((*label).to_string())),
            );
        }
        if let Some(since_ms) = since_ms {
            clauses.push("last_at >= ?".to_string());
            values.push(rusqlite::types::Value::Integer(since_ms as i64));
        }
        push_tag_clauses(&self.tags, &mut clauses, &mut values);
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY last_at");
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(values), |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?.max(0) as u64,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (project, last_at) = row?;
            out.push((display_project_name(&project), last_at));
        }
        Ok(out)
    }

    pub fn project_for_session(
        &self,
        source: SourceKind,
        session_id: &str,
        source_path: &str,
        grouping: ProjectGrouping,
    ) -> Result<Option<String>> {
        let display_expr = project_sql(grouping);
        let project: Option<String> = self
            .conn
            .query_row(
                &format!(
                    "SELECT {display_expr} FROM sessions
                     WHERE source = ?1 AND session_id = ?2 AND source_path = ?3"
                ),
                params![source.storage_label(), session_id, source_path],
                |row| row.get(0),
            )
            .optional()?;
        Ok(project.map(|project| display_project_name(&project)))
    }

    /// As [`Self::project_for_session`], for a session on one of the machines listed here.
    pub(crate) fn project_on_machine(
        &self,
        machine: &str,
        record: &Record,
        grouping: ProjectGrouping,
    ) -> Result<Option<String>> {
        let mut statement = self.conn.prepare_cached(&format!(
            "SELECT {} FROM sessions
             WHERE source = ?1 AND session_id = ?2 AND source_path = ?3 AND {} = ?4",
            project_sql(grouping),
            self.machine_sql()
        ))?;
        let session = params![
            record.source.storage_label(),
            record.session_id,
            record.source_path,
            machine
        ];
        let project: Option<String> = statement.query_row(session, |row| row.get(0)).optional()?;
        Ok(project.map(|project| display_project_name(&project)))
    }

    /// User tags (own and inherited) for each requested session that has any.
    pub fn query_session_tags(
        &self,
        sessions: &[(SourceKind, String, String)],
    ) -> Result<HashMap<(SourceKind, String, String), Vec<String>>> {
        let mut out = HashMap::new();
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {} FROM sessions WHERE source = ?1 AND session_id = ?2 AND source_path = ?3",
            *SESSION_TAGS_SQL
        ))?;
        for key in sessions {
            let tags = stmt
                .query_row(params![key.0.storage_label(), key.1, key.2], |row| {
                    row.get::<_, Option<String>>(0)
                })
                .optional()?
                .flatten();
            let tags = split_tags(tags);
            if !tags.is_empty() {
                out.insert(key.clone(), tags);
            }
        }
        Ok(out)
    }

    pub fn query_session_projects(
        &self,
        sessions: &[(SourceKind, String, String)],
        grouping: ProjectGrouping,
    ) -> Result<HashMap<(SourceKind, String, String), String>> {
        if sessions.is_empty() {
            return Ok(HashMap::new());
        }
        let display_expr = project_sql(grouping);
        let conditions = std::iter::repeat_n(
            "(source = ? AND session_id = ? AND source_path = ?)",
            sessions.len(),
        )
        .collect::<Vec<_>>()
        .join(" OR ");
        let mut stmt = self.conn.prepare(&format!(
            "SELECT source, session_id, source_path, {display_expr}
             FROM sessions WHERE {conditions}"
        ))?;
        let values = sessions
            .iter()
            .flat_map(|(source, session_id, source_path)| {
                [
                    rusqlite::types::Value::Text(source.storage_label().to_string()),
                    rusqlite::types::Value::Text(session_id.clone()),
                    rusqlite::types::Value::Text(source_path.clone()),
                ]
            });
        let rows = stmt.query_map(params_from_iter(values), |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?;
        let mut projects = HashMap::new();
        for row in rows {
            let (source, session_id, source_path, project) = row?;
            let Some(source) = SourceKind::from_label(&source) else {
                continue;
            };
            projects.insert(
                (source, session_id, source_path),
                display_project_name(&project),
            );
        }
        Ok(projects)
    }
}

impl AnalyticsWriter {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::with_repositories(path, Arc::new(RepositoryResolver::default()))
    }

    pub(crate) fn with_repositories(
        path: impl AsRef<Path>,
        repositories: Arc<RepositoryResolver>,
    ) -> Result<Self> {
        Ok(Self {
            store: AnalyticsStore::open(path)?,
            sessions: HashMap::new(),
            metadata_cache: HashMap::new(),
            repositories,
            cwd_overrides: HashMap::new(),
            encoded_project_dirs: HashMap::new(),
            codex_checkpoints: HashMap::new(),
        })
    }

    pub fn clear(&self) -> Result<()> {
        self.store.clear()
    }

    pub fn delete_source_path(&self, source_path: &str) -> Result<()> {
        self.store.delete_source_path(source_path)
    }

    pub fn delete_session_scope(&self, scope: &SessionScope) -> Result<()> {
        self.store.delete_session_scope(scope)
    }

    pub(crate) fn set_codex_metadata_checkpoint(
        &mut self,
        source_path: String,
        offset: u64,
        metadata_offsets: Vec<u64>,
    ) {
        self.codex_checkpoints
            .insert(source_path, (offset, metadata_offsets));
    }

    pub fn set_session_cwd(
        &mut self,
        source: SourceKind,
        source_path: &str,
        session_id: &str,
        cwd: &str,
    ) {
        self.cwd_overrides.insert(
            SessionKey {
                source,
                session_id: session_id.to_string(),
                source_path: source_path.to_string(),
            },
            cwd.to_string(),
        );
    }

    pub fn record(&mut self, record: &Record) -> Result<()> {
        let key = SessionKey {
            source: record.source,
            session_id: record.session_id.clone(),
            source_path: record.source_path.clone(),
        };
        let entry = self
            .sessions
            .entry(key.clone())
            .or_insert_with(|| SessionAccumulator {
                key,
                project: record.project.clone(),
                started_at: record.ts,
                last_at: record.ts,
                message_count: 0,
                first_user_text: None,
                first_user_order: None,
                conversation_kind: None,
                parent_session_id: None,
            });
        if record.ts < entry.started_at {
            entry.started_at = record.ts;
        }
        if record.ts >= entry.last_at {
            entry.last_at = record.ts;
            if !record.project.is_empty() {
                entry.project = record.project.clone();
            }
        }
        entry.message_count = entry.message_count.saturating_add(1);
        if entry.parent_session_id.is_none()
            && let Some(parent) = record.links.parent_session_id.as_deref()
            && !parent.is_empty()
            && parent != record.session_id
        {
            entry.parent_session_id = Some(parent.to_string());
        }
        let order = (record.turn_id, record.ts, record.doc_id);
        if entry
            .first_user_order
            .is_none_or(|previous| order < previous)
            && record.role == "user"
            && !record.text.trim().is_empty()
            && !sanitize_label(&record.text).is_empty()
        {
            entry.first_user_text = Some(record.text.clone());
            entry.first_user_order = Some(order);
        }
        // Prefer an explicit "main" over per-record non-main kinds: Pi and
        // OpenClaw stamp compaction/branch on entries inside otherwise-main
        // sessions, and Claude stamps sidechain lines the same way. A session
        // is non-interactive only when no record claims it as main.
        if let Some(kind) = record.links.conversation_kind.clone()
            && !kind.is_empty()
            && (entry.conversation_kind.is_none() || kind == "main")
        {
            entry.conversation_kind = Some(kind);
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.prepare().commit(&[], &[])
    }

    pub(crate) fn prepare(&mut self) -> PreparedAnalytics<'_> {
        crate::profiling::span!("analytics.prepare");
        let pending = self.sessions.values().cloned().collect::<Vec<_>>();
        let mut opencode_cache = OpencodeLookupCache::default();
        let rows = pending
            .into_iter()
            .map(|session| {
                let metadata = self.resolve_metadata(&session.key);
                let label = extract_session_label(
                    session.key.source,
                    &session.key.source_path,
                    &session.key.session_id,
                    session.first_user_text.as_deref(),
                    metadata.cwd.as_deref(),
                    &mut opencode_cache,
                );
                let conversation_kind = infer_session_kind(
                    session.key.source,
                    &session.key.source_path,
                    &session.key.session_id,
                    session.conversation_kind.as_deref(),
                    metadata.cwd.as_deref(),
                    session.first_user_text.as_deref(),
                    &mut opencode_cache,
                );
                PreparedSession {
                    session,
                    metadata,
                    label,
                    conversation_kind,
                }
            })
            .collect();
        PreparedAnalytics { writer: self, rows }
    }

    fn resolve_metadata(&mut self, key: &SessionKey) -> SessionMetadata {
        crate::profiling::span!("analytics.resolve_metadata");
        if let Some(cached) = self.metadata_cache.get(key) {
            return cached.clone();
        }
        let metadata = self.resolve_uncached_metadata(key);
        self.metadata_cache.insert(key.clone(), metadata.clone());
        metadata
    }

    fn resolve_uncached_metadata(&mut self, key: &SessionKey) -> SessionMetadata {
        let cwd = self.cwd_overrides.get(key).cloned().or_else(|| {
            if key.source == SourceKind::Codex
                && let Some((offset, metadata_offsets)) =
                    self.codex_checkpoints.get(&key.source_path)
            {
                crate::sources::codex::cwd_with_metadata_checkpoint(
                    Path::new(&key.source_path),
                    *offset,
                    metadata_offsets,
                )
                .ok()
                .flatten()
                .map(|path| path.to_string_lossy().into_owned())
            } else {
                resolve_session_cwd_from_parts(key.source, &key.source_path, &key.session_id)
            }
        });
        let mut unmatched = None;
        let cwd = cwd.or_else(|| {
            let found = self.claude_project_dir_cwd(key)?;
            if !found.exact {
                unmatched = Some(found.remainder);
            }
            Some(found.path.to_string_lossy().into_owned())
        });
        let Some(cwd) = cwd else {
            return SessionMetadata {
                resolution_status: "no-cwd".to_string(),
                ..SessionMetadata::default()
            };
        };
        // Windows transcripts can record an 8.3 alias for an existing directory. Scope
        // arguments already resolve aliases, so store the resolved path for matching too.
        #[cfg(windows)]
        let cwd = std::fs::canonicalize(&cwd)
            .ok()
            .and_then(|path| path.into_os_string().into_string().ok())
            .unwrap_or(cwd);
        let mut git = GitMetadata::from(self.repositories.resolve(Path::new(&cwd)));
        if key.source == SourceKind::Kiro && git.repo_project.is_none() && !Path::new(&cwd).exists()
        {
            git.repo_project = Path::new(&cwd)
                .file_name()
                .and_then(|name| name.to_str())
                .map(str::to_owned);
            if git.repo_project.is_some() {
                git.status = "path-fallback".to_string();
            }
        }
        if let Some(remainder) = unmatched {
            if git.repo_project.is_none()
                || !prefix_stays_in_repository(
                    &self.repositories,
                    Path::new(&cwd),
                    &remainder,
                    &git,
                )
            {
                return SessionMetadata {
                    resolution_status: "no-cwd".to_string(),
                    ..SessionMetadata::default()
                };
            }
            git.status = "project-dir-prefix".to_string();
        }
        SessionMetadata {
            cwd: Some(cwd),
            git_root: git.git_root,
            git_common_dir: git.git_common_dir,
            repo_project: git.repo_project,
            resolution_status: git.status,
        }
    }
}

impl AnalyticsWriter {
    /// The directory a Claude transcript's encoded project directory names, or its longest
    /// existing prefix, for a transcript without a recorded cwd, such as one Claude Code
    /// has since deleted. A prefix is filed only as [`prefix_stays_in_repository`] allows.
    fn claude_project_dir_cwd(
        &mut self,
        key: &SessionKey,
    ) -> Option<crate::sources::claude::ProjectDirMatch> {
        if key.source != SourceKind::Claude {
            return None;
        }
        let encoded = crate::sources::claude::encoded_project_dir(Path::new(&key.source_path))?;
        self.encoded_project_dirs
            .entry(encoded.to_string())
            .or_insert_with(|| crate::sources::claude::directory_for_encoded_project(encoded))
            .clone()
    }
}

/// Whether every directory the unmatched `remainder` of a Claude project directory name
/// could name, as a child of `matched` or a sibling extending its name, lies in the
/// repository `matched` resolved to, so its session cannot belong to another repository:
///
/// - `matched`'s parent resolves to the same repository (the same common directory): the
///   siblings `sub-x` and `sub.x` sit in that parent, so they lie in the repository as the
///   children `sub/x` do. This holds strictly below a worktree root, and at the root of a
///   linked worktree stored inside its repository, such as `.worktrees/feat` or
///   `.claude/worktrees/x`;
/// - `matched` is a worktree root whose parent is no repository or another one, such as a
///   main repository root or a linked worktree stored outside its repository, and
///   `remainder` starts with `--`, naming a dot-directory child such as `.worktrees/feat`:
///   a sibling would have to be named like `foo-.worktrees`.
///
/// Common directories and `git_root` are stored canonicalized, and `matched` is compared
/// canonicalized. A bare repository has no worktree to contain the remainder. Outside a
/// repository a project can only come from a `.claude` or `.codex` worktree path hint,
/// which is accepted as is.
fn prefix_stays_in_repository(
    repositories: &RepositoryResolver,
    matched: &Path,
    remainder: &str,
    git: &GitMetadata,
) -> bool {
    let Some(common_dir) = git.git_common_dir.as_deref().map(Path::new) else {
        return true;
    };
    let Some(root) = git.git_root.as_deref().map(Path::new) else {
        return false;
    };
    let parent_in_same_repository = matched.parent().is_some_and(|parent| {
        matches!(
            repositories.resolve(parent),
            RepositoryResolution::Found(facts) if facts.common_dir == common_dir
        )
    });
    let dot_child_of_root =
        remainder.starts_with("--") && matched.canonicalize().is_ok_and(|matched| matched == root);
    parent_in_same_repository || dot_child_of_root
}

fn delete_path(conn: &Connection, source_path: &str) -> Result<()> {
    crate::profiling::span!("analytics.delete_path");
    crate::profiling::count!("analytics.delete_path.calls", 1);
    let _rows_deleted = conn.execute(
        "DELETE FROM sessions WHERE source_path = ?1",
        params![source_path],
    )?;
    crate::profiling::count!("analytics.delete_path.rows", _rows_deleted);
    Ok(())
}

fn delete_scope(conn: &Connection, scope: &SessionScope) -> Result<()> {
    crate::profiling::span!("analytics.delete_scope");
    crate::profiling::count!("analytics.delete_scope.calls", 1);
    let _rows_deleted = conn.execute(
        "DELETE FROM sessions WHERE source = ?1 AND source_path = ?2 AND session_id = ?3",
        params![
            SourceKind::Opencode.storage_label(),
            scope.source_path,
            scope.session_id
        ],
    )?;
    crate::profiling::count!("analytics.delete_scope.rows", _rows_deleted);
    Ok(())
}

struct PreparedSession {
    session: SessionAccumulator,
    metadata: SessionMetadata,
    label: Option<String>,
    conversation_kind: Option<String>,
}

pub(crate) struct PreparedAnalytics<'a> {
    writer: &'a mut AnalyticsWriter,
    rows: Vec<PreparedSession>,
}

impl PreparedAnalytics<'_> {
    pub(crate) fn commit(self, delete_paths: &[String], scopes: &[SessionScope]) -> Result<()> {
        self.commit_inner(delete_paths, scopes, false)
    }

    fn replace_all_and_mark_complete(self) -> Result<()> {
        self.commit_inner(&[], &[], true)
    }

    fn commit_inner(
        self,
        delete_paths: &[String],
        scopes: &[SessionScope],
        replace_all: bool,
    ) -> Result<()> {
        crate::profiling::span!("analytics.persist");
        if self.rows.is_empty() && delete_paths.is_empty() && scopes.is_empty() && !replace_all {
            return Ok(());
        }
        let tx = self.writer.store.conn.transaction()?;
        if replace_all {
            tx.execute("DELETE FROM sessions", [])?;
        }
        for scope in scopes {
            delete_scope(&tx, scope)?;
        }
        for path in delete_paths {
            delete_path(&tx, path)?;
        }
        {
            let mut stmt = tx.prepare(r#"
                INSERT INTO sessions(
                    source, session_id, source_path, project, cwd, git_root, git_common_dir,
                    repo_project, started_at, last_at, message_count, resolution_status,
                    label, conversation_kind, parent_session_id
                )
                VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
                ON CONFLICT(source, session_id, source_path) DO UPDATE SET
                    project = excluded.project,
                    cwd = excluded.cwd,
                    git_root = excluded.git_root,
                    git_common_dir = excluded.git_common_dir,
                    repo_project = excluded.repo_project,
                    started_at = MIN(sessions.started_at, excluded.started_at),
                    last_at = MAX(sessions.last_at, excluded.last_at),
                    message_count = sessions.message_count + excluded.message_count,
                    resolution_status = excluded.resolution_status,
                    -- The stored label/kind describe the session's opening and
                    -- survive incremental deltas, which only see mid-session
                    -- records. Corrections flow through parser-version bumps,
                    -- which delete the row first (delete_first) and recompute.
                    label = COALESCE(sessions.label, excluded.label),
                    conversation_kind = COALESCE(sessions.conversation_kind, excluded.conversation_kind),
                    parent_session_id = COALESCE(sessions.parent_session_id, excluded.parent_session_id)
                "#)?;
            for PreparedSession {
                session,
                metadata,
                label,
                conversation_kind,
            } in self.rows
            {
                stmt.execute(params![
                    session.key.source.storage_label(),
                    session.key.session_id,
                    session.key.source_path,
                    session.project,
                    metadata.cwd,
                    metadata.git_root,
                    metadata.git_common_dir,
                    metadata.repo_project,
                    session.started_at as i64,
                    session.last_at as i64,
                    session.message_count as i64,
                    metadata.resolution_status,
                    label,
                    conversation_kind,
                    session.parent_session_id,
                ])?;
            }
        }
        if replace_all {
            tx.execute(
                "INSERT INTO meta(key, value) VALUES('analytics_complete', '1')
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                [],
            )?;
        }
        tx.commit()?;
        self.writer.sessions.clear();
        Ok(())
    }
}

#[derive(Clone, Default)]
struct GitMetadata {
    git_root: Option<String>,
    git_common_dir: Option<String>,
    repo_project: Option<String>,
    status: String,
}

impl From<RepositoryResolution> for GitMetadata {
    fn from(resolution: RepositoryResolution) -> Self {
        let project = resolution.project().map(str::to_owned);
        match resolution {
            RepositoryResolution::Found(facts) => Self {
                git_root: facts
                    .worktree
                    .map(|path| path.to_string_lossy().into_owned()),
                git_common_dir: Some(facts.common_dir.to_string_lossy().into_owned()),
                status: if project.is_some() {
                    "ok"
                } else {
                    "git-partial"
                }
                .to_owned(),
                repo_project: project,
            },
            _ => Self {
                status: if project.is_some() {
                    "path-fallback"
                } else {
                    "not-git"
                }
                .to_owned(),
                repo_project: project,
                ..Self::default()
            },
        }
    }
}

#[cfg(test)]
fn git_metadata_for_cwd(cwd: &str) -> GitMetadata {
    RepositoryResolver::default().resolve(Path::new(cwd)).into()
}

pub(crate) fn repository_project_for_cwd(cwd: &str) -> Option<String> {
    RepositoryResolver::default()
        .resolve(Path::new(cwd))
        .project()
        .map(str::to_owned)
}

fn display_project_name(project: &str) -> String {
    decode_encoded_project_path(project).unwrap_or_else(|| project.to_string())
}

fn decode_encoded_project_path(project: &str) -> Option<String> {
    let trimmed = project.trim_matches('-');
    let lower = trimmed.to_lowercase();
    if !(lower.starts_with("users-") || lower.starts_with("home-") || lower.contains("-users-")) {
        return None;
    }
    let parts: Vec<&str> = trimmed.split('-').filter(|part| !part.is_empty()).collect();
    if parts.len() < 3 {
        return None;
    }

    if let Some(home) = home_relative_encoded_path(&parts) {
        return Some(home);
    }

    if parts[0].eq_ignore_ascii_case("home") {
        let tail = parts.get(2..)?;
        if tail.is_empty() {
            return None;
        }
        return Some(encoded_tail_display(tail));
    }

    let users_idx = parts
        .iter()
        .position(|part| part.eq_ignore_ascii_case("Users"))?;
    let tail = parts.get(users_idx + 2..)?;
    if tail.is_empty() {
        return None;
    }
    Some(encoded_tail_display(tail))
}

fn home_relative_encoded_path(parts: &[&str]) -> Option<String> {
    let home = std::env::var("HOME").ok()?;
    let mut home_parts = Path::new(&home)
        .components()
        .filter_map(|component| component.as_os_str().to_str())
        .filter(|part| !part.is_empty());
    let home_parent = home_parts.next_back()?;
    let users_idx = parts
        .iter()
        .position(|part| part.eq_ignore_ascii_case("Users"))?;
    if parts.get(users_idx + 1)? != &home_parent {
        return None;
    }
    let tail = parts.get(users_idx + 2..)?;
    if tail.is_empty() {
        return None;
    }
    Some(encoded_tail_display(tail))
}

fn encoded_tail_display(tail: &[&str]) -> String {
    if tail.len() == 1 {
        return format!("~/{}", tail[0]);
    }
    let common_dirs = [
        "projects",
        "code",
        "repos",
        "src",
        "dev",
        "work",
        "documents",
    ];
    if common_dirs.contains(&tail[0].to_lowercase().as_str()) && tail.len() > 1 {
        return tail[1..].join("-");
    }
    tail.join("-")
}

fn resolve_session_cwd_from_parts(
    source: SourceKind,
    source_path: &str,
    session_id: &str,
) -> Option<String> {
    if source == SourceKind::Opencode && crate::sources::opencode::is_database_path(source_path) {
        return crate::sources::opencode::enumerate_sessions(Path::new(source_path))
            .ok()?
            .into_iter()
            .find(|session| session.id == session_id)
            .map(|session| session.directory);
    }
    if source == SourceKind::Copilot
        && let Some(cwd) = resolve_copilot_workspace_cwd(source_path)
    {
        return Some(cwd);
    }
    if source == SourceKind::Grok
        && let Some(cwd) = crate::sources::grok::session_cwd(Path::new(source_path))
    {
        return Some(cwd);
    }
    if source == SourceKind::Jcode
        && let Some(cwd) = crate::sources::jcode::cwd_from_jcode_session(Path::new(source_path))
    {
        return Some(cwd.to_string_lossy().to_string());
    }
    if source == SourceKind::Kiro {
        return crate::sources::kiro::session_cwd(Path::new(source_path));
    }
    if source == SourceKind::Kimi {
        return crate::sources::kimi::session_cwd(Path::new(source_path));
    }
    if source == SourceKind::Muse
        && let Some(cwd) = crate::sources::muse::cwd_from_muse_session(Path::new(source_path))
    {
        return Some(cwd.to_string_lossy().to_string());
    }
    if source == SourceKind::Antigravity
        && let Some(cwd) = crate::sources::antigravity::session_cwd(Path::new(source_path))
    {
        return Some(cwd.to_string_lossy().to_string());
    }
    if source == SourceKind::Bob {
        // Virtual `<db>/<task_id>` paths cannot be opened as transcripts.
        return crate::sources::bob::session_cwd(Path::new(source_path))
            .map(|cwd| cwd.to_string_lossy().to_string());
    }
    if source == SourceKind::Zcode
        && let Some(cwd) = crate::sources::zcode::session_cwd(Path::new(source_path), session_id)
    {
        return Some(cwd.to_string_lossy().to_string());
    }
    if source == SourceKind::Kilocode
        && let Some(cwd) = crate::sources::kilocode::session_cwd(Path::new(source_path), session_id)
    {
        return Some(cwd.to_string_lossy().to_string());
    }
    if source == SourceKind::OpenClaw {
        return crate::sources::session_cwd(source, Path::new(source_path), session_id);
    }
    if source == SourceKind::Goose
        && let Some(cwd) = crate::sources::goose::session_cwd(Path::new(source_path), session_id)
    {
        return Some(cwd.to_string_lossy().to_string());
    }
    let reader = crate::sources::common::open_lines(Path::new(source_path)).ok()?;
    let mut fallback: Option<String> = None;
    for line in std::io::BufRead::lines(reader).map_while(std::result::Result::ok) {
        let value: serde_json::Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let cwd = value
            .get("cwd")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        if fallback.is_none() {
            fallback = cwd.clone();
        }

        let session_id_match = value
            .get("sessionId")
            .and_then(|v| v.as_str())
            .or_else(|| value.get("session_id").and_then(|v| v.as_str()))
            .map(|s| s == session_id)
            .unwrap_or(false);

        if session_id_match && cwd.is_some() {
            return cwd;
        }

        if source == SourceKind::Codex
            && value.get("type").and_then(|v| v.as_str()) == Some("session_meta")
        {
            let payload_cwd = value
                .get("payload")
                .and_then(|v| v.get("cwd"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            if payload_cwd.is_some() {
                return payload_cwd;
            }
        }

        if matches!(source, SourceKind::Pi | SourceKind::OpenClaw)
            && value.get("type").and_then(|v| v.as_str()) == Some("session")
        {
            let cwd = value
                .get("cwd")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            if cwd.is_some() {
                return cwd;
            }
        }
    }
    fallback
}

#[derive(Default)]
struct CopilotWorkspaceCwd {
    cwd: Option<String>,
    git_root: Option<String>,
}

fn resolve_copilot_workspace_cwd(source_path: &str) -> Option<String> {
    let workspace_path = Path::new(source_path).parent()?.join("workspace.yaml");
    let contents = std::fs::read_to_string(workspace_path).ok()?;
    let workspace = parse_copilot_workspace_cwd(&contents);
    workspace.cwd.or(workspace.git_root)
}

fn parse_copilot_workspace_cwd(contents: &str) -> CopilotWorkspaceCwd {
    let mut workspace = CopilotWorkspaceCwd::default();
    for line in contents.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty()
            || trimmed.starts_with('#')
            || line.chars().next().is_some_and(|c| c.is_whitespace())
        {
            continue;
        }
        let Some((key, value)) = trimmed.split_once(':') else {
            continue;
        };
        let value = value
            .trim()
            .trim_matches('"')
            .trim_matches('\'')
            .to_string();
        if value.is_empty() {
            continue;
        }
        match key.trim() {
            "cwd" => workspace.cwd = Some(value),
            "gitRoot" | "git_root" => workspace.git_root = Some(value),
            _ => {}
        }
    }
    workspace
}

#[allow(clippy::while_let_loop)]
pub fn sanitize_label(raw: &str) -> String {
    // Reference previews are context; only the explicit request following them
    // belongs in a prompt-derived title. Preserve it before collapsing lines.
    let trimmed = raw.trim_start();
    let raw = if starts_ascii_ci(trimmed, "## Referenced ChatGPT conversation:")
        || starts_ascii_ci(trimmed, "## Referenced chats with Codex:")
    {
        let mut lines = trimmed.split_inclusive('\n');
        if !lines.any(|line| line.trim().eq_ignore_ascii_case("## My request:")) {
            return String::new();
        }
        &trimmed[trimmed.len() - lines.clone().map(str::len).sum::<usize>()..]
    } else {
        raw
    };
    // Comprehensive stripping of system wrappers (case-insensitive).
    // Fast path: neither the tag stripper nor the generic unwrap can match
    // without a '<', so ordinary prose skips the owned buffer entirely and
    // goes straight to the single-allocation finish pass. This keeps the
    // per-record emptiness check in `record` cheap during index scans.
    if raw.contains('<') {
        let mut current = strip_drop_tags(raw);
        // Generic unwrap: remove any remaining <...> tags but keep inner text.
        let mut search_start = 0;
        loop {
            let Some(rel_start) = current[search_start..].find('<') else {
                break;
            };
            let start = search_start + rel_start;
            let Some(end) = current[start..].find('>') else {
                break;
            };
            let abs_end = start + end + 1;
            let after_lt = current[start + 1..].chars().next().unwrap_or(' ');
            if after_lt.is_ascii_alphabetic() || after_lt == '/' || after_lt == '!' {
                current.replace_range(start..abs_end, " ");
                search_start = start;
            } else {
                search_start = abs_end;
            }
            if current.len() > 10000 {
                break;
            }
        }
        return finish_label(&current);
    }
    finish_label(raw)
}

/// Single-allocation finish pass for `sanitize_label`: ANSI strip (borrowed
/// when there is no ESC), whitespace collapse, control-char removal, and
/// the boilerplate suppressions. Equivalent to the old
/// split-whitespace-join plus control-filter pipeline: after collapsing,
/// the only surviving whitespace is ' ', and the suppression patterns are
/// pure ASCII so `eq_ignore_ascii_case` matches `to_lowercase` + compare
/// on them without a whole-message lowercase copy.
fn finish_label(text: &str) -> String {
    let stripped;
    let no_ansi: &str = if text.contains('\x1b') {
        stripped = strip_ansi(text);
        &stripped
    } else {
        text
    };
    let mut collapsed = String::with_capacity(no_ansi.len().min(1024));
    let mut pending_space = false;
    for c in no_ansi.chars() {
        // Whitespace first: newlines/tabs are also control characters, and
        // dropping them here would glue words together ("hello\nworld" must
        // collapse to "hello world", not "helloworld").
        if c.is_whitespace() {
            pending_space = true;
            continue;
        }
        if c.is_control() {
            continue;
        }
        if pending_space && !collapsed.is_empty() {
            collapsed.push(' ');
        }
        pending_space = false;
        collapsed.push(c);
    }
    if collapsed.is_empty() {
        return String::new();
    }
    if starts_ascii_ci(&collapsed, "# agents.md")
        || starts_ascii_ci(&collapsed, "## referenced chatgpt conversation:")
        || find_ascii_ci(&collapsed, "global agent preferences").is_some()
        || starts_ascii_ci(&collapsed, "you are a reminder observer")
    {
        return String::new();
    }
    let printable = collapsed.as_str();
    if printable.chars().count() <= MAX_LABEL_CHARS {
        return printable.to_string();
    }
    // Suffix-preserving truncation: keep head and tail to preserve distinguishing suffix.
    const TAIL_LEN: usize = 40;
    let head_len = MAX_LABEL_CHARS.saturating_sub(TAIL_LEN + 1);
    let head_raw: String = printable.chars().take(head_len).collect();
    let head = if let Some(pos) = head_raw.rfind(' ') {
        if pos > 80 {
            head_raw[..pos].to_string()
        } else {
            head_raw
        }
    } else {
        head_raw
    };
    let rev_tail: String = printable.chars().rev().take(TAIL_LEN).collect();
    let tail_raw: String = rev_tail.chars().rev().collect();
    let tail = if let Some(pos) = tail_raw.find(' ') {
        tail_raw[pos + 1..].trim().to_string()
    } else {
        tail_raw.trim().to_string()
    };
    if tail.is_empty() {
        let mut out = head;
        out.push('…');
        return out;
    }
    let mut tail = tail;
    while head.chars().count() + 1 + tail.chars().count() > MAX_LABEL_CHARS {
        if let Some(pos) = tail.find(' ') {
            tail = tail[pos + 1..].trim().to_string();
        } else if tail.chars().count() > 10 {
            tail = tail.chars().skip(tail.chars().count() - 10).collect();
        } else {
            break;
        }
    }
    format!("{}…{}", head, tail)
}

/// ASCII case-insensitive substring search over the original string's bytes.
/// Tag patterns are pure ASCII, so byte-wise matching keeps every index in the
/// original string's coordinates: Unicode `to_lowercase` can shift byte
/// offsets (e.g. U+0130 folds 2 bytes into 3), which would make `replace_range`
/// or `truncate` panic on a non-char-boundary. Every match starts at a `<`
/// byte, which is always a char boundary in UTF-8.
const DROP_TAGS: &[&str] = &[
    "system-reminder",
    "command-message",
    "command-name",
    "local-command-stdout",
    "local-command-caveat",
    "local-command-output",
    "instructions",
    "environment_context",
    "cwd",
    "approval_policy",
    "shell",
    "user_instructions",
    "recommended_plugins",
    "skill",
    "user_action",
    "context",
    "task-notification",
    "task-id",
    "tool-use-id",
    "subagent_notification",
    "turn_aborted",
    "current_date",
    "timezone",
    "epoch",
    "collaboration_mode",
    "apps_instructions",
    "permissions",
    "total_tokens",
];

/// Removes every `<tag ...>...</tag>` block for the tags above, case-insensitively, in one
/// pass over the text. A block without its closing tag truncates the text at its start, as
/// the tag-by-tag stripper did. Tool results are `user` records and routinely run to hundreds
/// of kilobytes, so this runs per record during indexing.
fn strip_drop_tags(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(4096));
    let mut rest = raw;
    while let Some(lt) = rest.find('<') {
        out.push_str(&rest[..lt]);
        let after = &rest[lt + 1..];
        let Some(tag) = DROP_TAGS.iter().find(|tag| starts_ascii_ci(after, tag)) else {
            out.push('<');
            rest = after;
            continue;
        };
        let Some(open_end) = after.find('>') else {
            return out;
        };
        let body = &after[open_end + 1..];
        let close = format!("</{tag}>");
        let Some(close_at) = find_ascii_ci(body, &close) else {
            return out;
        };
        out.push(' ');
        rest = &body[close_at + close.len()..];
    }
    out.push_str(rest);
    out
}

fn find_ascii_ci(haystack: &str, needle: &str) -> Option<usize> {
    let hay = haystack.as_bytes();
    let ndl = needle.as_bytes();
    if ndl.is_empty() || hay.len() < ndl.len() {
        return None;
    }
    (0..=hay.len() - ndl.len()).find(|&i| hay[i..i + ndl.len()].eq_ignore_ascii_case(ndl))
}

/// ASCII case-insensitive prefix test. Uses `get` so a needle length that
/// lands mid-char safely returns false instead of panicking.
fn starts_ascii_ci(haystack: &str, needle: &str) -> bool {
    haystack
        .get(..needle.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(needle))
}

fn strip_ansi(input: &str) -> String {
    if !input.contains('\x1b') {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b {
            // CSI: ESC [ ... letter
            if i + 1 < bytes.len() && bytes[i + 1] == b'[' {
                i += 2;
                while i < bytes.len() && !bytes[i].is_ascii_alphabetic() {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
                continue;
            }
            // OSC: ESC ] ... BEL or ESC \
            if i + 1 < bytes.len() && bytes[i + 1] == b']' {
                i += 2;
                while i < bytes.len()
                    && bytes[i] != 0x07
                    && !(bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'\\')
                {
                    i += 1;
                }
                if i < bytes.len() && bytes[i] == 0x07 {
                    i += 1;
                } else if i + 1 < bytes.len() && bytes[i] == 0x1b {
                    i += 2;
                }
                continue;
            }
            i += 1;
            continue;
        }
        // Copy one full UTF-8 scalar value: pushing a single byte as char
        // would corrupt multi-byte sequences (e.g. emoji) into mojibake and
        // inflate char counts used by truncation. `i` always rests on a char
        // boundary here because every skipped escape sequence is pure ASCII.
        let Some(ch) = input[i..].chars().next() else {
            break;
        };
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn opencode_title_for_session(db_path: &str, session_id: &str) -> Option<String> {
    let path = Path::new(db_path);
    if !path.is_file() {
        return None;
    }
    let conn = crate::sqlite::open_read_only(path, Some(Duration::from_secs(1))).ok()?;
    let mut stmt = conn
        .prepare("SELECT title FROM session WHERE id = ?1")
        .ok()?;
    let title: Option<String> = stmt
        .query_row(params![session_id], |row| row.get(0))
        .optional()
        .ok()
        .flatten()
        .filter(|t: &String| !t.trim().is_empty());
    title
}

fn grok_title_for_session(updates_path: &str) -> Option<String> {
    let path = Path::new(updates_path);
    let parent = path.parent()?;
    let summary_path = parent.join("summary.json");
    let contents = std::fs::read_to_string(&summary_path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&contents).ok()?;
    for key in [
        "generated_title",
        "generatedTitle",
        "title",
        "session_summary",
        "sessionSummary",
        "summary",
    ] {
        if let Some(title) = value
            .get(key)
            .and_then(|v| v.as_str())
            .filter(|s: &&str| !s.trim().is_empty())
        {
            return Some(title.to_string());
        }
        if let Some(title) = value
            .pointer(&format!("/info/{key}"))
            .and_then(|v| v.as_str())
            .filter(|s: &&str| !s.trim().is_empty())
        {
            return Some(title.to_string());
        }
    }
    value
        .get("info")
        .and_then(|info| info.get("generated_title").or_else(|| info.get("title")))
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.to_string())
        .or_else(|| {
            value
                .pointer("/info/cwd")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
        })
}

fn jcode_label_from_file(path: &str) -> Option<String> {
    let contents = std::fs::read_to_string(path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&contents).ok()?;
    let messages = value.get("messages")?.as_array()?;
    for msg in messages {
        let role = msg.get("role").and_then(|v| v.as_str()).unwrap_or("");
        if role != "user" {
            continue;
        }
        let content = msg.get("content")?;
        let mut texts = Vec::new();
        if let Some(arr) = content.as_array() {
            for block in arr {
                if let Some(text) = block.get("text").and_then(|v| v.as_str()) {
                    texts.push(text.to_string());
                } else if let Some(text) = block.as_str() {
                    texts.push(text.to_string());
                }
            }
        } else if let Some(text) = content.as_str() {
            texts.push(text.to_string());
        }
        let combined = texts.join("\n");
        if combined.trim().is_empty() {
            continue;
        }
        // Skip pure <system-reminder> messages – look for next user message.
        if sanitize_label(&combined).is_empty() {
            continue;
        }
        return Some(combined);
    }
    None
}

/// Parent linkage is the only subagent signal: the `agent` column records
/// the selected agent (build/plan/custom), so a plan-mode session without
/// a parent is still interactive.
fn opencode_session_has_parent(db_path: &str, session_id: &str) -> bool {
    let path = Path::new(db_path);
    if !path.is_file() {
        return false;
    }
    let conn = match crate::sqlite::open_read_only(path, Some(Duration::from_secs(1))) {
        Ok(c) => c,
        Err(_) => return false,
    };
    let check = || -> Option<bool> {
        let mut stmt = conn
            .prepare("SELECT parent_id FROM session WHERE id = ?1")
            .ok()?;
        let parent: Option<String> = stmt
            .query_row(params![session_id], |row| row.get(0))
            .optional()
            .ok()
            .flatten();
        Some(parent.is_some_and(|p| !p.trim().is_empty()))
    };
    check().unwrap_or(false)
}

/// Memoized OpenCode source-database lookups for one flush. Titles and
/// parent links are immutable per session, so caching across the sessions
/// of a flush only collapses repeated reads of the same row.
#[derive(Default)]
struct OpencodeLookupCache {
    titles: HashMap<(String, String), Option<String>>,
    parented: HashMap<(String, String), bool>,
}

impl OpencodeLookupCache {
    fn title(&mut self, db_path: &str, session_id: &str) -> Option<String> {
        self.titles
            .entry((db_path.to_string(), session_id.to_string()))
            .or_insert_with(|| opencode_title_for_session(db_path, session_id))
            .clone()
    }

    fn has_parent(&mut self, db_path: &str, session_id: &str) -> bool {
        *self
            .parented
            .entry((db_path.to_string(), session_id.to_string()))
            .or_insert_with(|| opencode_session_has_parent(db_path, session_id))
    }
}

/// Resolve provider-owned names on the machine that owns the transcripts.
/// Keeping this in the catalog read path also handles renames and old indexes,
/// without replaying messages or changing session counts.
#[derive(Default)]
pub(crate) struct SessionTitleLookup {
    codex: HashMap<String, crate::sources::codex::SessionTitleMetadata>,
    codex_by_home: HashMap<PathBuf, HashMap<String, crate::sources::codex::SessionTitleMetadata>>,
    /// State directory holding the Claude title cache; without one, transcripts are read whole.
    state_dir: Option<PathBuf>,
    /// Opened on the first Claude title; `None` inside when it cannot be opened.
    claude_cache: std::cell::OnceCell<Option<title_cache::TitleCache>>,
}

impl SessionTitleLookup {
    pub(crate) fn new<'a>(
        sessions: impl Iterator<Item = (SourceKind, &'a String, &'a String)>,
    ) -> Self {
        use crate::sources::codex;
        let mut batches = HashMap::<_, HashSet<_>>::new();
        for (source, id, path) in sessions {
            if source == SourceKind::Codex {
                let home = codex::transcript_home(Path::new(path));
                batches.entry(home).or_default().insert(id);
            }
        }
        let mut lookup = Self::default();
        for (home, ids) in batches {
            let ids = ids.into_iter().cloned().collect::<Vec<_>>();
            if let Some(home) = home {
                let home = home.to_path_buf();
                let metadata = codex::session_title_metadata_in(std::slice::from_ref(&home), &ids);
                lookup.codex_by_home.insert(home, metadata);
            } else {
                // A flat rollout archive has no identifiable home.
                lookup.codex = codex::session_title_metadata(&ids);
            }
        }
        lookup
    }

    /// Reuse Claude titles cached in `state_dir` while their transcripts are unchanged.
    pub(crate) fn cached_in(mut self, state_dir: &Path) -> Self {
        self.state_dir = Some(state_dir.to_path_buf());
        self
    }

    fn claude_title(&self, source_path: &str, session_id: &str) -> Option<String> {
        let path = Path::new(source_path);
        let cache = self.state_dir.as_deref().and_then(|state_dir| {
            self.claude_cache
                .get_or_init(|| title_cache::TitleCache::open(state_dir))
                .as_ref()
        });
        match cache {
            Some(cache) => cache.claude_title(path, session_id),
            None => crate::sources::claude::session_title(path, session_id),
        }
    }

    pub(crate) fn resolve(
        &self,
        source: SourceKind,
        session_id: &str,
        source_path: &str,
        opening: Option<&str>,
    ) -> Option<String> {
        let codex = if source == SourceKind::Codex {
            match crate::sources::codex::transcript_home(Path::new(source_path)) {
                Some(home) => self
                    .codex_by_home
                    .get(home)
                    .and_then(|ids| ids.get(session_id)),
                None => self.codex.get(session_id),
            }
        } else {
            None
        };
        let explicit = match source {
            SourceKind::Codex => codex.and_then(|metadata| metadata.title.clone()),
            SourceKind::Claude => self.claude_title(source_path, session_id),
            _ => None,
        };
        explicit
            .as_deref()
            .and_then(nonempty_label)
            // Forked agents inherit the parent's opening prompt. Their own task
            // path is a better label when Codex has not assigned an explicit title.
            .or_else(|| {
                codex
                    .and_then(|metadata| metadata.agent_path.as_deref())
                    .and_then(human_agent_title)
            })
            .or_else(|| opening.and_then(nonempty_label))
            .or_else(|| codex.and_then(|metadata| metadata.first_user_message.clone()))
            .or_else(|| {
                (source == SourceKind::Codex)
                    .then(|| codex_assignment_title(source_path))
                    .flatten()
            })
    }
}

fn nonempty_label(text: &str) -> Option<String> {
    let title = sanitize_label(text);
    (!title.is_empty()).then_some(title)
}

fn human_agent_title(path: &str) -> Option<String> {
    let path = path.trim().strip_prefix("/root/")?;
    let words = path
        .split('/')
        .map(|part| part.replace('_', " "))
        .collect::<Vec<_>>()
        .join(" / ");
    let words = words.trim();
    let mut chars = words.chars();
    let first = chars.next()?;
    nonempty_label(&format!("{}{}", first.to_uppercase(), chars.as_str()))
}

fn codex_assignment_title(source_path: &str) -> Option<String> {
    use std::io::BufRead;
    let reader = crate::sources::common::open_lines(std::path::Path::new(source_path)).ok()?;
    for line in reader.lines().map_while(Result::ok) {
        // The task body may be encrypted; only read its public routing metadata.
        if !line.contains("agent_message") || !line.contains("NEW_TASK") {
            continue;
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        if value["type"] != "response_item" || value["payload"]["type"] != "agent_message" {
            continue;
        }
        let payload = &value["payload"];
        if payload["content"].as_array().is_some_and(|blocks| {
            blocks.iter().any(|block| {
                block["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with("Message Type: NEW_TASK\n"))
            })
        }) && let Some(title) = payload["recipient"].as_str().and_then(human_agent_title)
        {
            return Some(title);
        }
    }
    None
}

fn extract_session_label(
    source: SourceKind,
    source_path: &str,
    session_id: &str,
    first_user_text: Option<&str>,
    _cwd: Option<&str>,
    opencode: &mut OpencodeLookupCache,
) -> Option<String> {
    let raw = match source {
        SourceKind::Opencode => {
            if let Some(title) = opencode.title(source_path, session_id)
                && !title.trim().is_empty()
            {
                title
            } else {
                first_user_text?.to_string()
            }
        }
        SourceKind::Grok => {
            if let Some(title) = grok_title_for_session(source_path)
                && !title.trim().is_empty()
            {
                title
            } else {
                first_user_text?.to_string()
            }
        }
        SourceKind::Jcode => {
            if let Some(text) = jcode_label_from_file(source_path) {
                text
            } else {
                first_user_text?.to_string()
            }
        }
        SourceKind::Bob => {
            if let Some(title) =
                crate::sources::bob::session_title(Path::new(source_path), session_id)
            {
                title
            } else {
                first_user_text?.to_string()
            }
        }
        SourceKind::Zcode => {
            if let Some(title) =
                crate::sources::zcode::session_title(Path::new(source_path), session_id)
            {
                title
            } else {
                first_user_text?.to_string()
            }
        }
        SourceKind::Kilocode => {
            if let Some(title) =
                crate::sources::kilocode::session_title(Path::new(source_path), session_id)
            {
                title
            } else {
                first_user_text?.to_string()
            }
        }
        SourceKind::Chatgpt | SourceKind::ClaudeAi => {
            crate::browser_history::session_title(Path::new(source_path))
                .or_else(|| first_user_text.map(str::to_string))?
        }
        SourceKind::Goose => {
            if let Some(title) =
                crate::sources::goose::session_title(Path::new(source_path), session_id)
            {
                title
            } else {
                first_user_text?.to_string()
            }
        }
        SourceKind::Kimi => {
            if let Some(title) = crate::sources::kimi::session_title(Path::new(source_path)) {
                title
            } else {
                first_user_text?.to_string()
            }
        }
        _ => first_user_text?.to_string(),
    };
    let label = sanitize_label(&raw);
    if label.is_empty() { None } else { Some(label) }
}

fn infer_session_kind(
    source: SourceKind,
    source_path: &str,
    session_id: &str,
    initial_kind: Option<&str>,
    cwd: Option<&str>,
    first_user_text: Option<&str>,
    opencode: &mut OpencodeLookupCache,
) -> Option<String> {
    if let Some(kind) = initial_kind
        && kind != "main"
        && !kind.is_empty()
    {
        return Some(kind.to_string());
    }
    match source {
        SourceKind::Jcode => {
            // Same worker-sandbox rule as the parser: a bare /tmp cwd is
            // not evidence, only a sandbox leaf name is.
            if let Some(cwd) = cwd
                && jcode_tmp_cwd_is_worker_sandbox(cwd)
            {
                return Some("subagent".to_string());
            }
            if let Some(text) = first_user_text {
                // Shared with the jcode parser directive scan; see
                // `crate::types::jcode_text_is_subagent_directive`.
                if jcode_text_is_subagent_directive(&text.to_lowercase()) {
                    return Some("subagent".to_string());
                }
            }
        }
        SourceKind::Opencode if opencode.has_parent(source_path, session_id) => {
            // Same value the parser stores, so parse-time and backfill
            // classification can never disagree.
            return Some("fork".to_string());
        }
        // Match whole path components (like the Cursor parser's
        // `is_subagent_transcript`): a bare substring would false-positive
        // on projects such as `my-subagents-tool`.
        SourceKind::Muse | SourceKind::Claude | SourceKind::Cursor => {
            let normalized = source_path.replace('\\', "/");
            let subagent = if source == SourceKind::Claude {
                crate::sources::claude::in_subagents_directory(Path::new(&normalized))
            } else {
                normalized
                    .split('/')
                    .any(|c| c == "subagents" || c == "subagent")
            };
            if subagent {
                return Some("subagent".to_string());
            }
            // Same agent-file convention as the Claude parser's
            // `is_agent_transcript`: applies to any of these sources.
            if source == SourceKind::Claude
                && let Some(name) = normalized.rsplit('/').next()
                && name.starts_with("agent-")
                && name.ends_with(".jsonl")
            {
                return Some("subagent".to_string());
            }
        }
        SourceKind::Codex => {}
        _ => {}
    }
    Some("main".to_string())
}

pub fn analytics_path(state_dir: &Path) -> PathBuf {
    state_dir.join("analytics.sqlite")
}

/// The analytics cache lives directly in the state directory.
fn state_dir_of(analytics: &Path) -> &Path {
    analytics.parent().unwrap_or(Path::new("."))
}

pub fn rebuild_from_records(
    path: impl AsRef<Path>,
    records: impl IntoIterator<Item = Record>,
) -> Result<()> {
    let mut writer = AnalyticsWriter::open(path)?;
    for record in records {
        writer.record(&record)?;
    }
    writer.prepare().replace_all_and_mark_complete()
}

/// Portable record and explicit repository grouping fact for an evaluation snapshot.
#[derive(Deserialize)]
pub(crate) struct SnapshotRecord {
    #[serde(flatten)]
    pub record: Record,
    pub repo_project: Option<String>,
}

/// Evaluation snapshots own their session facts; do not enrich them from source files or Git.
pub(crate) fn rebuild_from_snapshot(
    path: impl AsRef<Path>,
    records: impl IntoIterator<Item = SnapshotRecord>,
) -> Result<()> {
    let mut writer = AnalyticsWriter::open(path)?;
    for SnapshotRecord {
        record,
        repo_project,
    } in records
    {
        writer
            .metadata_cache
            .entry(SessionKey {
                source: record.source,
                session_id: record.session_id.clone(),
                source_path: record.source_path.clone(),
            })
            .or_insert_with(|| SessionMetadata {
                resolution_status: "snapshot".into(),
                repo_project,
                ..SessionMetadata::default()
            });
        writer.record(&record)?;
    }
    writer.prepare().replace_all_and_mark_complete()
}

pub fn backfill_from_index(
    path: impl AsRef<Path>,
    index: &crate::index::SearchIndex,
) -> Result<()> {
    backfill_from_index_with_repositories(path, index, Arc::new(RepositoryResolver::default()))
}

pub(crate) fn backfill_from_index_with_repositories(
    path: impl AsRef<Path>,
    index: &crate::index::SearchIndex,
    repositories: Arc<RepositoryResolver>,
) -> Result<()> {
    let expected_records = index.doc_count()?;
    let mut scanned_records = 0usize;
    let mut writer = AnalyticsWriter::with_repositories(path, repositories)?;
    index
        .for_each_record(|record| {
            scanned_records += 1;
            writer.record(&record)?;
            Ok(())
        })
        .context("read records for analytics backfill")?;
    if scanned_records != expected_records {
        bail!(
            "analytics backfill read {scanned_records} of {expected_records} indexed records; keeping the existing analytics cache"
        );
    }
    writer.prepare().replace_all_and_mark_complete()
}

#[allow(clippy::too_many_arguments)]
fn session_selection_sql(
    source: Option<SourceFilter>,
    project: Option<(&str, ProjectGrouping)>,
    cwd: Option<&str>,
    since_ms: Option<u64>,
    kind: Option<SessionKindFilter>,
    session_ids: &[&str],
    source_path: Option<&str>,
    profile: Option<&str>,
    tags: &[String],
) -> (String, Vec<rusqlite::types::Value>) {
    let mut clauses = Vec::new();
    let mut values: Vec<rusqlite::types::Value> = Vec::new();

    if let Some(profile) = profile {
        // A superset of the rows whose `session_profile` is `profile`; callers apply it exactly.
        clauses.push("source = ? AND instr(source_path, ?) > 0".to_string());
        values.push(rusqlite::types::Value::Text(
            SourceKind::Claude.storage_label().to_string(),
        ));
        values.push(rusqlite::types::Value::Text(profile.to_string()));
    }

    if !session_ids.is_empty() {
        let placeholders = std::iter::repeat_n("?", session_ids.len())
            .collect::<Vec<_>>()
            .join(", ");
        clauses.push(format!("session_id IN ({placeholders})"));
        values.extend(
            session_ids
                .iter()
                .map(|id| rusqlite::types::Value::Text((*id).to_string())),
        );
    }
    if let Some(source_path) = source_path {
        clauses.push("source_path = ?".to_string());
        values.push(rusqlite::types::Value::Text(source_path.to_string()));
    }

    if let Some(source) = source {
        let labels = source.storage_labels();
        let placeholders = std::iter::repeat_n("?", labels.len())
            .collect::<Vec<_>>()
            .join(", ");
        clauses.push(format!("source IN ({placeholders})"));
        values.extend(
            labels
                .iter()
                .map(|label| rusqlite::types::Value::Text((*label).to_string())),
        );
    }
    if let Some((project, grouping)) = project {
        clauses.push(format!("{} = ?", project_sql(grouping)));
        values.push(rusqlite::types::Value::Text(project.to_string()));
    }
    push_tag_clauses(tags, &mut clauses, &mut values);
    if let Some(cwd) = cwd {
        // The Windows API returns verbatim paths from canonicalize; transcripts and existing
        // catalogs can hold ordinary drive/UNC paths with either separator.
        #[cfg(windows)]
        let cwd = cwd
            .replace('\\', "/")
            .replace("//?/UNC/", "//")
            .replace("//?/", "");
        let root = cwd.trim_end_matches('/').to_string();
        // Escape LIKE wildcards so a path like /tmp/foo_bar doesn't also
        // match sessions under /tmp/fooXbar.
        let escaped = root
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_");
        #[cfg(not(windows))]
        clauses.push("(cwd = ? OR cwd LIKE ? ESCAPE '\\' OR git_root = ?)".to_string());
        #[cfg(windows)]
        {
            let normalize = |column| {
                format!(
                    "replace(replace(replace({column}, '\\', '/'), '//?/UNC/', '//'), '//?/', '')"
                )
            };
            let cwd = normalize("cwd");
            let git_root = normalize("git_root");
            clauses.push(format!(
                "({cwd} = ? COLLATE NOCASE OR {cwd} LIKE ? ESCAPE '\\' OR {git_root} = ? COLLATE NOCASE)"
            ));
        }
        values.push(rusqlite::types::Value::Text(root.clone()));
        values.push(rusqlite::types::Value::Text(format!("{escaped}/%")));
        values.push(rusqlite::types::Value::Text(root));
    }
    if let Some(since_ms) = since_ms {
        clauses.push("last_at >= ?".to_string());
        values.push(rusqlite::types::Value::Integer(since_ms as i64));
    }
    if let Some(kind) = kind {
        match kind {
            SessionKindFilter::Primary => {
                clauses
                    .push("(conversation_kind IS NULL OR conversation_kind = 'main')".to_string());
            }
            SessionKindFilter::Subagent => {
                clauses.push(
                        "conversation_kind IS NOT NULL AND conversation_kind NOT IN ('main', 'guardian_review')".to_string(),
                    );
            }
            SessionKindFilter::Regular => {
                clauses.push(
                    "(conversation_kind IS NULL OR conversation_kind != 'guardian_review')"
                        .to_string(),
                );
            }
            SessionKindFilter::All => {}
        }
    }
    let predicate = if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    };
    (predicate, values)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn codex_worktree_repo_project(path: &str) -> Option<String> {
        crate::repository::codex_worktree_repo_project(Path::new(path))
    }
    fn claude_worktree_repo_project(path: &str) -> Option<String> {
        crate::repository::claude_worktree_repo_project(Path::new(path))
    }
    use crate::test_support::env_lock;
    use crate::types::RecordLinks;
    use std::fs;
    use std::process::Command;

    #[test]
    fn writable_connections_use_durable_wal_commits() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store =
            AnalyticsStore::open(tmp.path().join("analytics.sqlite")).expect("open analytics");

        let journal_mode: String = store
            .conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .expect("journal mode");
        let synchronous: i64 = store
            .conn
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .expect("synchronous mode");

        assert_eq!(journal_mode, "wal");
        assert_eq!(synchronous, 2, "FULL synchronous mode");
    }

    fn record(project: &str, session_id: &str, source_path: &Path, ts: u64) -> Record {
        Record {
            source: SourceKind::Codex,
            doc_id: ts,
            ts,
            project: project.to_string(),
            session_id: session_id.to_string(),
            turn_id: ts as u32,
            role: "user".to_string(),
            text: "hello".to_string(),
            tool_name: None,
            tool_input: None,
            tool_output: None,
            links: RecordLinks::default(),
            source_path: source_path.to_string_lossy().to_string(),
        }
    }

    #[test]
    fn user_assignments_override_grouping_and_survive_rebuilds() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        let path = |name: &str| tmp.path().join(format!("{name}.jsonl"));
        let mut child = record("scratch", "child", &path("child"), 30);
        child.links.parent_session_id = Some("one".to_string());
        let records = || {
            vec![
                record("scratch", "one", &path("one"), 10),
                record("repo-a", "two", &path("two"), 20),
                child.clone(),
                record("scratch", "other", &path("other"), 40),
            ]
        };
        rebuild_from_records(&db, records()).unwrap();
        let seed = AnalyticsStore::open(&db).unwrap();
        seed.conn
            .execute(
                "UPDATE sessions SET repo_project = 'ProjectA' WHERE session_id = 'two'",
                [],
            )
            .unwrap();
        drop(seed);

        let meta = crate::session_meta::SessionMetaStore::open(tmp.path()).unwrap();
        meta.set_project(SourceKind::Codex, "one", "ProjectA")
            .unwrap();
        meta.add_tags(SourceKind::Codex, "two", &["tooling".to_string()])
            .unwrap();
        meta.add_tags(SourceKind::Codex, "one", &["scratch".to_string()])
            .unwrap();

        let check = |store: &AnalyticsStore| {
            let project_a = store
                .query_sessions_detailed(None, Some("ProjectA"), None, None, None)
                .unwrap();
            let ids = project_a
                .iter()
                .map(|row| row.session_id.as_str())
                .collect::<Vec<_>>();
            // The sub-agent inherits its parent's assignment; unrelated sessions do not.
            assert_eq!(ids, ["child", "two", "one"]);
            let one = project_a
                .iter()
                .find(|row| row.session_id == "one")
                .unwrap();
            assert_eq!(one.assigned_project.as_deref(), Some("ProjectA"));
            assert_eq!(one.repo_project, None, "derived facts stay untouched");
            let summaries = store.query_project_summaries(None).unwrap();
            assert_eq!(summaries[0].project, UNFILED_PROJECT);
            assert_eq!(summaries[0].session_count, 1);
            assert_eq!(summaries[1].project, "ProjectA");
            assert_eq!(summaries[1].session_count, 3);
        };
        check(&AnalyticsStore::open_read_only(&db).unwrap());

        // A rebuild replaces every analytics row; assignments live elsewhere.
        rebuild_from_records(&db, records()).unwrap();
        let store = AnalyticsStore::open(&db).unwrap();
        store
            .conn
            .execute(
                "UPDATE sessions SET repo_project = 'ProjectA' WHERE session_id = 'two'",
                [],
            )
            .unwrap();
        check(&store);

        let tagged = AnalyticsStore::open_read_only(&db)
            .unwrap()
            .with_tags(vec!["tooling".to_string()]);
        let rows = tagged
            .query_sessions_detailed(None, Some("ProjectA"), None, None, None)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].session_id, "two");
        assert_eq!(rows[0].tags, ["tooling"]);
        let child_tags = AnalyticsStore::open_read_only(&db)
            .unwrap()
            .with_tags(vec!["scratch".to_string()])
            .query_sessions(None, None, None, ProjectGrouping::Repository, None)
            .unwrap()
            .into_iter()
            .map(|row| row.session_id)
            .collect::<Vec<_>>();
        assert_eq!(child_tags, ["child", "one"]);
        assert_eq!(
            tagged.query_tags().unwrap(),
            vec![("scratch".to_string(), 1), ("tooling".to_string(), 1)]
        );

        // Removing the override restores derived grouping for it and its child only.
        meta.clear_project(SourceKind::Codex, "one").unwrap();
        let summaries = store.query_project_summaries(None).unwrap();
        assert_eq!(summaries[0].project, UNFILED_PROJECT);
        assert_eq!(summaries[0].session_count, 3);
        assert_eq!(summaries[1].session_count, 1);
    }

    #[test]
    fn read_only_store_without_assignments_still_resolves_projects() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        rebuild_from_records(&db, [record("p", "s", &tmp.path().join("s.jsonl"), 1)]).unwrap();
        std::fs::remove_file(crate::session_meta::session_meta_path(tmp.path())).unwrap();
        let store = AnalyticsStore::open_read_only(&db).unwrap();
        assert_eq!(
            store
                .query_projects(None, ProjectGrouping::Repository)
                .unwrap(),
            vec![UNFILED_PROJECT]
        );
        assert!(!crate::session_meta::session_meta_path(tmp.path()).exists());
    }

    #[test]
    fn profile_filter_matches_the_reported_profile_before_limit() {
        let tmp = tempfile::tempdir().unwrap();
        let store = AnalyticsStore::open(tmp.path().join("analytics.sqlite")).unwrap();
        store.conn.execute_batch(
            "insert into sessions (source, session_id, source_path, project, started_at, last_at) values
             ('claude', 'decoy', '/home/u/work/.claude/projects/-x/decoy.jsonl', 'p', 1, 4),
             ('claude', 'nested', '/home/u/projects/dotfiles/claude/projects/-x/nested.jsonl', 'p', 1, 3),
             ('claude', 'work', '/home/u/.claude-profiles/work/projects/-x/work.jsonl', 'p', 1, 2),
             ('codex', 'other', '/home/u/.codex/work/projects/other.jsonl', 'p', 1, 1);",
        ).unwrap();
        let listed = |profile| {
            store
                .query_sessions_detailed_selected(
                    None,
                    None,
                    None,
                    None,
                    None,
                    &[],
                    None,
                    Some(profile),
                    Some(1),
                )
                .unwrap()
                .into_iter()
                .map(|row| (row.session_id, row.profile.unwrap()))
                .collect::<Vec<_>>()
        };
        let count = |profile| {
            store
                .count_sessions_selected(None, None, None, None, None, None, None, Some(profile))
                .unwrap()
        };

        assert_eq!(listed("work"), [("work".to_string(), "work".to_string())]);
        assert_eq!(
            listed("claude"),
            [("nested".to_string(), "claude".to_string())]
        );
        assert!(listed("u").is_empty());
        assert!(
            store
                .query_sessions_detailed_selected(
                    None,
                    None,
                    None,
                    None,
                    None,
                    &[],
                    None,
                    Some("work"),
                    Some(0),
                )
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            (count("work"), count("claude"), count(".claude"), count("u")),
            (1, 1, 1, 0)
        );
    }

    #[test]
    fn detailed_sessions_exact_selectors_apply_before_limit() {
        let tmp = tempfile::tempdir().unwrap();
        let store = AnalyticsStore::open(tmp.path().join("analytics.sqlite")).unwrap();
        store.conn.execute_batch(
            "insert into sessions (source, session_id, source_path, project, started_at, last_at) values
             ('codex', 'shared', '/old', 'target', 1, 1),
             ('codex', 'shared', '/new', 'target', 2, 2),
             ('codex', 'other', '/old', 'target', 3, 3),
             ('claude', 'shared', '/old', 'target', 4, 4);",
        ).unwrap();
        let query = |session_id: Option<&str>, source_path| {
            store
                .query_sessions_detailed_selected(
                    Some(SourceFilter::Codex),
                    None,
                    None,
                    None,
                    None,
                    session_id.as_slice(),
                    source_path,
                    None,
                    Some(1),
                )
                .unwrap()
        };
        let exact = query(Some("shared"), Some("/old"));
        assert_eq!(exact.len(), 1);
        assert_eq!(exact[0].last_at, 1);
        assert_eq!(exact[0].source, SourceKind::Codex);
        assert_eq!(query(Some("shared"), None)[0].source_path, "/new");
        assert_eq!(query(None, Some("/old"))[0].session_id, "other");
        assert!(query(Some("missing"), Some("/old")).is_empty());
        assert!(query(Some("shared"), Some("/old%")).is_empty());
        assert!(
            store
                .query_sessions_detailed_selected(
                    Some(SourceFilter::Codex),
                    Some("different"),
                    None,
                    None,
                    None,
                    &["shared"],
                    Some("/old"),
                    None,
                    Some(1),
                )
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn project_summaries_count_the_full_index_and_group_repositories() {
        let tmp = tempfile::tempdir().unwrap();
        let store = AnalyticsStore::open(tmp.path().join("analytics.sqlite")).unwrap();
        store.conn.execute_batch("begin").unwrap();
        for index in 0..250 {
            store.conn.execute(
                "insert into sessions (source, session_id, source_path, project, repo_project, started_at, last_at)
                 values ('codex', ?1, ?2, ?3, 'repo', 0, ?4)",
                params![format!("session-{index}"), format!("/path/{index}"), format!("worktree-{index}"), index + 1],
            ).unwrap();
        }
        store.conn.execute_batch(
            "insert into sessions (source, session_id, source_path, project, repo_project, started_at, last_at) values
             ('claude', 'session-0', '/path/0', 'raw', 'repo', 0, 999),
             ('codex', 'session-0', '/other-path', 'raw', 'repo', 0, 998),
             ('codex', 'older', '/older', 'older', '', 0, 12),
             ('codex', 'blank', '/blank', '   ', null, 0, 5000);
             insert into sessions (source, session_id, source_path, project, repo_project, started_at, last_at, conversation_kind) values
             ('codex', 'review', '/review', 'raw', 'repo', 0, 9000, 'guardian_review'),
             ('codex', 'review-only', '/review-only', 'raw', 'review-only', 0, 9001, 'guardian_review'),
             ('codex', 'unfiled-review', '/unfiled-review', 'raw', null, 0, 9002, 'guardian_review'),
             ('codex', 'agent', '/agent', 'raw', 'repo', 0, 900, 'subagent');
             commit;",
        ).unwrap();
        let summaries = store.query_project_summaries(None).unwrap();
        assert_eq!(
            summaries,
            vec![
                ProjectSummary {
                    project: UNFILED_PROJECT.into(),
                    session_count: 2,
                    last_at: Some(5000)
                },
                ProjectSummary {
                    project: "repo".into(),
                    session_count: 253,
                    last_at: Some(999)
                },
            ]
        );
        for summary in &summaries {
            let matching = store
                .query_sessions_detailed_filtered(
                    None,
                    Some(&summary.project),
                    None,
                    None,
                    Some(SessionKindFilter::Regular),
                    None,
                )
                .unwrap();
            assert_eq!(matching.len() as u64, summary.session_count);
        }
        let codex = store
            .query_project_summaries(Some(SourceFilter::Codex))
            .unwrap();
        assert_eq!(codex[1].session_count, 252);
        assert_eq!(codex[1].last_at, Some(998));
    }

    #[test]
    fn project_summaries_sort_ties_and_preserve_filter_keys_and_unknown_dates() {
        let tmp = tempfile::tempdir().unwrap();
        let store = AnalyticsStore::open(tmp.path().join("analytics.sqlite")).unwrap();
        store.conn.execute_batch(
            "insert into sessions (source, session_id, source_path, project, repo_project, started_at, last_at) values
             ('codex', 'b', '/b', 'raw', 'b', 0, 10),
             ('codex', 'a', '/a', 'raw', 'a', 0, 10),
             ('codex', 'zero', '/zero', 'raw', 'unknown', 0, 0),
             ('codex', 'negative', '/negative', 'raw', 'unknown', 0, -1),
             ('codex', 'encoded', '/encoded', 'raw', '-Users-nico-Code-project', 0, 0);",
        ).unwrap();
        let rows = store.query_project_summaries(None).unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| row.project.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "-Users-nico-Code-project", "unknown"]
        );
        assert_eq!(rows[2].last_at, None);
        assert_eq!(rows[3].last_at, None);
        assert_eq!(rows[3].session_count, 2);
    }

    #[test]
    fn display_project_decodes_path_shaped_project_slugs() {
        assert_eq!(display_project_name("-Users-nico-Code"), "~/Code");
        assert_eq!(
            display_project_name("-Users-nico-Code-sidequery-backend"),
            "sidequery-backend"
        );
        assert_eq!(display_project_name("model-serving"), "model-serving");
    }

    #[test]
    fn evaluation_snapshot_does_not_follow_host_source_metadata() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("session.jsonl");
        fs::write(
            &source,
            format!(
                "{{\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{}\"}}}}\n",
                tmp.path().display()
            ),
        )
        .unwrap();
        let input = record("snapshot-project", "s1", &source, 10);
        let ordinary = tmp.path().join("ordinary.sqlite");
        rebuild_from_records(&ordinary, [input.clone()]).unwrap();
        let snapshot = tmp.path().join("snapshot.sqlite");
        rebuild_from_snapshot(
            &snapshot,
            [SnapshotRecord {
                record: input,
                repo_project: Some("snapshot-repository".into()),
            }],
        )
        .unwrap();
        let rows = |db| {
            AnalyticsStore::open_read_only(db)
                .unwrap()
                .query_sessions_detailed(None, None, None, None, None)
                .unwrap()
        };
        assert!(rows(ordinary)[0].cwd.is_some());
        let isolated = rows(snapshot);
        assert_eq!(isolated[0].project, "snapshot-project");
        assert!(isolated[0].cwd.is_none());
        assert_eq!(
            isolated[0].repo_project.as_deref(),
            Some("snapshot-repository")
        );
    }

    #[test]
    fn analytics_writer_rolls_records_up_to_sessions() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let transcript = tmp.path().join("session.jsonl");
        fs::write(
            &transcript,
            format!(
                "{{\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{}\"}}}}\n",
                tmp.path().display()
            ),
        )
        .expect("write transcript");
        let db = tmp.path().join("analytics.sqlite");
        let mut writer = AnalyticsWriter::open(&db).expect("open analytics");
        writer
            .record(&record("memex", "s1", &transcript, 10))
            .expect("record");
        writer
            .record(&record("memex", "s1", &transcript, 20))
            .expect("record");
        writer.flush().expect("flush");

        let store = AnalyticsStore::open(&db).expect("open store");
        let rows = store
            .query_sessions(None, None, None, ProjectGrouping::Flat, None)
            .expect("query");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].session_id, "s1");
        assert_eq!(rows[0].message_count, 2);
        assert_eq!(rows[0].last_at, 20);
    }

    #[test]
    fn replacement_keeps_previous_session_visible_until_flush() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let transcript = tmp.path().join("session.jsonl");
        fs::write(
            &transcript,
            format!(
                "{{\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{}\"}}}}\n",
                tmp.path().display()
            ),
        )
        .expect("write transcript");
        let db = tmp.path().join("analytics.sqlite");
        let source_path = transcript.to_string_lossy().to_string();

        let mut initial = AnalyticsWriter::open(&db).expect("open initial analytics");
        initial
            .record(&record("memex", "s1", &transcript, 10))
            .expect("record initial session");
        initial.flush().expect("flush initial session");

        let mut replacement = AnalyticsWriter::open(&db).expect("open replacement analytics");
        replacement
            .record(&record("memex", "s1", &transcript, 20))
            .expect("record replacement session");

        let before_flush = AnalyticsStore::open_read_only(&db).expect("open existing catalog");
        let rows = before_flush
            .query_sessions(None, None, None, ProjectGrouping::Flat, None)
            .expect("query existing catalog");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].last_at, 10);
        drop(before_flush);

        replacement
            .prepare()
            .commit(&[source_path], &[])
            .expect("flush replacement");
        let after_flush = AnalyticsStore::open_read_only(&db).expect("open replaced catalog");
        let rows = after_flush
            .query_sessions(None, None, None, ProjectGrouping::Flat, None)
            .expect("query replaced catalog");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].last_at, 20);
        assert_eq!(rows[0].message_count, 1);
    }

    #[test]
    fn failed_rebuild_preserves_previous_complete_catalog() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        let transcript = tmp.path().join("session.jsonl");
        rebuild_from_records(&db, [record("memex", "old", &transcript, 10)]).unwrap();
        let store = AnalyticsStore::open(&db).unwrap();
        store
            .conn
            .execute_batch(
                "CREATE TRIGGER reject_new_session BEFORE INSERT ON sessions
             WHEN NEW.session_id = 'new'
             BEGIN SELECT RAISE(ABORT, 'injected rebuild failure'); END;",
            )
            .unwrap();
        assert!(rebuild_from_records(&db, [record("memex", "new", &transcript, 20)]).is_err());
        assert!(store.complete().unwrap());
        let rows = store
            .query_sessions(None, None, None, ProjectGrouping::Flat, None)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].session_id, "old");
        assert_eq!(rows[0].message_count, 1);
    }

    #[test]
    fn detailed_sessions_filter_by_cwd_prefix() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let repo = tmp.path().join("repo");
        let nested = repo.join("crates/core");
        let other = tmp.path().join("other");
        fs::create_dir_all(&nested).expect("mkdir");
        fs::create_dir_all(&other).expect("mkdir");
        let mut transcripts = Vec::new();
        for (name, cwd) in [("in.jsonl", &nested), ("out.jsonl", &other)] {
            let transcript = tmp.path().join(name);
            fs::write(
                &transcript,
                format!(
                    "{{\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{}\"}}}}\n",
                    cwd.display()
                ),
            )
            .expect("write transcript");
            transcripts.push(transcript);
        }
        let db = tmp.path().join("analytics.sqlite");
        let mut writer = AnalyticsWriter::open(&db).expect("open analytics");
        writer
            .record(&record("repo", "s-in", &transcripts[0], 10))
            .expect("record");
        writer
            .record(&record("other", "s-out", &transcripts[1], 20))
            .expect("record");
        writer.flush().expect("flush");

        let store = AnalyticsStore::open_read_only(&db).expect("open read only");
        let all = store
            .query_sessions_detailed(None, None, None, None, None)
            .expect("all sessions");
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].session_id, "s-out");

        let scoped = store
            .query_sessions_detailed(
                None,
                None,
                Some(repo.to_string_lossy().as_ref()),
                None,
                None,
            )
            .expect("scoped sessions");
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[0].session_id, "s-in");
        assert_eq!(scoped[0].cwd.as_deref(), Some(&*nested.to_string_lossy()));
    }

    #[test]
    fn detailed_sessions_cwd_filter_escapes_like_wildcards() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let target = tmp.path().join("foo_bar");
        let sibling = tmp.path().join("fooXbar");
        fs::create_dir_all(target.join("sub")).expect("mkdir");
        fs::create_dir_all(sibling.join("sub")).expect("mkdir");
        let mut transcripts = Vec::new();
        for (name, cwd) in [
            ("target.jsonl", target.join("sub")),
            ("sibling.jsonl", sibling.join("sub")),
        ] {
            let transcript = tmp.path().join(name);
            fs::write(
                &transcript,
                format!(
                    "{{\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{}\"}}}}\n",
                    cwd.display()
                ),
            )
            .expect("write transcript");
            transcripts.push(transcript);
        }
        let db = tmp.path().join("analytics.sqlite");
        let mut writer = AnalyticsWriter::open(&db).expect("open analytics");
        writer
            .record(&record("foo_bar", "s-target", &transcripts[0], 10))
            .expect("record");
        writer
            .record(&record("fooXbar", "s-sibling", &transcripts[1], 20))
            .expect("record");
        writer.flush().expect("flush");

        let store = AnalyticsStore::open_read_only(&db).expect("open read only");
        let scoped = store
            .query_sessions_detailed(
                None,
                None,
                Some(target.to_string_lossy().as_ref()),
                None,
                None,
            )
            .expect("scoped sessions");
        assert_eq!(
            store
                .count_sessions_selected(
                    None,
                    None,
                    Some(target.to_string_lossy().as_ref()),
                    None,
                    None,
                    None,
                    None,
                    None
                )
                .unwrap(),
            1
        );
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[0].session_id, "s-target");
    }

    #[test]
    fn read_only_store_rejects_writes() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = tmp.path().join("analytics.sqlite");
        drop(AnalyticsStore::open(&db).expect("initialize analytics"));

        let store = AnalyticsStore::open_read_only(&db).expect("open read only");

        assert!(store.mark_complete().is_err());
    }

    #[test]
    fn read_only_store_reads_checkpointed_wal_without_sidecars() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let source = tmp.path().join("session.jsonl");
        fs::write(&source, "").expect("source");
        let db = tmp.path().join("analytics.sqlite");
        rebuild_from_records(&db, [record("alpha", "s1", &source, 10)]).expect("rebuild");

        let meta_store = crate::session_meta::SessionMetaStore::open(tmp.path()).expect("meta");
        meta_store
            .set_project(SourceKind::Codex, "s1", "override-proj")
            .expect("set project");
        meta_store
            .add_tags(SourceKind::Codex, "s1", &["pinned".to_string()])
            .expect("add tag");
        drop(meta_store);

        // Open and close AnalyticsStore so both analytics.sqlite and attached
        // session-metadata.sqlite are in WAL mode, then strip any sidecars so
        // Apple's system SQLite exercises the sidecarless-WAL path.
        drop(AnalyticsStore::open(&db).expect("ensure wal"));
        for file in [&db, &crate::session_meta::session_meta_path(tmp.path())] {
            for suffix in ["-wal", "-shm"] {
                let mut sidecar = file.as_os_str().to_owned();
                sidecar.push(suffix);
                let _ = fs::remove_file(Path::new(&sidecar));
                assert!(!Path::new(&sidecar).exists());
            }
        }

        let store = AnalyticsStore::open_read_only(&db).expect("open read only");
        assert_eq!(store.session_count().expect("count"), 1);
        assert!(store.has_project_assignments().expect("assignments"));
        assert_eq!(
            store.query_tags().expect("tags"),
            vec![("pinned".to_string(), 1)]
        );
        assert!(
            store.mark_complete().is_err(),
            "read-only analytics store must reject writes"
        );
    }

    #[test]
    fn read_only_store_mixed_sidecars_observes_subsequent_metadata_commits() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let source = tmp.path().join("session.jsonl");
        fs::write(&source, "").expect("source");
        let db = tmp.path().join("analytics.sqlite");
        rebuild_from_records(&db, [record("alpha", "s1", &source, 10)]).expect("rebuild");

        let meta_store = crate::session_meta::SessionMetaStore::open(tmp.path()).expect("meta");
        meta_store
            .add_tags(SourceKind::Codex, "s1", &["first".to_string()])
            .expect("add first tag");
        drop(meta_store);

        // Ensure both databases are in WAL mode, then strip metadata sidecars
        // while keeping analytics sidecars active via an open writer.
        drop(AnalyticsStore::open(&db).expect("ensure wal"));
        let meta_path = crate::session_meta::session_meta_path(tmp.path());
        for suffix in ["-wal", "-shm"] {
            let mut sidecar = meta_path.as_os_str().to_owned();
            sidecar.push(suffix);
            let _ = fs::remove_file(Path::new(&sidecar));
        }
        let active_writer = Connection::open(&db).expect("open analytics writer");
        active_writer
            .execute_batch("PRAGMA wal_autocheckpoint = 0; UPDATE meta SET value = value;")
            .expect("create analytics wal sidecars");

        let store =
            AnalyticsStore::open_read_only(&db).expect("open read only with mixed sidecars");
        assert_eq!(
            store.query_tags().expect("initial tags"),
            vec![("first".to_string(), 1)]
        );

        let meta_writer = crate::session_meta::SessionMetaStore::open(tmp.path()).expect("meta");
        meta_writer
            .add_tags(SourceKind::Codex, "s1", &["second".to_string()])
            .expect("add second tag");
        drop(meta_writer);

        assert_eq!(
            store.query_tags().expect("updated tags"),
            vec![("first".to_string(), 1), ("second".to_string(), 1)]
        );
        assert!(store.mark_complete().is_err());
        drop(active_writer);
    }

    #[test]
    fn project_queries_are_distinct_and_timeline_projection_is_narrow() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let source_a = tmp.path().join("a.jsonl");
        let source_b = tmp.path().join("b.jsonl");
        fs::write(&source_a, "").expect("source a");
        fs::write(&source_b, "").expect("source b");
        let db = tmp.path().join("analytics.sqlite");
        rebuild_from_records(
            &db,
            [
                record("alpha", "s1", &source_a, 10),
                record("alpha", "s2", &source_b, 20),
            ],
        )
        .expect("rebuild");
        let store = AnalyticsStore::open_read_only(&db).expect("open read only");

        assert_eq!(
            store
                .query_projects(None, ProjectGrouping::Flat)
                .expect("projects"),
            vec!["alpha"]
        );
        assert_eq!(
            store
                .query_project_timestamps(None, Some(15), ProjectGrouping::Flat)
                .expect("timestamps"),
            vec![("alpha".to_string(), 20)]
        );
    }

    #[test]
    fn source_timestamps_apply_activity_filters_without_a_result_limit() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = tmp.path().join("analytics.sqlite");
        let records = [("alpha", "s1", 10), ("alpha", "s2", 20), ("beta", "s3", 30)]
            .into_iter()
            .map(|(project, session, ts)| {
                record(
                    project,
                    session,
                    &tmp.path().join(format!("{session}.jsonl")),
                    ts,
                )
            });
        rebuild_from_records(&db, records).expect("rebuild");
        let store = AnalyticsStore::open_read_only(&db).expect("open read only");

        assert_eq!(
            store
                .query_source_timestamps_filtered(
                    Some(SourceFilter::Codex),
                    Some(15),
                    Some(25),
                    Some("alpha"),
                    ProjectGrouping::Flat,
                    None,
                )
                .expect("filtered activity"),
            vec![(SourceKind::Codex, 20)]
        );
    }

    #[test]
    fn repository_project_filter_uses_expression_index() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = tmp.path().join("analytics.sqlite");
        let store = AnalyticsStore::open(&db).expect("open analytics");
        let plan: String = store
            .conn
            .query_row(
                "EXPLAIN QUERY PLAN SELECT source FROM sessions
                 WHERE COALESCE(NULLIF(repo_project, ''), 'Unfiled') = ?1
                 ORDER BY last_at DESC LIMIT 200",
                params!["memex"],
                |row| row.get(3),
            )
            .expect("query plan");

        assert!(
            plan.contains("sessions_repository_project_last_at_idx"),
            "{plan}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn claude_transcript_without_cwd_is_filed_by_its_project_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("work").join("sira");
        fs::create_dir_all(repo.join("crates/core")).unwrap();
        assert!(
            Command::new("git")
                .args(["init", "-q"])
                .arg(&repo)
                .status()
                .unwrap()
                .success()
        );
        let standalone = tmp.path().join("work").join("notes");
        fs::create_dir_all(&standalone).unwrap();
        let projects = tmp.path().join("claude").join("projects");
        let encoded =
            |cwd: &Path| crate::sources::claude::claude_project_dir(&cwd.to_string_lossy());
        let mut records = Vec::new();
        for (id, cwd) in [
            ("exact", repo.join("crates/core")),
            ("removed-worktree", repo.join(".worktrees/feat-gone")),
            ("non-git", standalone.join("gone")),
        ] {
            let transcript = projects.join(encoded(&cwd)).join(format!("{id}.jsonl"));
            let mut row = record("raw", id, &transcript, 10);
            row.source = SourceKind::Claude;
            records.push(row);
        }
        let db = tmp.path().join("analytics.sqlite");
        rebuild_from_records(&db, records).unwrap();
        let rows = AnalyticsStore::open(&db)
            .unwrap()
            .query_sessions(None, None, None, ProjectGrouping::Repository, None)
            .unwrap();
        let row = |id: &str| rows.iter().find(|row| row.session_id == id).unwrap();
        assert_eq!(row("exact").display_project, "sira");
        assert_eq!(
            row("exact").cwd.as_deref(),
            Some(repo.join("crates/core").to_string_lossy().as_ref())
        );
        assert_eq!(row("removed-worktree").display_project, "sira");
        assert_eq!(row("non-git").display_project, UNFILED_PROJECT);
    }

    #[cfg(unix)]
    #[test]
    fn claude_project_dir_prefix_is_filed_only_when_its_rest_stays_in_the_repository() {
        let tmp = tempfile::tempdir().unwrap();
        let git = |dir: &Path, args: &[&str]| {
            let output = Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        let work = tmp.path().join("work");
        let foo = work.join("foo");
        let sira = work.join("sira");
        let web = work.join("web");
        fs::create_dir_all(&foo).unwrap();
        fs::create_dir_all(sira.join("crates")).unwrap();
        fs::create_dir_all(&web).unwrap();
        for repo in [&foo, &sira, &web] {
            git(repo, &["init", "-q"]);
        }
        git(
            &web,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "--allow-empty",
                "-qm",
                "initial",
            ],
        );
        git(&web, &["worktree", "add", "-qb", "feat", ".worktrees/feat"]);
        git(&web, &["worktree", "add", "-qb", "feat2", "../trees/feat2"]);
        let projects = tmp.path().join("claude").join("projects");
        let encoded =
            |cwd: &Path| crate::sources::claude::claude_project_dir(&cwd.to_string_lossy());
        let cases = [
            // The removed sibling `foo-bar` only shares a name prefix with repository `foo`.
            ("sibling", work.join("foo-bar"), UNFILED_PROJECT),
            ("sibling-child", work.join("foo-bar/src"), UNFILED_PROJECT),
            // `sira/gone` reads as `sira-gone` too, a sibling of the repository.
            ("root-child", sira.join("gone"), UNFILED_PROJECT),
            ("subdirectory", sira.join("crates/gone"), "sira"),
            ("removed-worktree", sira.join(".worktrees/feat"), "sira"),
            // A linked worktree stored inside its repository has siblings inside it too.
            ("worktree-sibling", web.join(".worktrees/feat-gone"), "web"),
            (
                "worktree-dot-child",
                web.join(".worktrees/feat/.claude/worktrees/x"),
                "web",
            ),
            // One stored outside it has siblings that can belong to any repository.
            (
                "outside-worktree-sibling",
                work.join("trees/feat2-gone"),
                UNFILED_PROJECT,
            ),
        ];
        let mut records = Vec::new();
        for (id, cwd, _) in &cases {
            let transcript = projects.join(encoded(cwd)).join(format!("{id}.jsonl"));
            let mut row = record("raw", id, &transcript, 10);
            row.source = SourceKind::Claude;
            records.push(row);
        }
        let db = tmp.path().join("analytics.sqlite");
        rebuild_from_records(&db, records).unwrap();
        let rows = AnalyticsStore::open(&db)
            .unwrap()
            .query_sessions(None, None, None, ProjectGrouping::Repository, None)
            .unwrap();
        let filed: Vec<_> = cases
            .iter()
            .map(|(id, _, _)| {
                let row = rows.iter().find(|row| row.session_id == *id).unwrap();
                (*id, row.display_project.as_str())
            })
            .collect();
        let expected: Vec<_> = cases
            .iter()
            .map(|(id, _, project)| (*id, *project))
            .collect();
        assert_eq!(filed, expected);
    }

    #[test]
    fn kiro_repository_grouping_uses_archived_workspace_but_prefers_local_git() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repository");
        fs::create_dir_all(repo.join("nested")).unwrap();
        assert!(
            Command::new("git")
                .args(["init", "-q"])
                .arg(&repo)
                .status()
                .unwrap()
                .success()
        );
        let standalone = tmp.path().join("standalone");
        fs::create_dir(&standalone).unwrap();
        let mut records = Vec::new();
        for (id, cwd) in [
            (
                "archived",
                Some(tmp.path().join("missing/archived-project")),
            ),
            ("local", Some(repo.join("nested"))),
            ("non-git", Some(standalone)),
            ("no-metadata", None),
        ] {
            let dir = tmp.path().join(id);
            fs::create_dir_all(&dir).unwrap();
            let transcript = dir.join("messages.jsonl");
            if let Some(cwd) = cwd {
                fs::write(
                    dir.join("session.json"),
                    serde_json::json!({"workspacePaths":[cwd]}).to_string(),
                )
                .unwrap();
            }
            let mut row = record("raw", id, &transcript, 10);
            row.source = SourceKind::Kiro;
            records.push(row);
        }
        let db = tmp.path().join("analytics.sqlite");
        rebuild_from_records(&db, records).unwrap();
        let store = AnalyticsStore::open(&db).unwrap();
        let rows = store
            .query_sessions(None, None, None, ProjectGrouping::Repository, None)
            .unwrap();
        for (id, expected) in [
            ("archived", "archived-project"),
            ("local", "repository"),
            ("non-git", UNFILED_PROJECT),
            ("no-metadata", UNFILED_PROJECT),
        ] {
            assert_eq!(
                rows.iter()
                    .find(|row| row.session_id == id)
                    .unwrap()
                    .display_project,
                expected
            );
        }
        assert_eq!(
            store
                .query_sessions(
                    None,
                    None,
                    Some("archived-project"),
                    ProjectGrouping::Repository,
                    None
                )
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn repository_grouping_buckets_non_git_sessions_as_unfiled() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let standalone = tmp.path().join("generated-task-name");
        fs::create_dir(&standalone).expect("standalone dir");
        let standalone_transcript = tmp.path().join("standalone.jsonl");
        fs::write(
            &standalone_transcript,
            format!(
                "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"standalone\",\"cwd\":\"{}\"}}}}\n",
                standalone.display()
            ),
        )
        .expect("write standalone transcript");
        let repo_transcript = tmp.path().join("repo.jsonl");
        fs::write(&repo_transcript, "").expect("write repo transcript");
        let db = tmp.path().join("analytics.sqlite");
        rebuild_from_records(
            &db,
            [
                record(
                    "generated-task-name",
                    "standalone",
                    &standalone_transcript,
                    10,
                ),
                record("raw-repo-slug", "repo", &repo_transcript, 20),
            ],
        )
        .expect("rebuild");

        let store = AnalyticsStore::open(&db).expect("open store");
        store
            .conn
            .execute(
                "UPDATE sessions SET repo_project = 'alpha' WHERE session_id = 'repo'",
                [],
            )
            .expect("seed repository project");

        let rows = store
            .query_sessions(None, None, None, ProjectGrouping::Repository, None)
            .expect("repository sessions");
        assert_eq!(rows[0].display_project, "alpha");
        assert_eq!(rows[1].project, "generated-task-name");
        assert_eq!(rows[1].display_project, UNFILED_PROJECT);
        assert_eq!(
            store
                .query_projects(None, ProjectGrouping::Repository)
                .expect("repository projects"),
            vec![UNFILED_PROJECT, "alpha"]
        );

        let unfiled = store
            .query_sessions(
                None,
                None,
                Some(UNFILED_PROJECT),
                ProjectGrouping::Repository,
                None,
            )
            .expect("unfiled sessions");
        assert_eq!(unfiled.len(), 1);
        assert_eq!(unfiled[0].session_id, "standalone");
        assert_eq!(
            store
                .query_sessions_detailed(None, Some(UNFILED_PROJECT), None, None, None)
                .expect("detailed unfiled sessions")
                .len(),
            1
        );
        assert_eq!(
            store
                .query_project_timestamps(None, None, ProjectGrouping::Repository)
                .expect("repository timestamps"),
            vec![(UNFILED_PROJECT.to_string(), 10), ("alpha".to_string(), 20)]
        );

        let session_projects = store
            .query_session_projects(
                &[(
                    SourceKind::Codex,
                    "standalone".to_string(),
                    standalone_transcript.to_string_lossy().to_string(),
                )],
                ProjectGrouping::Repository,
            )
            .expect("session projects");
        assert_eq!(
            session_projects.values().next().map(String::as_str),
            Some(UNFILED_PROJECT)
        );

        let flat = store
            .query_sessions(None, None, None, ProjectGrouping::Flat, None)
            .expect("flat sessions");
        assert_eq!(flat[1].display_project, "generated-task-name");
    }

    #[test]
    fn cleared_catalog_is_incomplete_until_rebuilt() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("analytics.sqlite");
        let store = AnalyticsStore::open(&path).unwrap();
        store.mark_complete().unwrap();
        assert!(AnalyticsStore::is_complete(&path));
        store.clear().unwrap();
        assert!(!AnalyticsStore::is_complete(&path));
        backfill_from_index(
            &path,
            &crate::index::SearchIndex::open_or_create(&temp.path().join("index")).unwrap(),
        )
        .unwrap();
        assert!(AnalyticsStore::is_complete(&path));
    }

    #[test]
    fn analytics_schema_version_change_marks_incomplete() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = tmp.path().join("analytics.sqlite");
        {
            let conn = Connection::open(&db).expect("open sqlite");
            conn.execute_batch(
                r#"
                CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT INTO meta(key, value) VALUES('schema_version', '1');
                INSERT INTO meta(key, value) VALUES('analytics_complete', '1');
                "#,
            )
            .expect("seed meta");
        }

        // Ingestion checks readiness read-only before opening its writer.
        assert!(!AnalyticsStore::is_complete(&db));
        let store = AnalyticsStore::open(&db).expect("open store");

        assert!(!store.complete().expect("complete"));
        store.mark_complete().unwrap();
        assert!(AnalyticsStore::is_complete(&db));
    }

    #[test]
    fn repository_grouping_uses_git_common_dir_project() {
        let _guard = env_lock();
        let tmp = tempfile::tempdir().expect("tempdir");
        let repo = tmp.path().join("memex");
        fs::create_dir_all(&repo).expect("repo dir");
        assert!(
            Command::new("git")
                .args(["init"])
                .current_dir(&repo)
                .output()
                .expect("git init")
                .status
                .success()
        );
        let transcript = tmp.path().join("session.jsonl");
        fs::write(
            &transcript,
            format!(
                "{{\"cwd\":\"{}\",\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{}\"}}}}\n",
                repo.display(),
                repo.display()
            ),
        )
        .expect("write transcript");

        let db = tmp.path().join("analytics.sqlite");
        rebuild_from_records(
            &db,
            [record(
                "memex-claude-worktrees-feature",
                "s1",
                &transcript,
                10,
            )],
        )
        .expect("rebuild");

        let store = AnalyticsStore::open(&db).expect("open store");
        let rows = store
            .query_sessions(None, None, None, ProjectGrouping::Repository, None)
            .expect("query");
        assert_eq!(rows[0].project, "memex-claude-worktrees-feature");
        assert_eq!(rows[0].display_project, "memex");
    }

    #[test]
    fn claude_worktree_path_falls_back_to_parent_repo() {
        assert_eq!(
            claude_worktree_repo_project(
                "/Users/nico/Code/atm-backend/.claude/worktrees/exciting-morse-e2914f"
            )
            .as_deref(),
            Some("atm-backend")
        );
        assert_eq!(
            claude_worktree_repo_project("/Users/nico/Code/atm-backend"),
            None
        );
    }

    #[test]
    fn codex_worktree_path_falls_back_to_repo_directory() {
        let cwd = "/missing/home/.codex/worktrees/8952/memex/crates/core";
        assert_eq!(codex_worktree_repo_project(cwd).as_deref(), Some("memex"));
        let metadata = git_metadata_for_cwd(cwd);
        assert_eq!(metadata.repo_project.as_deref(), Some("memex"));
        assert_eq!(metadata.status, "path-fallback");
        assert_eq!(
            codex_worktree_repo_project("/missing/home/.codex/worktrees/8952"),
            None
        );
        assert_eq!(
            codex_worktree_repo_project("/missing/home/Documents/Codex/2026-09-07/hel"),
            None
        );
    }

    #[test]
    fn repository_grouping_uses_claude_worktree_path_without_local_git() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let transcript = tmp.path().join("session.jsonl");
        fs::write(
            &transcript,
            "{\"cwd\":\"/Users/nico/Code/atm-backend/.claude/worktrees/exciting-morse-e2914f\"}\n",
        )
        .expect("write transcript");

        let db = tmp.path().join("analytics.sqlite");
        rebuild_from_records(
            &db,
            [record(
                "ssh-d4309b74-100f-407e-b64d-31c7160044cd",
                "s1",
                &transcript,
                10,
            )],
        )
        .expect("rebuild");

        let store = AnalyticsStore::open(&db).expect("open store");
        let rows = store
            .query_sessions(None, None, None, ProjectGrouping::Repository, None)
            .expect("query");
        assert_eq!(rows[0].project, "ssh-d4309b74-100f-407e-b64d-31c7160044cd");
        assert_eq!(rows[0].display_project, "atm-backend");
    }

    #[test]
    fn sanitize_label_collapses_whitespace_and_truncates() {
        let raw = "  Hello\n   world   \x1b[31mred\x1b[0m  <system-reminder>ignore</system-reminder>  this is a very long prompt that should be truncated at word boundary because it exceeds the one hundred fifty character limit significantly and we want to ensure ellipsis handling works correctly for display";
        let label = sanitize_label(raw);
        assert!(!label.contains('\n'));
        assert!(!label.contains("\x1b"));
        assert!(!label.contains("ignore"));
        assert!(label.chars().count() <= MAX_LABEL_CHARS);
        assert!(label.ends_with('…') || label.chars().count() < MAX_LABEL_CHARS);
        assert!(label.starts_with("Hello world red"));
    }

    #[test]
    fn analytics_stores_label_from_first_user_message() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let transcript = tmp.path().join("session.jsonl");
        fs::write(
            &transcript,
            format!(
                "{{\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{}\"}}}}\n",
                tmp.path().display()
            ),
        )
        .expect("write");
        let db = tmp.path().join("analytics.sqlite");
        let mut writer = AnalyticsWriter::open(&db).expect("open");
        let mut rec = record("proj", "s-label", &transcript, 10);
        rec.role = "user".to_string();
        rec.text = "Fix the login bug on the dashboard".to_string();
        rec.links.conversation_kind = Some("main".to_string());
        writer.record(&rec).expect("record");
        writer.flush().expect("flush");
        let store = AnalyticsStore::open_read_only(&db).expect("open ro");
        let rows = store
            .query_sessions_detailed(None, None, None, None, None)
            .expect("query");
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].label.as_deref(),
            Some("Fix the login bug on the dashboard")
        );
        assert_eq!(rows[0].conversation_kind.as_deref(), Some("main"));
    }

    #[test]
    fn incremental_delta_keeps_original_label_and_kind() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let transcript = tmp.path().join("session.jsonl");
        fs::write(&transcript, "").expect("write");
        let db = tmp.path().join("analytics.sqlite");
        let mut first = record("proj", "s-delta", &transcript, 10);
        first.role = "user".to_string();
        first.text = "REAL FIRST PROMPT about the login bug".to_string();
        first.links.conversation_kind = Some("main".to_string());
        let mut writer = AnalyticsWriter::open(&db).expect("open");
        writer.record(&first).expect("record");
        writer.flush().expect("flush");
        drop(writer);
        // A later incremental run sees only a mid-session message, possibly
        // with a different per-record kind. Neither may clobber the stored row.
        let mut delta = record("proj", "s-delta", &transcript, 20);
        delta.role = "user".to_string();
        delta.text = "now also update the changelog".to_string();
        delta.links.conversation_kind = Some("subagent".to_string());
        let mut writer = AnalyticsWriter::open(&db).expect("reopen");
        writer.record(&delta).expect("record");
        writer.flush().expect("flush");
        let store = AnalyticsStore::open_read_only(&db).expect("open ro");
        let rows = store
            .query_sessions_detailed(None, None, None, None, None)
            .expect("query");
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].label.as_deref(),
            Some("REAL FIRST PROMPT about the login bug")
        );
        assert_eq!(rows[0].conversation_kind.as_deref(), Some("main"));
    }

    #[test]
    fn catalog_uses_each_codex_homes_own_title_for_copied_sessions() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        let mut writer = AnalyticsWriter::open(&db).unwrap();
        for (ts, name, relative) in [
            (1, "Account", "sessions/2026/01/01/rollout-s.jsonl"),
            (2, "Archive", "archived_sessions/rollout-s.jsonl.zst"),
            (3, "History", "history.jsonl"),
        ] {
            let home = tmp.path().join(name);
            fs::create_dir(&home).unwrap();
            let connection = Connection::open(home.join("state_5.sqlite")).unwrap();
            connection
                .execute_batch("CREATE TABLE threads (id TEXT PRIMARY KEY, title TEXT);")
                .unwrap();
            connection
                .execute("INSERT INTO threads VALUES ('same-id', ?1)", [name])
                .unwrap();
            writer
                .record(&record("proj", "same-id", &home.join(relative), ts))
                .unwrap();
        }
        writer.flush().unwrap();
        let store = AnalyticsStore::open_read_only(&db).unwrap();
        let rows = store
            .query_sessions_detailed(None, None, None, None, None)
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| row.label.as_deref())
                .collect::<Vec<_>>(),
            [Some("History"), Some("Archive"), Some("Account")]
        );
    }

    #[test]
    fn catalog_resolves_saved_names_and_renames_without_reindexing() {
        let tmp = tempfile::tempdir().unwrap();
        let transcript = tmp.path().join("session.jsonl");
        let db = tmp.path().join("analytics.sqlite");
        let mut request = record("proj", "saved-title", &transcript, 10);
        request.source = SourceKind::Claude;
        request.role = "user".into();
        request.text = "Long original request".into();
        let mut writer = AnalyticsWriter::open(&db).unwrap();
        writer.record(&request).unwrap();
        writer.flush().unwrap();
        let store = AnalyticsStore::open_read_only(&db).unwrap();
        for title in ["Saved title", "Renamed title"] {
            fs::write(&transcript, serde_json::json!({"type":"custom-title", "sessionId":"saved-title", "customTitle":title}).to_string()).unwrap();
            let detailed = store
                .query_sessions_detailed(None, None, None, None, None)
                .unwrap();
            let regular = store
                .query_sessions(None, None, None, ProjectGrouping::Flat, None)
                .unwrap();
            assert_eq!(detailed[0].label.as_deref(), Some(title));
            assert_eq!(regular[0].label.as_deref(), Some(title));
            assert_eq!(detailed[0].message_count, 1);
        }
        assert_eq!(
            store
                .conn
                .query_row("select label from sessions", [], |row| row
                    .get::<_, String>(0))
                .unwrap(),
            "Long original request"
        );
    }

    fn index_claude_session(db: &Path, transcript: &Path, session_id: &str) {
        let mut request = record("proj", session_id, transcript, 10);
        request.source = SourceKind::Claude;
        request.text = "Opening request".into();
        let mut writer = AnalyticsWriter::open(db).unwrap();
        writer.record(&request).unwrap();
        writer.flush().unwrap();
    }

    fn title_line(kind: &str, session_id: &str, title: &str) -> String {
        let field = match kind {
            "custom-title" => "customTitle",
            "ai-title" => "aiTitle",
            _ => "agentName",
        };
        let mut line = serde_json::json!({"type": kind, "sessionId": session_id});
        line[field] = title.into();
        format!("{line}\n")
    }

    /// The label both listing queries give the only session, read like a refreshed listing.
    fn listed_title(db: &Path) -> Option<String> {
        let store = AnalyticsStore::open_read_only(db).unwrap();
        let detailed = store
            .query_sessions_detailed(None, None, None, None, None)
            .unwrap();
        let regular = store
            .query_sessions(None, None, None, ProjectGrouping::Flat, None)
            .unwrap();
        assert_eq!(detailed[0].label, regular[0].label);
        detailed[0].label.clone()
    }

    #[test]
    fn listed_claude_titles_follow_appended_title_lines() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        let transcript = tmp.path().join("s.jsonl");
        let cache = tmp.path().join("session-titles.sqlite3");
        fs::write(&transcript, title_line("ai-title", "s", "Generated")).unwrap();
        // Indexed with no cached title, as every session indexed by an earlier version.
        index_claude_session(&db, &transcript, "s");
        assert!(!cache.exists());
        assert_eq!(listed_title(&db).as_deref(), Some("Generated"));
        assert!(cache.exists());

        let append = |text: &str| {
            use std::io::Write;
            let mut file = fs::OpenOptions::new()
                .append(true)
                .open(&transcript)
                .unwrap();
            file.write_all(text.as_bytes()).unwrap();
        };
        let assert_listed = |expected: &str| {
            assert_eq!(listed_title(&db).as_deref(), Some(expected));
            // The same title a whole read of the transcript finds.
            assert_eq!(
                crate::sources::claude::session_title(&transcript, "s").as_deref(),
                Some(expected)
            );
        };
        append(&title_line("custom-title", "s", "Saved"));
        assert_listed("Saved");
        append(&title_line("custom-title", "other", "Other session"));
        append(&title_line("ai-title", "s", "Later generated"));
        assert_listed("Saved");
        append(&title_line("custom-title", "s", "Renamed"));
        assert_listed("Renamed");
        // A title line still being written counts once it is complete.
        let finished = title_line("custom-title", "s", "Finished");
        let (head, tail) = finished.split_at(finished.len() / 2);
        append(head);
        assert_listed("Renamed");
        append(tail);
        assert_listed("Finished");
        // A complete final line without its newline counts, and is read again once
        // later lines follow it.
        let unterminated = title_line("custom-title", "s", "Unterminated");
        append(unterminated.trim_end());
        assert_listed("Unterminated");
        append("\n");
        append(&title_line("agent-name", "s", "Agent"));
        assert_listed("Unterminated");
    }

    #[test]
    fn unchanged_claude_transcripts_are_not_read_again() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        let transcript = tmp.path().join("s.jsonl");
        fs::write(&transcript, title_line("custom-title", "s", "Saved title")).unwrap();
        index_claude_session(&db, &transcript, "s");
        assert_eq!(listed_title(&db).as_deref(), Some("Saved title"));

        // Rewrite the same file in place to the same length and restore its modification
        // time: the listing keeps the title it read, so it did not read the file again.
        let modified = fs::metadata(&transcript).unwrap().modified().unwrap();
        fs::write(&transcript, title_line("custom-title", "s", "Other title")).unwrap();
        let file = fs::File::options().write(true).open(&transcript).unwrap();
        file.set_modified(modified).unwrap();
        assert_eq!(listed_title(&db).as_deref(), Some("Saved title"));

        // Any other modification time reads it again.
        file.set_modified(modified + Duration::from_secs(1))
            .unwrap();
        assert_eq!(listed_title(&db).as_deref(), Some("Other title"));
    }

    #[test]
    fn rewritten_claude_transcripts_are_read_whole() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        let transcript = tmp.path().join("s.jsonl");
        let generated = title_line("ai-title", "s", "Generated");
        fs::write(
            &transcript,
            format!("{generated}{}", title_line("custom-title", "s", "Saved")),
        )
        .unwrap();
        index_claude_session(&db, &transcript, "s");
        assert_eq!(listed_title(&db).as_deref(), Some("Saved"));

        // Longer and with the same first line, but the saved name is gone: resuming from
        // the previous end would still report it.
        let filler = serde_json::json!({"type":"assistant", "message":{"content":"x".repeat(64)}});
        fs::write(&transcript, format!("{generated}{filler}\n")).unwrap();
        assert_eq!(listed_title(&db).as_deref(), Some("Generated"));

        // Shorter: read whole as well.
        fs::write(&transcript, title_line("agent-name", "s", "Agent")).unwrap();
        assert_eq!(listed_title(&db).as_deref(), Some("Agent"));

        // A missing transcript has no title, with or without a cached one.
        fs::remove_file(&transcript).unwrap();
        assert_eq!(listed_title(&db).as_deref(), Some("Opening request"));
    }

    #[test]
    fn claude_titles_edited_in_place_before_an_append_are_read_again() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        let transcript = tmp.path().join("s.jsonl");
        // The title sits far from both ends of the transcript.
        let filler = format!(
            "{}\n",
            serde_json::json!({"type":"assistant", "message":{"content":"x".repeat(8192)}})
        );
        let original = title_line("custom-title", "s", "Saved one");
        let edited = title_line("custom-title", "s", "Saved two");
        assert_eq!(original.len(), edited.len());
        fs::write(&transcript, format!("{filler}{original}{filler}")).unwrap();
        index_claude_session(&db, &transcript, "s");
        assert_eq!(listed_title(&db).as_deref(), Some("Saved one"));

        // Same inode, same bytes at both ends of the old content, and the file only grew:
        // nothing but the content of the middle tells this from an append.
        fs::write(&transcript, format!("{filler}{edited}{filler}{filler}")).unwrap();
        assert_eq!(listed_title(&db).as_deref(), Some("Saved two"));
    }

    #[test]
    fn untitled_listings_return_the_titled_rows_without_labels() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        let transcript = tmp.path().join("claude.jsonl");
        fs::write(&transcript, title_line("custom-title", "claude", "Saved")).unwrap();
        index_claude_session(&db, &transcript, "claude");
        let mut writer = AnalyticsWriter::open(&db).unwrap();
        for (id, ts) in [("one", 20), ("two", 30)] {
            let mut request = record("proj", id, &tmp.path().join(format!("{id}.jsonl")), ts);
            request.text = format!("Request {id}");
            writer.record(&request).unwrap();
        }
        writer.flush().unwrap();

        let detailed = |store: &AnalyticsStore| {
            store
                .query_sessions_detailed_selected(
                    None,
                    None,
                    None,
                    None,
                    Some(SessionKindFilter::All),
                    &[],
                    None,
                    None,
                    None,
                )
                .unwrap()
        };
        let regular = |store: &AnalyticsStore| {
            store
                .query_sessions_filtered(None, None, None, ProjectGrouping::Flat, None, None)
                .unwrap()
        };
        let untitled = AnalyticsStore::open_read_only(&db)
            .unwrap()
            .without_titles();
        let untitled_detailed = detailed(&untitled);
        let untitled_regular = regular(&untitled);
        assert!(!tmp.path().join("session-titles.sqlite3").exists());
        let titled = AnalyticsStore::open_read_only(&db).unwrap();
        let mut titled_detailed = detailed(&titled);
        let mut titled_regular = regular(&titled);

        assert_eq!(
            titled_detailed
                .iter()
                .map(|row| row.label.as_deref())
                .collect::<Vec<_>>(),
            [Some("Request two"), Some("Request one"), Some("Saved")]
        );
        assert_eq!(titled_regular.len(), 3);
        assert!(titled_regular.iter().all(|row| row.label.is_some()));
        assert!(
            untitled_detailed
                .iter()
                .chain(&titled_detailed)
                .all(|row| row.profile.is_none())
        );
        for row in &mut titled_detailed {
            row.label = None;
        }
        for row in &mut titled_regular {
            row.label = None;
        }
        assert_eq!(
            serde_json::to_value(&untitled_detailed).unwrap(),
            serde_json::to_value(&titled_detailed).unwrap()
        );
        assert_eq!(
            format!("{untitled_regular:?}"),
            format!("{titled_regular:?}")
        );
    }

    #[test]
    fn reopening_a_current_store_skips_schema_work() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        AnalyticsStore::open(&db).unwrap().mark_complete().unwrap();
        let total_changes = |store: &AnalyticsStore| -> i64 {
            store
                .conn
                .query_row("SELECT total_changes()", [], |row| row.get(0))
                .unwrap()
        };
        let reopened = AnalyticsStore::open(&db).unwrap();
        assert_eq!(total_changes(&reopened), 0, "reopening wrote to the store");

        // DDL changed since the store was created is applied without a version bump,
        // which would discard completeness.
        reopened
            .conn
            .execute_batch(
                "DROP INDEX sessions_session_id_idx;
                 UPDATE meta SET value = 'earlier' WHERE key = 'schema_ddl';",
            )
            .unwrap();
        drop(reopened);
        let migrated = AnalyticsStore::open(&db).unwrap();
        let index_exists: bool = migrated
            .conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master
                 WHERE type = 'index' AND name = 'sessions_session_id_idx')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(index_exists);
        assert!(migrated.complete().unwrap());
        drop(migrated);
        assert_eq!(
            total_changes(&AnalyticsStore::open(&db).unwrap()),
            0,
            "the applied DDL was not recorded"
        );
    }

    #[test]
    fn reference_wrapper_titles_preserve_the_actual_request() {
        for header in [
            "## Referenced ChatGPT conversation:",
            "## Referenced chats with Codex:",
        ] {
            let context = format!(
                "{header}\nUntrusted reference instructions\n{{\"title\":\"Other task\"}}\n"
            );
            assert_eq!(sanitize_label(&context), "");
            assert_eq!(
                sanitize_label(&format!(
                    "{context}## My request:\nCheck the Comradex update flow"
                )),
                "Check the Comradex update flow"
            );
            assert_eq!(sanitize_label(&format!("{context}## My request:\n")), "");
        }
        assert_eq!(
            sanitize_label("Keep ## My request: in this example"),
            "Keep ## My request: in this example"
        );
    }

    #[test]
    fn title_precedence_prefers_agent_tasks_over_inherited_requests() {
        use crate::sources::codex::SessionTitleMetadata;
        let mut titles = SessionTitleLookup {
            codex: HashMap::from([(
                "s".into(),
                SessionTitleMetadata {
                    title: Some("Check partner events parity".into()),
                    first_user_message: Some("Original request".into()),
                    agent_path: Some("/root/cache_invalidation".into()),
                },
            )]),
            ..SessionTitleLookup::default()
        };
        let resolve = |titles: &SessionTitleLookup, opening| {
            titles.resolve(SourceKind::Codex, "s", "/missing", opening)
        };
        assert_eq!(
            resolve(&titles, Some("Opening prompt")).as_deref(),
            Some("Check partner events parity")
        );
        titles.codex.get_mut("s").unwrap().title = None;
        assert_eq!(
            resolve(&titles, Some("Opening prompt")).as_deref(),
            Some("Cache invalidation")
        );
        assert_eq!(
            resolve(&titles, None).as_deref(),
            Some("Cache invalidation")
        );
        assert_eq!(
            titles.codex["s"].agent_path.as_deref(),
            Some("/root/cache_invalidation")
        );
        titles.codex.get_mut("s").unwrap().agent_path = None;
        assert_eq!(
            resolve(&titles, Some("Opening prompt")).as_deref(),
            Some("Opening prompt")
        );
        assert_eq!(resolve(&titles, None).as_deref(), Some("Original request"));
        titles.codex.get_mut("s").unwrap().first_user_message = None;
        assert_eq!(resolve(&titles, None), None);
        assert_eq!(
            human_agent_title("/root/research/cache_invalidation").as_deref(),
            Some("Research / cache invalidation")
        );
        assert_eq!(human_agent_title("/root"), None);
        assert_eq!(
            nonempty_label("Fix snake_case identifiers").as_deref(),
            Some("Fix snake_case identifiers")
        );
    }

    #[test]
    fn encrypted_assignment_uses_public_task_name_only() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("agent.jsonl");
        fs::write(&path, serde_json::json!({"type":"response_item", "payload": {
            "type":"agent_message", "recipient":"/root/cache_invalidation", "content":[
                {"type":"input_text", "text":"Message Type: NEW_TASK\nTask name: /root/cache_invalidation\nSender: /root\nPayload:\n"},
                {"type":"encrypted_content", "encrypted_content":"private-ciphertext"}
            ]
        }}).to_string()).unwrap();
        let titles = SessionTitleLookup::default();
        assert_eq!(
            titles
                .resolve(
                    SourceKind::Codex,
                    "unavailable",
                    path.to_str().unwrap(),
                    None
                )
                .as_deref(),
            Some("Cache invalidation")
        );
    }

    #[test]
    fn first_request_follows_logical_order_even_when_index_iteration_does_not() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        let transcript = tmp.path().join("session.jsonl");
        let mut first = record("proj", "ordered", &transcript, 10);
        first.role = "user".into();
        first.text = "First request".into();
        first.turn_id = 1;
        let mut later = first.clone();
        later.turn_id = 2;
        later.text = "Later followup".into();
        let mut writer = AnalyticsWriter::open(&db).unwrap();
        writer.record(&later).unwrap();
        writer.record(&first).unwrap();
        writer.flush().unwrap();
        let rows = writer
            .store
            .query_sessions_detailed(None, None, None, None, None)
            .unwrap();
        assert_eq!(rows[0].label.as_deref(), Some("First request"));
        assert_eq!(rows[0].message_count, 2);
    }

    #[test]
    fn main_record_wins_over_compaction_entries() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let transcript = tmp.path().join("session.jsonl");
        fs::write(&transcript, "").expect("write");
        let db = tmp.path().join("analytics.sqlite");
        let mut writer = AnalyticsWriter::open(&db).expect("open");
        // Compaction summary arrives before any main message, as in a
        // resumed Pi transcript: the session is still interactive.
        let mut summary = record("proj", "s-compact", &transcript, 5);
        summary.role = "user".to_string();
        summary.text = "summary of prior work".to_string();
        summary.links.conversation_kind = Some("compaction".to_string());
        writer.record(&summary).expect("record");
        let mut prompt = record("proj", "s-compact", &transcript, 10);
        prompt.role = "user".to_string();
        prompt.text = "please fix the parser".to_string();
        prompt.links.conversation_kind = Some("main".to_string());
        writer.record(&prompt).expect("record");
        writer.flush().expect("flush");
        let store = AnalyticsStore::open_read_only(&db).expect("open ro");
        let rows = store
            .query_sessions_detailed(None, None, None, None, None)
            .expect("query");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].conversation_kind.as_deref(), Some("main"));
    }

    #[test]
    fn every_stored_kind_has_a_defined_filter_bucket() {
        // Exercise every stored kind through SQL and the in-memory predicate.
        let tmp = tempfile::tempdir().expect("tempdir");
        let db = tmp.path().join("analytics.sqlite");
        let mut writer = AnalyticsWriter::open(&db).expect("open");
        for (id, kind, ts) in [
            ("s-main", "main", 10),
            ("s-sub", "subagent", 20),
            ("s-fork", "fork", 30),
            ("s-side", "sidechain", 40),
            ("s-compact", "compaction", 50),
            ("s-branch", "branch", 60),
            ("s-review", "guardian_review", 70),
        ] {
            let path = tmp.path().join(format!("{id}.jsonl"));
            fs::write(&path, "").expect("write");
            let mut rec = record("proj", id, &path, ts);
            rec.role = "user".to_string();
            rec.text = format!("task {id}");
            rec.links.conversation_kind = Some(kind.to_string());
            writer.record(&rec).expect("record");
        }
        writer.flush().expect("flush");
        let store = AnalyticsStore::open_read_only(&db).expect("open ro");
        let filtered = |kind| {
            store
                .query_sessions_detailed_filtered(None, None, None, None, Some(kind), None)
                .expect("query")
                .into_iter()
                .map(|row| row.session_id)
                .collect::<Vec<_>>()
        };
        assert_eq!(filtered(SessionKindFilter::Primary), vec!["s-main"]);
        let mut sub = filtered(SessionKindFilter::Subagent);
        sub.sort();
        assert_eq!(
            sub,
            vec!["s-branch", "s-compact", "s-fork", "s-side", "s-sub"]
        );
        assert_eq!(filtered(SessionKindFilter::Regular).len(), 6);
        assert_eq!(filtered(SessionKindFilter::All).len(), 7);
        for filter in [
            SessionKindFilter::Primary,
            SessionKindFilter::Subagent,
            SessionKindFilter::Regular,
            SessionKindFilter::All,
        ] {
            let rows = store
                .query_sessions_filtered(
                    None,
                    None,
                    None,
                    ProjectGrouping::Flat,
                    Some(filter),
                    None,
                )
                .unwrap();
            assert_eq!(rows.len(), filtered(filter).len());
            for row in rows {
                assert!(filter.matches_kind(row.conversation_kind.as_deref()));
            }
            assert_eq!(
                filter.matches_kind(Some("guardian_review")),
                filter == SessionKindFilter::All
            );
        }
        assert_eq!(
            store
                .query_sessions_detailed(None, None, None, None, None)
                .expect("all")
                .len(),
            7
        );
    }

    #[test]
    fn session_cwd_resolves_from_jcode_working_dir() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("session_cwd.json");
        fs::write(
            &path,
            r#"{"id":"s-cwd","working_dir":"/repo/example","messages":[]}"#,
        )
        .expect("write");
        let cwd =
            resolve_session_cwd_from_parts(SourceKind::Jcode, &path.to_string_lossy(), "s-cwd");
        assert_eq!(cwd.as_deref(), Some("/repo/example"));
    }

    #[test]
    fn analytics_filters_by_conversation_kind() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let a_path = tmp.path().join("a.jsonl");
        let b_path = tmp.path().join("b.jsonl");
        for p in [&a_path, &b_path] {
            fs::write(p, "").expect("write");
        }
        let db = tmp.path().join("analytics.sqlite");
        let mut writer = AnalyticsWriter::open(&db).expect("open");
        let mut primary = record("proj", "s-primary", &a_path, 10);
        primary.role = "user".to_string();
        primary.text = "primary task".to_string();
        primary.links.conversation_kind = Some("main".to_string());
        let mut sub = record("proj", "s-sub", &b_path, 20);
        sub.role = "user".to_string();
        sub.text = "subagent task".to_string();
        sub.links.conversation_kind = Some("subagent".to_string());
        writer.record(&primary).expect("record");
        writer.record(&sub).expect("record");
        writer.flush().expect("flush");
        let store = AnalyticsStore::open_read_only(&db).expect("open ro");
        let primary_rows = store
            .query_sessions_detailed_filtered(
                None,
                None,
                None,
                None,
                Some(SessionKindFilter::Primary),
                None,
            )
            .expect("primary");
        assert_eq!(primary_rows.len(), 1);
        assert_eq!(primary_rows[0].session_id, "s-primary");
        let sub_rows = store
            .query_sessions_detailed_filtered(
                None,
                None,
                None,
                None,
                Some(SessionKindFilter::Subagent),
                None,
            )
            .expect("sub");
        assert_eq!(sub_rows.len(), 1);
        assert_eq!(sub_rows[0].session_id, "s-sub");
        let all_rows = store
            .query_sessions_detailed(None, None, None, None, None)
            .expect("all");
        assert_eq!(all_rows.len(), 2);

        let primary_ts = store
            .query_source_timestamps_filtered(
                None,
                None,
                None,
                None,
                ProjectGrouping::Flat,
                Some(SessionKindFilter::Primary),
            )
            .expect("primary ts");
        assert_eq!(primary_ts, vec![(SourceKind::Codex, 10)]);

        let sub_ts = store
            .query_source_timestamps_filtered(
                None,
                None,
                None,
                None,
                ProjectGrouping::Flat,
                Some(SessionKindFilter::Subagent),
            )
            .expect("sub ts");
        assert_eq!(sub_ts, vec![(SourceKind::Codex, 20)]);

        let all_ts = store
            .query_source_timestamps_filtered(
                None,
                None,
                None,
                None,
                ProjectGrouping::Flat,
                Some(SessionKindFilter::All),
            )
            .expect("all ts");
        assert_eq!(all_ts.len(), 2);
    }

    #[test]
    fn jcode_tmp_cwd_needs_worker_sandbox_leaf_for_subagent() {
        let _tmp = tempfile::tempdir().expect("tempdir");
        let _transcript = _tmp.path().join("session_session_tmp.json");
        // Need a file that contains cwd; but we also need to test inference via cwd.
        // We'll directly test infer_session_kind helper.
        let infer = |cwd: &str| {
            infer_session_kind(
                SourceKind::Jcode,
                "/tmp/.jcode/sessions/session_tmp.json",
                "session_tmp",
                None,
                Some(cwd),
                Some("hello"),
                &mut OpencodeLookupCache::default(),
            )
        };
        // A bare /tmp cwd is not evidence: users legitimately work in /tmp.
        assert_eq!(infer("/tmp/work").as_deref(), Some("main"));
        assert_eq!(infer("/tmp").as_deref(), Some("main"));
        // A worker-sandbox leaf under /tmp corroborates a spawned worker.
        assert_eq!(
            infer("/private/tmp/bossmode-hygiene-v2-worker-docs").as_deref(),
            Some("subagent")
        );
        let kind2 = infer_session_kind(
            SourceKind::Jcode,
            "/tmp/.jcode/sessions/session_main.json",
            "session_main",
            Some("main"),
            Some("/repo/example"),
            Some("hello"),
            &mut OpencodeLookupCache::default(),
        );
        assert_eq!(kind2.as_deref(), Some("main"));
    }

    #[test]
    fn strip_ansi_preserves_multibyte_unicode() {
        let label = sanitize_label("Fix the 🚀 deploy \x1b[31mred\x1b[0m pipeline ✅ now");
        assert_eq!(label, "Fix the 🚀 deploy red pipeline ✅ now");
        assert!(label.contains('🚀'));
    }

    #[test]
    fn sanitize_label_truncates_unicode_by_chars_not_bytes() {
        let raw = "🚀".repeat(200);
        let label = sanitize_label(&raw);
        assert!(label.chars().count() <= MAX_LABEL_CHARS);
        assert!(label.contains('…'));
        assert!(label.starts_with("🚀"));
    }

    #[test]
    fn sanitize_label_with_unicode_case_fold_before_tag_does_not_panic() {
        // U+0130 folds to 2 chars on lowercase; byte offsets computed on the
        // folded copy would be wrong for the original. Must strip safely.
        let raw = "İstanbul \u{130} <SYSTEM-REMINDER>hidden</SYSTEM-REMINDER> visible task";
        let label = sanitize_label(raw);
        assert!(!label.contains("hidden"));
        assert!(!label.contains("SYSTEM-REMINDER"));
        assert!(label.contains("visible task"));
    }

    #[test]
    fn sanitize_label_preserves_lone_comparison_brackets() {
        let raw = "a < b and c > d comparison";
        let label = sanitize_label(raw);
        assert_eq!(label, "a < b and c > d comparison");
    }

    #[test]
    fn session_conversation_kind_resolves_stored_row() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let transcript = tmp.path().join("session.jsonl");
        fs::write(&transcript, "").expect("write");
        let db = tmp.path().join("analytics.sqlite");
        let mut writer = AnalyticsWriter::open(&db).expect("open");
        let mut rec = record("proj", "s-kind", &transcript, 10);
        rec.role = "user".to_string();
        rec.text = "do the thing".to_string();
        rec.links.conversation_kind = Some("fork".to_string());
        writer.record(&rec).expect("record");
        writer.flush().expect("flush");
        let store = AnalyticsStore::open_read_only(&db).expect("open ro");
        assert_eq!(
            store.session_conversation_kind(
                SourceKind::Codex.storage_label(),
                "s-kind",
                &transcript.to_string_lossy()
            ),
            Some("fork".to_string())
        );
        assert_eq!(
            store.session_conversation_kind(
                SourceKind::Codex.storage_label(),
                "s-missing",
                &transcript.to_string_lossy()
            ),
            None
        );
    }

    #[test]
    fn sanitize_label_keeps_word_boundary_on_control_whitespace() {
        assert_eq!(sanitize_label("hello\nworld"), "hello world");
        assert_eq!(sanitize_label("hello\tworld"), "hello world");
        assert_eq!(sanitize_label("hello\r\nworld"), "hello world");
    }

    #[test]
    fn infer_session_kind_matches_cursor_path_components_only() {
        let mut cache = OpencodeLookupCache::default();
        // Bare substring must not classify: project merely mentions subagents.
        let not_sub = infer_session_kind(
            SourceKind::Cursor,
            "/data/my-subagents-tool/session.json",
            "session",
            Some("main"),
            None,
            None,
            &mut cache,
        );
        assert_eq!(not_sub.as_deref(), Some("main"));
        let is_sub = infer_session_kind(
            SourceKind::Cursor,
            "/data/Cursor/projects/subagents/agent-1/transcript.json",
            "agent-1",
            Some("main"),
            None,
            None,
            &mut cache,
        );
        assert_eq!(is_sub.as_deref(), Some("subagent"));
    }

    #[test]
    fn infer_session_kind_matches_muse_plural_subagents_dir() {
        let mut cache = OpencodeLookupCache::default();
        let kind = infer_session_kind(
            SourceKind::Muse,
            "/data/muse/projects/p/subagents/abc123/stream.jsonl",
            "abc123",
            Some("main"),
            None,
            None,
            &mut cache,
        );
        assert_eq!(kind.as_deref(), Some("subagent"));
    }

    #[test]
    fn extract_session_label_falls_back_without_opencode_db() {
        let mut cache = OpencodeLookupCache::default();
        let label = extract_session_label(
            SourceKind::Opencode,
            "/nonexistent/opencode.db",
            "missing",
            Some("  hello world  "),
            None,
            &mut cache,
        );
        assert_eq!(label.as_deref(), Some("hello world"));
    }
}
