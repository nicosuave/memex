//! Which sessions never leave this machine: `[sync] exclude`.
//!
//! Everything here errs towards holding back. A session that is not known to be fine is not
//! published, and whatever cannot be read or understood stops the push.

use super::hex;
use crate::analytics::{AnalyticsStore, SessionDetailRow, analytics_path};
use crate::config::{Paths, SyncConfig};
use crate::index::{PublishedFiles, PublishedSegment, StoredTexts};
use crate::types::SourceKind;
use anyhow::{Context, Result, bail};
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};

/// Raise this when the same settings would hold back something else.
const METHOD: &str = "3";
/// As many symbolic links as operating systems follow.
const MAX_LINKS: usize = 40;
/// Reading more records than this takes long enough to say so.
const MANY_RECORDS: usize = 200_000;

/// Why a session is held back. The first that applies is the one reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Reason {
    Folder,
    /// Not in the session list, or without a directory, so nobody can tell.
    Unknown,
    Related,
}

/// The settings, ready to compare with.
pub(super) struct Rules {
    folders: GlobSet,
    names: GlobSet,
    /// Publish sessions even if their folder is not known.
    allow_unknown_folders: bool,
    /// Changes when the settings do.
    pub digest: String,
    /// Paths already compared: many records share few.
    compared: RefCell<HashMap<String, bool>>,
}

impl Rules {
    /// `None` if nothing is to be held back.
    pub fn read(config: &SyncConfig) -> Result<Option<Self>> {
        if config.exclude.is_empty() {
            return Ok(None);
        }
        let mut folders = GlobSetBuilder::new();
        let mut names = GlobSetBuilder::new();
        for setting in &config.exclude {
            add_glob(setting.trim(), &mut folders, &mut names)
                .with_context(|| format!("invalid glob {setting:?} in `[sync] exclude`"))?;
        }
        let allow_unknown_folders = config.allow_unknown_folders.unwrap_or(false);
        // Without the newer setting this stays what it was, so nothing is uploaded again.
        let settings = if allow_unknown_folders {
            serde_json::to_vec(&(METHOD, &config.exclude, "allow_unknown_folders"))?
        } else {
            serde_json::to_vec(&(METHOD, &config.exclude))?
        };
        Ok(Some(Self {
            folders: folders.build()?,
            names: names.build()?,
            allow_unknown_folders,
            digest: hex(&Sha256::digest(settings))[..32].to_string(),
            compared: RefCell::default(),
        }))
    }

    /// Whether this file or folder, or one it is in, is excluded.
    fn excludes_path(&self, path: &str) -> bool {
        if let Some(known) = self.compared.borrow().get(path) {
            return *known;
        }
        let mut forms = vec![path.to_string()];
        if let Some(rest) = path.strip_prefix("~/") {
            forms = vec![
                crate::sources::common::home()
                    .join(rest)
                    .display()
                    .to_string(),
            ];
        }
        if Path::new(&forms[0]).is_absolute() {
            forms.push(resolved(Path::new(&forms[0])).display().to_string());
        }
        let excluded = forms.iter().any(|form| {
            let form = form.replace('\\', "/").to_lowercase();
            let mut parts = form.split('/').filter(|part| !part.is_empty());
            parts.any(|part| self.names.is_match(part))
                || Path::new(&form)
                    .ancestors()
                    .any(|folder| self.folders.is_match(folder))
        });
        self.compared.borrow_mut().insert(path.into(), excluded);
        excluded
    }

    /// Whether a project of this name is excluded.
    pub fn excludes_project(&self, name: &str) -> bool {
        let name = name.to_lowercase();
        self.names.is_match(&name) || name.split('/').any(|part| self.names.is_match(part))
    }
}

fn add_glob(glob: &str, folders: &mut GlobSetBuilder, names: &mut GlobSetBuilder) -> Result<()> {
    #[cfg(windows)]
    let glob = &glob.replace('\\', "/");
    if glob.is_empty() {
        bail!("it is empty");
    }
    let build = |glob: &str, separate| {
        GlobBuilder::new(&glob.to_lowercase())
            .case_insensitive(true)
            .literal_separator(separate)
            .build()
    };
    if glob.contains('/') || glob == "~" {
        for glob in folder_globs(glob)? {
            folders.add(build(&glob, true)?);
        }
    } else {
        names.add(build(glob, false)?);
    }
    Ok(())
}

/// The globs that find a folder by the path that was set, and by where its symbolic links lead.
fn folder_globs(glob: &str) -> Result<Vec<String>> {
    // What is below a folder counts anyway, and `folder/**` alone would miss the folder itself.
    let mut glob = glob;
    while let Some(shorter) = glob.strip_suffix("/**").or_else(|| glob.strip_suffix('/')) {
        glob = shorter;
    }
    let mut parts: VecDeque<&str> = glob.split('/').filter(|part| !part.is_empty()).collect();
    if parts.iter().any(|part| [".", ".."].contains(part)) {
        bail!("it cannot contain `.` or `..`");
    }
    let mut base = PathBuf::from("/");
    let relative = !glob.is_empty() && !glob.starts_with(['/', '~']);
    if glob.starts_with('~') {
        if parts.pop_front() != Some("~") {
            bail!("only `~/` stands for a home directory");
        }
        base = crate::sources::common::home();
    }
    // One of these further on would never match anything.
    if parts.iter().any(|part| part.ends_with('~')) {
        bail!("`~/` must come first");
    }
    if relative {
        return Ok(vec![format!("**/{}", Vec::from(parts).join("/"))]);
    }
    while let Some(part) = parts.pop_front_if(|part| !part.contains(['*', '?', '[', '{', '\\'])) {
        base.push(part);
    }
    let rest: String = parts.iter().map(|part| format!("/{part}")).collect();
    let from = |base: &Path| {
        let base = globset::escape(&base.display().to_string().replace('\\', "/"));
        let glob = format!("{}{rest}", base.trim_end_matches('/'));
        if glob.is_empty() { "/".into() } else { glob }
    };
    Ok(vec![from(&base), from(&resolved(&base))])
}

/// `path` with its symbolic links followed, even if they lead to what is not there right now,
/// such as a disk that is not connected.
fn resolved(path: &Path) -> PathBuf {
    let reversed = |path: &Path| -> Vec<OsString> {
        let parts = path.components().map(|part| part.as_os_str().to_owned());
        parts.rev().collect()
    };
    let mut rest = reversed(path);
    let mut done = PathBuf::new();
    let mut links = 0;
    while let Some(part) = rest.pop() {
        match Path::new(&part).components().next() {
            Some(Component::ParentDir) => drop(done.pop()),
            Some(Component::Normal(_)) => {
                let next = done.join(&part);
                match std::fs::read_link(&next) {
                    Ok(target) if links < MAX_LINKS => {
                        links += 1;
                        rest.extend(reversed(&target));
                    }
                    _ => done = next,
                }
            }
            // An absolute target starts over.
            Some(Component::RootDir | Component::Prefix(_)) => done.push(&part),
            _ => {}
        }
    }
    done
}

/// What the records of one segment say about each session. A segment never changes, so this is
/// kept.
#[derive(Default, Serialize, Deserialize)]
struct Findings {
    method: String,
    sessions: BTreeMap<String, Finding>,
}

#[derive(Default, Serialize, Deserialize)]
struct Finding {
    /// Whether all records come from a source this version knows.
    conversation: bool,
    source: String,
    projects: BTreeSet<String>,
    paths: BTreeSet<String>,
    parents: BTreeSet<String>,
}

impl Findings {
    fn of(segment: &PublishedSegment) -> Result<Self> {
        if segment.len() > MANY_RECORDS {
            eprintln!(
                "sync: reading {} records to find what to hold back; this is needed once",
                segment.len()
            );
        }
        let mut findings = Self {
            method: METHOD.into(),
            ..Self::default()
        };
        segment.read_all(|record: StoredTexts| {
            let Some(id) = record.session_id else { return };
            if !findings.sessions.contains_key(id) {
                let finding = Finding {
                    conversation: true,
                    ..Finding::default()
                };
                findings.sessions.insert(id.into(), finding);
            }
            let Some(finding) = findings.sessions.get_mut(id) else {
                return;
            };
            let add = |set: &mut BTreeSet<String>, text: Option<&str>| {
                if let Some(text) = text.filter(|text| !text.is_empty() && !set.contains(*text)) {
                    set.insert(text.into());
                }
            };
            add(&mut finding.projects, record.project);
            add(&mut finding.paths, record.source_path);
            add(&mut finding.parents, record.parent_session_id);
            if let Some(source) = record.source {
                finding.conversation &= SourceKind::from_label(source).is_some();
                finding.source = source.into();
            }
        })?;
        Ok(findings)
    }

    fn load(directory: &Path, segment: &PublishedSegment) -> Result<Self> {
        let path = directory.join("findings");
        let known: Option<Self> = super::filtered::load(&path);
        if let Some(known) = known.filter(|known| known.method == METHOD) {
            return Ok(known);
        }
        let findings = Self::of(segment)?;
        // Without the file, the next push reads the segment again.
        if let Err(error) = super::filtered::save(&path, &findings) {
            eprintln!("sync: could not remember what was held back: {error:#}");
        }
        Ok(findings)
    }
}

/// Which records of a segment may be published.
pub(super) struct Verdict {
    pub publish: Vec<bool>,
    /// Records that this machine deleted together with their session's entry in the session
    /// list. They are fine where they were published before, and nowhere else.
    pub gone: Vec<bool>,
}

pub(super) struct JudgedSegment {
    pub segment: PublishedSegment,
    pub verdict: Verdict,
}

/// A session that is only in the index.
pub(super) struct Unlisted {
    pub source: String,
    pub project: Option<String>,
}

/// The decision about everything this machine has.
pub(super) struct Selection {
    pub rules: Rules,
    /// The session list this was decided by. Only its entries may be published.
    pub rows: Vec<SessionDetailRow>,
    pub unlisted: BTreeMap<String, Unlisted>,
    listed: HashSet<String>,
    held: HashMap<String, Reason>,
    gone: HashSet<String>,
    /// By transcript: whether any and whether all of its sessions may be published.
    paths: HashMap<String, (bool, bool)>,
    /// Changes when other sessions may be published.
    pub digest: String,
}

/// Decide about every session and every record. `directory` remembers what segments contain.
pub(super) fn judge(
    paths: &Paths,
    rules: Rules,
    published: &PublishedFiles,
    directory: &Path,
) -> Result<(Selection, Vec<JudgedSegment>)> {
    let database = analytics_path(&paths.state);
    let store = AnalyticsStore::open_read_only(&database)
        .context("the session list is needed to tell what to hold back; run `memex index`")?;
    if !store.complete()? {
        bail!("the session list is incomplete, so what to hold back is unknown; run `memex index`");
    }
    let (rows, repositories) = store.sessions_with_repositories()?;
    let segments = published.open_segments()?;
    let mut findings = Vec::new();
    for segment in &segments {
        let directory = directory.join(segment.id().uuid_string());
        findings.push(Findings::load(&directory, segment)?);
    }
    let listed: HashSet<&str> = rows.iter().map(|row| row.session_id.as_str()).collect();
    let mut present = HashSet::new();
    for segment in &segments {
        segment.each_session(|id, records| {
            let alive = |record: &u32| !segment.is_deleted(*record as usize);
            if !listed.contains(id) && records.iter().any(alive) {
                present.insert(id.to_string());
            }
        })?;
    }
    let selection = Selection::decide(rules, rows, &repositories, &findings, &present);
    let mut judged = Vec::new();
    for segment in segments {
        let verdict = selection.verdict(&segment)?;
        judged.push(JudgedSegment { segment, verdict });
    }
    Ok((selection, judged))
}

impl Selection {
    /// `present` are the sessions that are not listed but still have records.
    fn decide(
        rules: Rules,
        rows: Vec<SessionDetailRow>,
        repositories: &[(String, String)],
        findings: &[Findings],
        present: &HashSet<String>,
    ) -> Self {
        let mut held: HashMap<String, Reason> = HashMap::new();
        let mut hold = |id: &str, reason: Reason| match held.get_mut(id) {
            Some(known) => *known = reason.min(*known),
            None => drop(held.insert(id.to_string(), reason)),
        };
        let mut children: HashMap<&str, Vec<&str>> = HashMap::new();
        let mut parents: HashMap<&str, Vec<&str>> = HashMap::new();
        let mut relate = |child, parent| {
            children.entry(parent).or_default().push(child);
            parents.entry(child).or_default().push(parent);
        };
        let listed: HashSet<String> = rows.iter().map(|row| row.session_id.clone()).collect();

        for row in &rows {
            let id = row.session_id.as_str();
            let paths = [
                Some(&row.source_path),
                row.cwd.as_ref(),
                row.git_root.as_ref(),
            ];
            let paths = || paths.into_iter().flatten();
            let projects = [
                Some(&row.project),
                row.repo_project.as_ref(),
                row.assigned_project.as_ref(),
            ];
            let projects = || projects.into_iter().flatten();
            if paths().any(|path| rules.excludes_path(path))
                || projects().any(|name| rules.excludes_project(name))
            {
                hold(id, Reason::Folder);
            }
            let known = row.cwd.is_some() || row.git_root.is_some();
            if id.is_empty() || (!known && !rules.allow_unknown_folders) {
                hold(id, Reason::Unknown);
            }
            if let Some(parent) = &row.parent_session_id {
                relate(id, parent);
            }
        }
        for (id, git_directory) in repositories {
            if rules.excludes_path(git_directory) {
                hold(id, Reason::Folder);
            }
        }
        let mut unlisted = BTreeMap::new();
        for (id, finding) in findings.iter().flat_map(|segment| &segment.sessions) {
            if finding.paths.iter().any(|path| rules.excludes_path(path))
                || finding
                    .projects
                    .iter()
                    .any(|name| rules.excludes_project(name))
            {
                hold(id, Reason::Folder);
            }
            if !finding.conversation || !listed.contains(id) {
                hold(id, Reason::Unknown);
            }
            if present.contains(id) {
                unlisted.entry(id.clone()).or_insert_with(|| Unlisted {
                    source: finding.source.clone(),
                    project: finding.projects.first().cloned(),
                });
            }
            for parent in &finding.parents {
                relate(id, parent);
            }
        }
        let mut gone: HashSet<String> = held
            .iter()
            .filter(|(id, reason)| {
                **reason == Reason::Unknown && !listed.contains(*id) && !present.contains(*id)
            })
            .map(|(id, _)| id.clone())
            .collect();

        // The whole family stays. One that is gone says nothing about the others.
        let mut spreading: Vec<String> = held
            .keys()
            .filter(|id| !gone.contains(*id))
            .cloned()
            .collect();
        while let Some(id) = spreading.pop() {
            let up = parents.get(id.as_str());
            let down = children.get(id.as_str());
            for relative in up.into_iter().chain(down).flatten() {
                if !held.contains_key(*relative) {
                    held.insert(relative.to_string(), Reason::Related);
                    spreading.push(relative.to_string());
                } else if gone.remove(*relative) {
                    spreading.push(relative.to_string());
                }
            }
        }

        let mut paths: HashMap<String, (bool, bool)> = HashMap::new();
        let mut decided = BTreeSet::new();
        for row in &rows {
            let publish = !held.contains_key(&row.session_id);
            let (any, all) = paths
                .entry(row.source_path.clone())
                .or_insert((false, true));
            *any |= publish;
            *all &= publish;
            decided.insert((&row.session_id, &row.source_path, publish));
        }
        let mut digest = Sha256::new_with_prefix(&rules.digest);
        for (id, path, publish) in decided {
            digest.update(format!("{id}\0{path}\0{publish}\n"));
        }
        Self {
            digest: hex(&digest.finalize())[..32].to_string(),
            rules,
            unlisted,
            listed,
            held,
            gone,
            paths,
            rows,
        }
    }

    /// Why a session is held back, or `None` if it may be published.
    pub fn reason(&self, session_id: &str) -> Option<Reason> {
        match self.held.get(session_id) {
            Some(reason) => Some(*reason),
            None if self.listed.contains(session_id) => None,
            None => Some(Reason::Unknown),
        }
    }

    pub fn publishes(&self, session_id: &str) -> bool {
        self.reason(session_id).is_none()
    }

    /// Whether the session was deleted, and nothing else speaks against it.
    pub fn is_gone(&self, session_id: &str) -> bool {
        self.gone.contains(session_id)
            // No segment has any record of it left.
            || !self.knows(session_id)
    }

    /// Whether this machine has the session, or anything that refers to it.
    pub fn knows(&self, session_id: &str) -> bool {
        self.listed.contains(session_id) || self.held.contains_key(session_id)
    }

    /// Whether to publish what a transcript used. Usage may be recorded for transcripts that are
    /// not indexed, and without a session, or with one that goes by another name.
    pub fn publishes_usage(
        &self,
        path: &str,
        session: Option<&str>,
        project: Option<&str>,
    ) -> bool {
        let named = session.filter(|id| self.listed.contains(*id));
        let publish = match (named, self.paths.get(path)) {
            (Some(id), Some((any, _))) => self.publishes(id) && *any,
            (Some(id), None) => self.publishes(id),
            (None, Some((_, all))) => *all,
            (None, None) => false,
        };
        publish
            && !session.is_some_and(|id| self.held.contains_key(id))
            && !self.rules.excludes_path(path)
            && !project.is_some_and(|name| self.rules.excludes_project(name))
    }

    fn verdict(&self, segment: &PublishedSegment) -> Result<Verdict> {
        let mut verdict = Verdict {
            publish: vec![false; segment.len()],
            gone: vec![false; segment.len()],
        };
        let mut held = Vec::new();
        segment.each_session(|id, records| {
            let list = if self.publishes(id) {
                &mut verdict.publish
            } else if self.gone.contains(id) {
                &mut verdict.gone
            } else {
                held.extend_from_slice(records);
                return;
            };
            for record in records {
                list[*record as usize] = true;
            }
        })?;
        // In case a record names several sessions.
        for record in held {
            verdict.publish[record as usize] = false;
            verdict.gone[record as usize] = false;
        }
        Ok(verdict)
    }
}

/// Numbers of records, in one bit each where they are close together.
#[derive(Default)]
pub(super) struct Numbers(BTreeMap<u64, u64>);

impl Numbers {
    pub fn contains(&self, number: u64) -> bool {
        let bits = self.0.get(&(number / 64));
        bits.is_some_and(|bits| bits & (1 << (number % 64)) != 0)
    }

    /// The records that are published. One that shares its number with a record that is held
    /// back is not among them.
    pub fn published(segments: &[JudgedSegment]) -> Result<Self> {
        let mut numbers = Self::default();
        for publish in [true, false] {
            for JudgedSegment { segment, verdict } in segments {
                for (record, number) in segment.doc_ids()?.enumerate() {
                    let Some(number) = number else { continue };
                    let bit = 1 << (number % 64);
                    if verdict.publish[record] != publish {
                        continue;
                    }
                    if !publish {
                        if let Some(bits) = numbers.0.get_mut(&(number / 64)) {
                            *bits &= !bit;
                        }
                    } else if !segment.is_deleted(record) {
                        *numbers.0.entry(number / 64).or_default() |= bit;
                    }
                }
            }
        }
        Ok(numbers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn try_rules(globs: &[&str]) -> Result<Option<Rules>> {
        Rules::read(&SyncConfig {
            exclude: globs.iter().map(|glob| glob.to_string()).collect(),
            ..SyncConfig::default()
        })
    }

    fn rules(globs: &[&str]) -> Rules {
        try_rules(globs).unwrap().unwrap()
    }

    #[test]
    fn a_folder_glob_covers_everything_below() {
        let home = crate::sources::common::home().display().to_string();
        let covered = |glob: &str, path: &str| rules(&[glob]).excludes_path(path);
        for glob in [
            "~/Code/acme-*",
            "~/code/ACME-*/",
            "~/Code/acme-*/**",
            "Code/acme-*",
            "**/acme-*",
            "acme-*",
            "~//Code/{acme-*,other}",
        ] {
            for path in [
                "/Code/acme-backend",
                "/Code/acme-backend/crates/api",
                "/Code/ACME-Backend/.claude/worktrees/fix",
            ] {
                assert!(covered(glob, &format!("{home}{path}")), "{glob} {path}");
            }
            assert!(covered(glob, "~/Code/acme-backend"), "{glob}");
            for path in ["/Code", "/Code/memex", "/Code/my-acme-notes"] {
                assert!(!covered(glob, &format!("{home}{path}")), "{glob} {path}");
            }
        }
        // `*` stays within one folder, `**` does not.
        assert!(!covered("/srv/*/secret", "/srv/a/b/secret"));
        assert!(covered("/srv/**/secret", "/srv/a/b/secret/c"));
        assert!(covered("/", "/anything"));
        assert!(covered("~", &format!("{home}/notes")));
        assert!(rules(&["acme-*"]).excludes_project("ACME-backend"));
        assert!(!rules(&["~/Code/acme-*"]).excludes_project("acme-backend"));
    }

    #[cfg(unix)]
    #[test]
    fn symbolic_links_do_not_hide_a_folder() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let link = root.join("Code");
        // Where it leads is not there, as if the disk were not connected.
        std::os::unix::fs::symlink(root.join("disk/Code"), &link).unwrap();
        let [by_link, by_disk] = [link, root.join("disk/Code")];
        for glob in [&by_link, &by_disk] {
            let rules = rules(&[&format!("{}/acme-*", glob.display())]);
            for folder in [&by_link, &by_disk] {
                let path = |name: &str| folder.join(name).display().to_string();
                assert!(rules.excludes_path(&path("acme-backend/src")));
                assert!(!rules.excludes_path(&path("memex/src")));
            }
        }
    }

    #[test]
    fn settings_that_would_do_nothing_are_errors() {
        assert!(try_rules(&[]).unwrap().is_none());
        for glob in [
            "",
            "  ",
            "a[",
            "/x/{a",
            "~root/x",
            "../x",
            "/a/./b",
            "{~/a,~/b}/c",
        ] {
            let error = format!("{:#}", try_rules(&[glob]).err().expect(glob));
            assert!(error.contains("[sync] exclude`"), "{error}");
        }
    }

    fn row(id: &str, directory: Option<&str>, parent: Option<&str>) -> SessionDetailRow {
        serde_json::from_value(json!({
            "source": "claude", "session_id": id, "source_path": format!("/logs/{id}.jsonl"),
            "project": "plain", "cwd": directory, "started_at": 0, "last_at": 0,
            "message_count": 1, "parent_session_id": parent,
        }))
        .unwrap()
    }

    fn found(id: &str, parent: Option<&str>) -> Findings {
        let finding = Finding {
            conversation: true,
            source: "claude".into(),
            parents: parent.map(str::to_string).into_iter().collect(),
            ..Finding::default()
        };
        Findings {
            method: METHOD.into(),
            sessions: [(id.to_string(), finding)].into(),
        }
    }

    fn decide(
        rows: Vec<SessionDetailRow>,
        repositories: &[(&str, &str)],
        findings: &[Findings],
        present: &[&str],
    ) -> Selection {
        let owned = |(id, path): &(&str, &str)| (id.to_string(), path.to_string());
        Selection::decide(
            rules(&["/work", "secret-*"]),
            rows,
            &repositories.iter().map(owned).collect::<Vec<_>>(),
            findings,
            &present.iter().map(|id| id.to_string()).collect(),
        )
    }

    #[test]
    fn the_whole_family_is_held_back() {
        let open = Some("/open");
        let rows = vec![
            row("grandparent", open, None),
            row("parent", open, Some("grandparent")),
            row("child", Some("/work/x"), Some("parent")),
            row("sibling", open, Some("parent")),
            // Only its records name the parent.
            row("cousin", open, None),
            row("stranger", open, None),
        ];
        let decided = decide(rows, &[], &[found("cousin", Some("grandparent"))], &[]);
        for id in ["grandparent", "parent", "sibling", "cousin"] {
            assert_eq!(decided.reason(id), Some(Reason::Related), "{id}");
        }
        assert_eq!(decided.reason("child"), Some(Reason::Folder));
        assert_eq!(decided.reason("stranger"), None);
    }

    #[test]
    fn what_is_not_known_is_held_back() {
        let open = Some("/open");
        let mut assigned = row("assigned", open, None);
        assigned.assigned_project = Some("Secret-plans".into());
        let rows = vec![
            row("listed", open, None),
            row("nowhere", None, None),
            row("copy", open, None),
            row("copy", Some("/work"), None),
            row("orphan", open, Some("never seen")),
            row("worktree", open, None),
            assigned,
        ];
        let findings = [found("unlisted", None)];
        let repositories = [("worktree", "/work/repo/.git")];
        let decided = decide(rows, &repositories, &findings, &["unlisted"]);
        for (id, reason) in [
            ("listed", None),
            ("nowhere", Some(Reason::Unknown)),
            ("unlisted", Some(Reason::Unknown)),
            ("not even in the index", Some(Reason::Unknown)),
            ("copy", Some(Reason::Folder)),
            ("orphan", None),
            ("worktree", Some(Reason::Folder)),
            ("assigned", Some(Reason::Folder)),
        ] {
            assert_eq!(decided.reason(id), reason, "{id}");
        }
        assert!(!decided.gone.contains("unlisted"));

        let usage = |path: &str, session| decided.publishes_usage(path, session, None);
        assert!(usage("/logs/listed.jsonl", Some("listed")));
        assert!(usage("/logs/listed.jsonl", None));
        assert!(!usage("/logs/copy.jsonl", None));
        assert!(!usage("/logs/copy.jsonl", Some("listed")));
        assert!(!usage("/logs/elsewhere.jsonl", None));
        assert!(!usage("/work/agent.jsonl", Some("listed")));
    }

    #[test]
    fn sessions_without_a_folder_can_be_allowed() {
        let settings = |allow| SyncConfig {
            exclude: vec!["/work".into(), "secret-*".into()],
            allow_unknown_folders: allow,
            ..SyncConfig::default()
        };
        let read = |allow| Rules::read(&settings(allow)).unwrap().unwrap();
        assert_eq!(read(None).digest, read(Some(false)).digest);
        assert_ne!(read(None).digest, read(Some(true)).digest);

        let mut assigned = row("assigned", None, None);
        assigned.assigned_project = Some("Secret-plans".into());
        let mut elsewhere = row("elsewhere", None, None);
        elsewhere.source_path = "/work/agent.jsonl".into();
        let rows = vec![
            row("nowhere", None, None),
            row("private", Some("/work"), None),
            row("child", None, Some("private")),
            assigned,
            elsewhere,
        ];
        let findings = [found("unlisted", None)];
        let present = HashSet::from(["unlisted".to_string()]);
        let decided = Selection::decide(read(Some(true)), rows, &[], &findings, &present);
        for (id, reason) in [
            ("nowhere", None),
            ("child", Some(Reason::Related)),
            ("assigned", Some(Reason::Folder)),
            ("elsewhere", Some(Reason::Folder)),
            ("unlisted", Some(Reason::Unknown)),
        ] {
            assert_eq!(decided.reason(id), reason, "{id}");
        }
    }

    #[test]
    fn a_deleted_session_does_not_take_its_family_along() {
        let open = Some("/open");
        let rows = || {
            vec![
                row("parent", open, None),
                row("child", open, Some("deleted")),
            ]
        };
        let decided = decide(rows(), &[], &[found("deleted", Some("parent"))], &[]);
        assert!(decided.gone.contains("deleted"));
        for id in ["parent", "child"] {
            assert_eq!(decided.reason(id), None, "{id}");
        }
        // While it still has records, it is only unknown.
        let decided = decide(
            rows(),
            &[],
            &[found("deleted", Some("parent"))],
            &["deleted"],
        );
        assert_eq!(decided.reason("parent"), Some(Reason::Related));
        // Once its family is held back, what was published of it has to go as well.
        let rows = vec![row("parent", Some("/work"), None)];
        let decided = decide(rows, &[], &[found("deleted", Some("parent"))], &[]);
        assert!(!decided.gone.contains("deleted"));
    }
}
