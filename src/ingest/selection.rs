//! Resolve event hints without walking transcript trees. Root aliases are
//! translated back to discovery spelling so state and index keys stay stable.

use super::CheckpointSession;
use super::{IngestOptions, PathExcluder, build_path_excluder};
use crate::sources::{self, SourceFile};
use crate::types::SourceKind;
use anyhow::Result;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub(super) enum DirtySelection {
    Paths {
        files: Vec<SourceFile>,
        databases: Vec<SourceFile>,
    },
    Resync,
}

#[derive(Clone, Copy)]
enum Shape {
    Claude,
    Jsonl(SourceKind),
    CodexHome,
    Opencode,
    Cursor,
    PiSettings,
    OpenClaw,
    Copilot,
    Grok,
    Hermes,
    Jcode,
    Muse,
    Antigravity,
    GlobParent,
    Bob,
    Zcode,
    Kiro,
    Kilocode,
    Kimi,
    Goose,
}

struct Root {
    lexical: PathBuf,
    canonical: PathBuf,
    shape: Shape,
}

impl Root {
    fn new(lexical: PathBuf, shape: Shape) -> Self {
        // The watcher canonicalizes the containing directory. Keep matching
        // that spelling after a database or directory has been unlinked.
        let canonical = lexical
            .canonicalize()
            .ok()
            .or_else(|| sources::bob::canonical_alias(&lexical))
            .unwrap_or_else(|| lexical.clone());
        Self {
            lexical,
            canonical,
            shape,
        }
    }

    fn remap(&self, path: &Path) -> Option<PathBuf> {
        path.strip_prefix(&self.lexical)
            .or_else(|_| path.strip_prefix(&self.canonical))
            .ok()
            .map(|relative| {
                // Joining an empty path appends a slash, making a database
                // root look like a directory to stat and the SQLite reader.
                if relative.as_os_str().is_empty() {
                    self.lexical.clone()
                } else {
                    self.lexical.join(relative)
                }
            })
    }
}

fn roots(options: &IngestOptions) -> Vec<Root> {
    let mut roots = Vec::new();
    for root in &options.claude_sources {
        roots.push(Root::new(root.clone(), Shape::Claude));
    }
    for (source, paths) in options.session_roots() {
        // A vanished glob match is absent from the expansion. Keep the
        // parent for tombstone checks on removed trees.
        roots.extend(
            crate::config::glob_watch_roots(options.extra_paths.patterns(source))
                .map(|root| Root::new(root, Shape::GlobParent)),
        );
        if source == SourceKind::Codex {
            roots.extend(
                sources::codex::rollout_roots(&paths)
                    .into_iter()
                    .map(|root| Root::new(root, Shape::Jsonl(source))),
            );
        } else if source == SourceKind::Pi {
            roots.push(Root::new(sources::pi::agent_root(), Shape::PiSettings));
        }
        for mut path in paths {
            let shape = match source {
                SourceKind::Codex => Shape::CodexHome,
                SourceKind::Opencode => Shape::Opencode,
                SourceKind::Cursor => Shape::Cursor,
                SourceKind::Pi | SourceKind::Omp => Shape::Jsonl(source),
                SourceKind::OpenClaw => Shape::OpenClaw,
                SourceKind::Copilot => {
                    path.push("session-state");
                    Shape::Copilot
                }
                SourceKind::Grok => {
                    path.push("sessions");
                    Shape::Grok
                }
                SourceKind::Hermes => Shape::Hermes,
                SourceKind::Jcode => Shape::Jcode,
                SourceKind::Kiro => Shape::Kiro,
                SourceKind::Kimi => Shape::Kimi,
                SourceKind::Muse => Shape::Muse,
                SourceKind::Bob => Shape::Bob,
                SourceKind::Zcode => {
                    path.push("cli/db");
                    Shape::Zcode
                }
                SourceKind::Kilocode => Shape::Kilocode,
                SourceKind::Goose => Shape::Goose,
                SourceKind::Claude
                | SourceKind::Antigravity
                | SourceKind::Chatgpt
                | SourceKind::ClaudeAi => continue,
            };
            roots.push(Root::new(path, shape));
        }
    }
    if options.include_antigravity {
        roots.extend(
            sources::antigravity::profile_roots_for(options.antigravity_paths.as_deref())
                .into_iter()
                .map(|root| Root::new(root, Shape::Antigravity)),
        );
        // A vanished glob match is absent from the expansion above. Keep its
        // watch parent for the same tombstone check as any other deleted tree.
        for entry in options.antigravity_paths.iter().flatten() {
            if crate::config::path_has_glob(&entry.pattern()) {
                roots.push(Root::new(entry.watch_root(), Shape::GlobParent));
            }
        }
    }
    roots
}

pub(super) fn resolve_dirty(
    options: &IngestOptions,
    dirty: &HashSet<PathBuf>,
    state: &CheckpointSession,
) -> Result<DirtySelection> {
    let excluder = build_path_excluder(options)?;
    resolve(&roots(options), dirty, state, &excluder)
}

enum Match {
    Ignore,
    File(SourceKind),
    Database(PathBuf),
    Resync,
}

fn classify(root: &Root, path: &Path) -> Match {
    let relative = path.strip_prefix(&root.lexical).expect("remapped path");
    let parts = relative.iter().collect::<Vec<_>>();
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    let jsonl = path
        .extension()
        .is_some_and(|extension| extension == "jsonl");
    let source = match root.shape {
        Shape::Claude => {
            let subagents = sources::claude::in_subagents_directory(path);
            (jsonl && (!subagents || name.starts_with("agent-")) && (parts.len() <= 2 || subagents))
                .then_some(SourceKind::Claude)
        }
        Shape::Jsonl(SourceKind::Codex) => {
            sources::codex::is_rollout_transcript(path).then_some(SourceKind::Codex)
        }
        Shape::Jsonl(source) => jsonl.then_some(source),
        Shape::CodexHome => {
            return if relative == Path::new("history.jsonl") {
                Match::File(SourceKind::Codex)
            } else {
                Match::Ignore
            };
        }
        Shape::Opencode => {
            if parts.first().is_some_and(|part| *part == "storage")
                && parts
                    .get(1)
                    .is_none_or(|part| ["message", "part", "session"].iter().any(|dir| part == dir))
            {
                // Legacy messages depend on sibling part trees, global session
                // metadata, and database ownership across configured roots.
                return Match::Resync;
            }
            if parts.len() == 1 {
                let database_name = name.strip_suffix("-wal").unwrap_or(name);
                if sources::opencode::is_database_path(database_name) {
                    return Match::Database(path.with_file_name(database_name));
                }
            }
            None
        }
        Shape::Cursor => (jsonl && parts.iter().any(|part| *part == "agent-transcripts"))
            .then_some(SourceKind::Cursor),
        Shape::PiSettings => {
            return if relative == Path::new("settings.json") {
                Match::Resync
            } else {
                Match::Ignore
            };
        }
        Shape::OpenClaw => {
            if parts.len() == 5
                && parts[0] == "agents"
                && parts[2] == "sessions"
                && parts[3] == "cold"
                && name.ends_with(".jsonl.zst")
            {
                return Match::Resync;
            }
            if parts.len() != 4 || parts[0] != "agents" {
                return Match::Ignore;
            }
            // The transcript adapter expands a store hint to its sibling
            // JSONL directory, keeping WAL commits local to the agent.
            if parts[2] == "agent" && name == "openclaw-agent.sqlite" {
                return Match::File(SourceKind::OpenClaw);
            }
            if parts[2] == "sessions" && jsonl {
                let database = root
                    .lexical
                    .join("agents")
                    .join(parts[1])
                    .join("agent/openclaw-agent.sqlite");
                if database.is_file() {
                    return Match::Resync;
                }
                Some(SourceKind::OpenClaw)
            } else {
                None
            }
        }
        Shape::Copilot => {
            if name == "workspace.yaml" {
                return Match::Resync;
            }
            (name == "events.jsonl").then_some(SourceKind::Copilot)
        }
        Shape::Grok => {
            if (2..=3).contains(&parts.len()) && name == "summary.json" {
                return Match::Resync;
            }
            ((2..=3).contains(&parts.len()) && name == "updates.jsonl").then_some(SourceKind::Grok)
        }
        Shape::Hermes => {
            sources::hermes::is_database_in_root(&root.lexical, path).then_some(SourceKind::Hermes)
        }
        Shape::Jcode => {
            (name.starts_with("session_") && name.ends_with(".json")).then_some(SourceKind::Jcode)
        }
        Shape::Muse => (name == "session.jsonl").then_some(SourceKind::Muse),
        Shape::Kiro => ((parts.len() == 3 && name == "messages.jsonl")
            || (parts.len() == 2 && parts[0] == "cli" && jsonl && name != "messages.jsonl"))
            .then_some(SourceKind::Kiro),
        Shape::Kimi => {
            // `<workspace>/<session>/agents/<agent>/wire.jsonl`; task output
            // spools nest deeper under the agent directory.
            (parts.len() == 5 && parts[2] == "agents" && name == "wire.jsonl")
                .then_some(SourceKind::Kimi)
        }
        Shape::Bob => {
            // Bob roots name the exact file, including any custom MEMEX_BOB_DB basename.
            return if path == root.lexical {
                Match::Database(path.to_path_buf())
            } else {
                Match::Ignore
            };
        }
        Shape::Zcode => {
            // One store per db directory; `resolve` routes WAL and shared-memory
            // sidecar hints to the database before classification.
            return if parts.len() == 1 && name == "db.sqlite" {
                Match::Database(path.to_path_buf())
            } else {
                Match::Ignore
            };
        }
        Shape::Kilocode => {
            // One store per data root; `resolve` routes WAL and shared-memory
            // sidecar hints to the database before classification.
            return if parts.len() == 1 && name == "kilo.db" {
                Match::Database(path.to_path_buf())
            } else {
                Match::Ignore
            };
        }
        Shape::Goose => {
            // One store per goose data root; `resolve` routes WAL and
            // shared-memory sidecar hints to the database before classification.
            return if parts.len() == 1 && name == "sessions.db" {
                Match::Database(path.to_path_buf())
            } else {
                Match::Ignore
            };
        }
        Shape::Antigravity => sources::antigravity::is_source_file_in_profile(&root.lexical, path)
            .then_some(SourceKind::Antigravity),
        Shape::GlobParent => None,
    };
    source.map_or(Match::Ignore, Match::File)
}

/// Whether `directory`, below `root`, holds a file that discovery would pick up.
fn holds_sources(root: &Root, directory: &Path, excluder: &PathExcluder) -> bool {
    let relative = directory
        .strip_prefix(&root.lexical)
        .expect("remapped path");
    let parts = relative.iter().collect::<Vec<_>>();
    // These roots also cover caches, workspaces and tools. Rule those out by name
    // instead of walking them.
    let possible = match root.shape {
        // Only files directly in the root count, or, for OpenCode, its storage tree,
        // which `classify` handles.
        Shape::CodexHome
        | Shape::PiSettings
        | Shape::Opencode
        | Shape::Bob
        | Shape::Zcode
        | Shape::Kilocode
        | Shape::Goose => false,
        Shape::Hermes => sources::hermes::may_hold_database(&root.lexical, directory),
        Shape::OpenClaw => {
            parts[0] == "agents"
                && parts.len() <= 3
                && parts
                    .get(2)
                    .is_none_or(|part| *part == "agent" || *part == "sessions")
        }
        Shape::Antigravity => {
            (parts[0] == "conversations" && parts.len() == 1)
                || (parts[0] == "brain" && parts.len() <= 4)
        }
        _ => true,
    };
    possible
        && walkdir::WalkDir::new(directory)
            .min_depth(1)
            .into_iter()
            .flatten()
            .any(|entry| {
                !entry.file_type().is_dir()
                    && !matches!(classify(root, entry.path()), Match::Ignore)
                    && !excluder.is_excluded(entry.path())
            })
}

/// The `<workspace>/<session>` directory whose metadata file `path` is, under a Kimi
/// sessions root.
fn kimi_metadata_session(root: &Path, path: &Path) -> Option<PathBuf> {
    let depth = path.strip_prefix(root).ok()?.components().count();
    sources::kimi::METADATA_FILES.iter().find_map(|name| {
        let name = Path::new(name);
        let levels = name.components().count();
        (depth == 2 + levels && path.ends_with(name))
            .then(|| path.ancestors().nth(levels).map(Path::to_path_buf))
            .flatten()
    })
}

fn resolve(
    roots: &[Root],
    dirty: &HashSet<PathBuf>,
    state: &CheckpointSession,
    excluder: &PathExcluder,
) -> Result<DirtySelection> {
    let mut files = Vec::new();
    let mut databases = Vec::new();
    let mut vanished = HashSet::new();
    for hint in dirty {
        let database_hint = hint
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| {
                name.strip_suffix("-wal")
                    .or_else(|| name.strip_suffix("-journal"))
            })
            .map(|name| hint.with_file_name(name));
        let mut matches = Vec::new();
        let mut known_unmatched = false;
        let mut missing = Vec::new();
        for root in roots {
            // A populated profile can arrive or disappear with a single rename
            // of its parent. A file hint may be a database root itself.
            if !matches!(root.shape, Shape::GlobParent | Shape::PiSettings)
                && (root.lexical.starts_with(hint) || root.canonical.starts_with(hint))
                && !hint.is_file()
                && !excluder.is_excluded(hint)
            {
                return Ok(DirtySelection::Resync);
            }
            // Normalize before remapping: a configured root can be the database
            // file itself, with the WAL beside it rather than beneath it.
            let lookup =
                if matches!(root.shape, Shape::Hermes | Shape::Bob) && !root.lexical.eq(hint) {
                    database_hint.as_deref().unwrap_or(hint)
                } else {
                    hint
                };
            let Some(mut path) = root.remap(lookup) else {
                continue;
            };
            if matches!(root.shape, Shape::Kiro)
                && path.parent().is_some_and(|p| p == root.lexical.join("cli"))
                && path.extension().is_some_and(|ext| ext == "json")
            {
                path.set_extension("jsonl");
                if !path.exists() && !state.contains_file(path.to_string_lossy().as_ref())? {
                    continue;
                }
            }
            if matches!(root.shape, Shape::Kiro)
                && path
                    .strip_prefix(&root.lexical)
                    .is_ok_and(|p| p.components().count() == 3)
                && path.file_name().is_some_and(|n| n == "session.json")
            {
                path.set_file_name("messages.jsonl");
                if !path.exists() && !state.contains_file(path.to_string_lossy().as_ref())? {
                    continue;
                }
            }
            // Session metadata (title, cwd) feeds the main journal's fingerprint.
            if matches!(root.shape, Shape::Kimi)
                && let Some(session_dir) = kimi_metadata_session(&root.lexical, &path)
            {
                path = session_dir.join("agents/main/wire.jsonl");
                if !path.exists() && !state.contains_file(path.to_string_lossy().as_ref())? {
                    continue;
                }
            }
            if excluder.is_excluded(&path) || excluder.is_excluded(hint) {
                continue;
            }
            // SQLite commits may touch only a sidecar; route the hint to the database
            // so classification and the stat below see the file that exists.
            let path = match root.shape {
                Shape::OpenClaw if path.ends_with("agent/openclaw-agent.sqlite-wal") => {
                    path.with_file_name("openclaw-agent.sqlite")
                }
                Shape::Antigravity => path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.strip_suffix("-wal"))
                    .filter(|name| name.ends_with(".db"))
                    .map(|name| path.with_file_name(name))
                    .unwrap_or(path),
                Shape::Zcode => path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| {
                        name.strip_suffix("-wal")
                            .or_else(|| name.strip_suffix("-shm"))
                    })
                    .filter(|name| *name == "db.sqlite")
                    .map(|name| path.with_file_name(name))
                    .unwrap_or(path),
                Shape::Kilocode => path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| {
                        name.strip_suffix("-wal")
                            .or_else(|| name.strip_suffix("-shm"))
                    })
                    .filter(|name| *name == "kilo.db")
                    .map(|name| path.with_file_name(name))
                    .unwrap_or(path),
                Shape::Goose => path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| {
                        name.strip_suffix("-wal")
                            .or_else(|| name.strip_suffix("-shm"))
                    })
                    .filter(|name| *name == "sessions.db")
                    .map(|name| path.with_file_name(name))
                    .unwrap_or(path),
                _ => path,
            };
            if excluder.is_excluded(&path) {
                continue;
            }
            if path == root.lexical && !matches!(root.shape, Shape::Bob) {
                return Ok(DirtySelection::Resync);
            }
            let classification = classify(root, &path);
            let metadata = std::fs::symlink_metadata(&path);
            if matches!(classification, Match::Ignore) {
                // A deleted lock/cache file is noise. A vanished directory
                // containing indexed keys still requires tombstone recovery.
                let Ok(metadata) = metadata.as_ref() else {
                    missing.push(path);
                    continue;
                };
                if matches!(root.shape, Shape::GlobParent) {
                    // With a symlinked glob prefix, an event can use the
                    // canonical parent plus a newly linked (lexical) child.
                    // Neither spelling of the child's target matches that hint.
                    if path != *hint
                        && !metadata.is_file()
                        && roots.iter().any(|target| {
                            !matches!(target.shape, Shape::GlobParent | Shape::PiSettings)
                                && target.lexical.starts_with(&path)
                        })
                    {
                        return Ok(DirtySelection::Resync);
                    }
                    continue;
                }
                // Agents create cache, tool and session directories all the time. One
                // without transcripts must not turn that into global discovery: a file
                // that arrives later has its own event. One that lost its transcripts
                // to a coalesced rename still has indexed keys, like a vanished path.
                if metadata.is_dir() && !holds_sources(root, &path, excluder) {
                    missing.push(path);
                    continue;
                }
                let key = path.to_string_lossy();
                known_unmatched |= state.contains_file(key.as_ref())?
                    || state.opencode_databases.contains_key(key.as_ref());
                if !metadata.is_dir() {
                    continue;
                }
            }
            // Watchers may coalesce a tree rename into its parent directory.
            // A partial batch cannot infer its complete set of affected keys.
            match metadata {
                Ok(metadata) if metadata.is_file() => {}
                _ => return Ok(DirtySelection::Resync),
            }
            let (candidate, database) = match classification {
                Match::Ignore => continue,
                Match::Resync => return Ok(DirtySelection::Resync),
                Match::File(source) => (SourceFile { source, path }, false),
                Match::Database(path) => {
                    if excluder.is_excluded(&path) {
                        continue;
                    }
                    if !path.is_file() {
                        return Ok(DirtySelection::Resync);
                    }
                    let source = if matches!(root.shape, Shape::Bob) {
                        SourceKind::Bob
                    } else if matches!(root.shape, Shape::Zcode) {
                        SourceKind::Zcode
                    } else if matches!(root.shape, Shape::Kilocode) {
                        SourceKind::Kilocode
                    } else if matches!(root.shape, Shape::Goose) {
                        SourceKind::Goose
                    } else {
                        SourceKind::Opencode
                    };
                    (SourceFile { source, path }, true)
                }
            };
            // WalkDir does not follow nested symlinks. A root symlink is valid,
            // but an interior alias must not introduce an undiscovered file.
            for ancestor in candidate.path.ancestors().skip(1) {
                if candidate.path == root.lexical || ancestor == root.lexical {
                    break;
                }
                if std::fs::symlink_metadata(ancestor)
                    .map(|metadata| metadata.file_type().is_symlink())
                    .unwrap_or(true)
                {
                    return Ok(DirtySelection::Resync);
                }
            }
            if !matches.contains(&(candidate.clone(), database)) {
                matches.push((candidate, database));
            }
        }
        if matches.len() > 1 || (matches.is_empty() && known_unmatched) {
            return Ok(DirtySelection::Resync);
        }
        if let Some((candidate, database)) = matches.pop() {
            let target = if database { &mut databases } else { &mut files };
            if !target.contains(&candidate) {
                target.push(candidate);
            }
        } else {
            vanished.extend(missing);
        }
    }
    // Glob parents also see unrelated cache/lock deletions. Check all vanished
    // paths in one checkpoint pass, even when several globs share a prefix.
    if !vanished.is_empty()
        && state
            .file_keys()?
            .iter()
            .chain(state.opencode_databases.keys())
            .any(|key| {
                Path::new(key)
                    .ancestors()
                    .any(|path| vanished.contains(path))
            })
    {
        return Ok(DirtySelection::Resync);
    }
    files.sort_by(|left, right| left.path.cmp(&right.path));
    databases.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(DirtySelection::Paths { files, databases })
}

/// Preserve history's rollout preference using already-known keys plus this
/// batch. No transcript discovery or per-file stats are needed here.
pub(super) fn codex_session_ids(
    options: &IngestOptions,
    state: &CheckpointSession,
    files: &[SourceFile],
) -> Result<HashSet<String>> {
    if !options.include_codex {
        return Ok(HashSet::new());
    }
    let Ok(excluder) = build_path_excluder(options) else {
        // The caller validates these same patterns before resolving a batch.
        return Ok(HashSet::new());
    };
    let rollout_roots =
        sources::codex::rollout_roots(&options.extra_paths.roots(SourceKind::Codex))
            .into_iter()
            .map(|root| Root::new(root, Shape::Jsonl(SourceKind::Codex)))
            .collect::<Vec<_>>();
    Ok(state
        .file_keys()?
        .iter()
        .map(Path::new)
        .chain(
            files
                .iter()
                .filter(|file| file.source == SourceKind::Codex)
                .map(|file| file.path.as_path()),
        )
        .filter(|path| !sources::codex::is_history_path(path))
        .filter(|path| {
            rollout_roots.iter().any(|root| {
                root.remap(path).is_some_and(|mapped| {
                    sources::codex::is_rollout_transcript(&mapped) && !excluder.is_excluded(&mapped)
                })
            })
        })
        .filter_map(sources::codex::session_id_from_path)
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{IndexedToolContentLimits, UserConfig};
    use crate::state::{FileState, IngestState};

    fn checkpoint(temp: &tempfile::TempDir, state: &IngestState) -> CheckpointSession {
        let paths = crate::config::Paths::new(Some(temp.path().join("checkpoint"))).unwrap();
        paths.ensure_dirs().unwrap();
        let lease =
            crate::lease::IngestLease::acquire(&paths, "test", std::time::Duration::ZERO).unwrap();
        let path = paths.state.join("ingest.json");
        state.save_with_lease(&path, &lease).unwrap();
        CheckpointSession::open(&path, &lease, false, None).unwrap()
    }
    use crate::test_support::{EnvVarGuard, env_lock};

    fn options() -> IngestOptions {
        IngestOptions {
            claude_sources: Vec::new(),
            include_agents: false,
            include_reasoning: false,
            include_codex: false,
            include_opencode: false,
            include_cursor: false,
            include_pi: false,
            include_omp: false,
            include_openclaw: false,
            include_copilot: false,
            include_grok: false,
            include_hermes: false,
            include_jcode: false,
            include_muse: false,
            include_antigravity: false,
            antigravity_paths: None,
            extra_paths: Default::default(),
            include_bob: false,
            include_zcode: false,
            include_kilocode: false,
            include_kimi: false,
            include_goose: false,
            include_chatgpt: false,
            include_claude_ai: false,
            include_kiro: false,
            exclude_patterns: Vec::new(),
            embeddings: false,
            backfill_embeddings: false,
            model: Default::default(),
            embed_runtime: UserConfig::default().resolve_embed_runtime().unwrap(),
            tool_content_limits: IndexedToolContentLimits::default(),
            embedding_budget: None,
            redaction: std::sync::Arc::new(crate::redact::Redactor::disabled()),
        }
    }

    fn file_state() -> FileState {
        FileState {
            size: 3,
            mtime: 0,
            offset: 3,
            turn_id: 0,
            legacy_turn_id: None,
            parser_version: 0,
            pending_tool_calls: Default::default(),
            codex_metadata_offsets: None,
            identity: Default::default(),
            claude_background: None,
        }
    }

    fn write(path: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "{}\n").unwrap();
    }

    fn select(roots: &[Root], path: &Path) -> DirtySelection {
        let temp = tempfile::tempdir().unwrap();
        resolve(
            roots,
            &HashSet::from([path.to_path_buf()]),
            &checkpoint(&temp, &IngestState::default()),
            &PathExcluder::build(&[]).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn antigravity_glob_picks_up_new_profiles_wal_and_directory_renames() {
        let _guard = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().join("profiles");
        let mut options = options();
        options.include_antigravity = true;
        options.antigravity_paths = Some(vec![crate::config::AntigravityPath {
            path: parent.join("*/store").to_string_lossy().into_owned(),
            resume: false,
        }]);
        let state = checkpoint(&temp, &IngestState::default());
        let account = parent.join("account");
        let database = account.join("store/conversations/abc.db");
        let unrelated = account.join("other/conversations/abc.db");
        write(&unrelated);
        let hints = HashSet::from([unrelated.clone(), unrelated.parent().unwrap().to_path_buf()]);
        assert!(matches!(
            resolve_dirty(&options, &hints, &state).unwrap(),
            DirtySelection::Paths { files, databases } if files.is_empty() && databases.is_empty()
        ));
        write(&database);
        let wal = database
            .canonicalize()
            .unwrap()
            .with_file_name("abc.db-wal");
        let DirtySelection::Paths { files, databases } =
            resolve_dirty(&options, &HashSet::from([wal, unrelated]), &state).unwrap()
        else {
            panic!("expected targeted selection");
        };
        assert!(databases.is_empty());
        assert_eq!(
            files,
            vec![SourceFile {
                source: SourceKind::Antigravity,
                path: database
            }]
        );
        assert!(matches!(
            resolve_dirty(&options, &HashSet::from([account]), &state).unwrap(),
            DirtySelection::Resync
        ));
    }

    #[test]
    fn claude_home_under_a_subagents_directory_selects_its_sessions() {
        let temp = tempfile::tempdir().unwrap();
        let projects = temp.path().join("subagents/claude/projects");
        let session = projects.join("-work/2f0c.jsonl");
        let journal = projects.join("-work/2f0c/subagents/journal.jsonl");
        write(&session);
        write(&journal);
        let mut options = options();
        options.claude_sources = vec![projects];
        let state = checkpoint(&temp, &IngestState::default());
        let hints = HashSet::from([session.clone(), journal]);
        let DirtySelection::Paths { files, .. } = resolve_dirty(&options, &hints, &state).unwrap()
        else {
            panic!("expected targeted selection");
        };
        assert_eq!(
            files,
            vec![SourceFile {
                source: SourceKind::Claude,
                path: session,
            }]
        );
    }

    #[test]
    fn hermes_dirty_hints_select_root_and_profile_transcripts() {
        let _guard = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("custom-hermes");
        let _env = EnvVarGuard::set_os(&[("HERMES_PROFILE_ROOTS", Some(root.as_os_str()))]);
        let mut options = options();
        options.include_hermes = true;
        let state = checkpoint(&temp, &IngestState::default());
        for relative in ["state.db", "profiles/work/state.db"] {
            let database = root.join(relative);
            write(&database);
            for suffix in ["", "-wal", "-journal"] {
                let hint = database.with_file_name(format!("state.db{suffix}"));
                let selection = resolve_dirty(&options, &HashSet::from([hint]), &state).unwrap();
                let DirtySelection::Paths { files, databases } = selection else {
                    panic!("expected a targeted Hermes transcript");
                };
                assert!(databases.is_empty());
                assert_eq!(
                    files,
                    vec![SourceFile {
                        source: SourceKind::Hermes,
                        path: database.clone(),
                    }]
                );
            }
        }
    }

    #[test]
    fn kimi_metadata_hints_refresh_the_main_journal() {
        let _guard = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("kimi-home");
        let _env = EnvVarGuard::set_os(&[("KIMI_CODE_HOME", Some(home.as_os_str()))]);
        let mut options = options();
        options.include_kimi = true;
        let state = checkpoint(&temp, &IngestState::default());
        let session = home.join("sessions/wd_repo_0123456789ab/session_a");
        let main = session.join("agents/main/wire.jsonl");
        write(&main);
        // The root `state.json` and the legacy `session-meta/` location both feed it.
        for metadata in ["state.json", "session-meta/state.json"] {
            let selection =
                resolve_dirty(&options, &HashSet::from([session.join(metadata)]), &state).unwrap();
            let DirtySelection::Paths { files, databases } = selection else {
                panic!("expected the main Kimi journal");
            };
            assert!(databases.is_empty());
            assert_eq!(
                files,
                vec![SourceFile {
                    source: SourceKind::Kimi,
                    path: main.clone(),
                }]
            );
        }
    }

    #[test]
    fn hermes_profile_directory_hints_match_discovery() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("profiles");
        let database = root.join("work/state.db");
        write(&database);
        let DirtySelection::Paths { files, databases } =
            select(&[Root::new(root, Shape::Hermes)], &database)
        else {
            panic!("expected a targeted profile transcript");
        };
        assert!(databases.is_empty());
        assert_eq!(
            files,
            vec![SourceFile {
                source: SourceKind::Hermes,
                path: database
            }]
        );
    }

    #[test]
    fn hermes_database_file_root_hints_request_resync() {
        let _guard = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let database = temp.path().join("state.db");
        write(&database);
        let _env = EnvVarGuard::set_os(&[("HERMES_PROFILE_ROOTS", Some(database.as_os_str()))]);
        let mut options = options();
        options.include_hermes = true;
        let state = checkpoint(&temp, &IngestState::default());
        for suffix in ["", "-wal"] {
            let hint = database.with_file_name(format!("state.db{suffix}"));
            assert!(matches!(
                resolve_dirty(&options, &HashSet::from([hint]), &state).unwrap(),
                DirtySelection::Resync
            ));
        }
    }

    #[test]
    fn bob_database_commits_target_the_database() {
        let _guard = crate::test_support::env_lock();
        let temp = tempfile::tempdir().unwrap();
        let database = temp.path().join("bob.db");
        write(&database);
        let _env = crate::test_support::EnvVarGuard::set_os(&[(
            "MEMEX_BOB_DB",
            Some(database.as_os_str()),
        )]);
        // A database that is not configured is ignored even with the default name.
        let stray = temp.path().join("other").join("bob.db");
        write(&stray);
        let roots = [Root::new(database.clone(), Shape::Bob)];
        let DirtySelection::Paths { files, databases } = select(&roots, &stray) else {
            panic!("unexpected resync for a stray database")
        };
        assert!(files.is_empty() && databases.is_empty());
        for hint in ["bob.db", "bob.db-wal", "bob.db-journal"] {
            let DirtySelection::Paths { files, databases } =
                select(&roots, &temp.path().join(hint))
            else {
                panic!("unexpected resync for {hint}")
            };
            assert!(files.is_empty(), "{hint}");
            assert_eq!(
                databases,
                vec![SourceFile {
                    source: SourceKind::Bob,
                    path: database.clone(),
                }],
                "{hint}"
            );
        }
        let DirtySelection::Paths { files, databases } =
            select(&roots, &temp.path().join("bob.db-shm"))
        else {
            panic!("unexpected resync for shm")
        };
        assert!(files.is_empty() && databases.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn linked_archive_under_a_linked_glob_prefix_reconciles() {
        let _guard = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let archive = temp.path().join("archive");
        let alias = temp.path().join("alias");
        std::fs::create_dir(&archive).unwrap();
        std::os::unix::fs::symlink(&archive, &alias).unwrap();
        let mut options = options();
        options.include_pi = true;
        options.extra_paths.pi_paths = vec![alias.join("*/pi").to_string_lossy().into_owned()];
        let target = temp.path().join("target");
        write(&target.join("pi/session.jsonl"));
        let hint = archive.canonicalize().unwrap().join("account");
        std::os::unix::fs::symlink(target, &hint).unwrap();
        assert!(matches!(
            select(&roots(&options), &hint),
            DirtySelection::Resync
        ));
    }

    #[cfg(unix)]
    #[test]
    fn removed_bob_database_under_an_alias_reconciles() {
        let temp = tempfile::tempdir().unwrap();
        let database = temp.path().join("store/bob.db");
        write(&database);
        let alias = temp.path().join("alias");
        std::os::unix::fs::symlink(database.parent().unwrap(), &alias).unwrap();
        let hint = database.canonicalize().unwrap();
        std::fs::remove_file(database).unwrap();
        let root = Root::new(alias.join("bob.db"), Shape::Bob);
        assert!(matches!(select(&[root], &hint), DirtySelection::Resync));
    }

    #[test]
    fn openclaw_reconciles_only_the_agent_with_a_database() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let roots = [Root::new(root.to_path_buf(), Shape::OpenClaw)];
        let database = root.join("agents/team/agent/openclaw-agent.sqlite");
        let legacy = root.join("agents/team/sessions/session.jsonl");
        let other = root.join("agents/other/sessions/session.jsonl");
        write(&legacy);
        write(&other);
        write(&database);
        let wal = database
            .canonicalize()
            .unwrap()
            .with_file_name("openclaw-agent.sqlite-wal");
        let cold = root.join("agents/team/sessions/cold/session.jsonl.zst");
        write(&cold);
        for hint in [&database, &wal] {
            assert!(
                matches!(select(&roots, hint), DirtySelection::Paths { files, .. }
                if files.len() == 1 && files[0].path == database && files[0].source == SourceKind::OpenClaw)
            );
        }
        for hint in [&legacy, &cold] {
            assert!(matches!(select(&roots, hint), DirtySelection::Resync));
        }
        assert!(
            matches!(select(&roots, &other), DirtySelection::Paths { files, .. } if files.len() == 1)
        );
        let unrelated = root.join("agents/team/workspace/cache");
        std::fs::create_dir_all(&unrelated).unwrap();
        assert!(
            matches!(select(&roots, &unrelated), DirtySelection::Paths { files, databases } if files.is_empty() && databases.is_empty())
        );
        std::fs::remove_file(&database).unwrap();
        assert!(matches!(select(&roots, &database), DirtySelection::Resync));
        assert!(
            matches!(select(&roots, &legacy), DirtySelection::Paths { files, .. } if files.len() == 1)
        );
    }

    #[test]
    fn direct_selection_matches_all_source_discovery_shapes() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("cli/id.jsonl");
        write(&path);
        assert!(
            matches!(select(&[Root::new(temp.path().to_owned(), Shape::Kiro)], &path.with_extension("json")), DirtySelection::Paths { files, .. } if files[0].path == path)
        );
        let cases = [
            (Shape::Kiro, "cli/id.jsonl", SourceKind::Kiro),
            (Shape::Claude, "project/session.jsonl", SourceKind::Claude),
            (
                Shape::Claude,
                "project/session/subagents/agent-worker.jsonl",
                SourceKind::Claude,
            ),
            (
                Shape::Jsonl(SourceKind::Codex),
                "2026/rollout.jsonl",
                SourceKind::Codex,
            ),
            (
                Shape::Jsonl(SourceKind::Codex),
                "2026/rollout.jsonl.zst",
                SourceKind::Codex,
            ),
            (Shape::CodexHome, "history.jsonl", SourceKind::Codex),
            (
                Shape::Cursor,
                "project/agent-transcripts/id/worker.jsonl",
                SourceKind::Cursor,
            ),
            (
                Shape::Jsonl(SourceKind::Pi),
                "project/session.jsonl",
                SourceKind::Pi,
            ),
            (
                Shape::Jsonl(SourceKind::Omp),
                "project/session.jsonl",
                SourceKind::Omp,
            ),
            (
                Shape::OpenClaw,
                "agents/main/sessions/session.jsonl",
                SourceKind::OpenClaw,
            ),
            (Shape::Copilot, "session/events.jsonl", SourceKind::Copilot),
            (Shape::Grok, "session/updates.jsonl", SourceKind::Grok),
            (
                Shape::Grok,
                "project/session/updates.jsonl",
                SourceKind::Grok,
            ),
            (Shape::Jcode, "project/session_one.json", SourceKind::Jcode),
            (Shape::Muse, "project/id/session.jsonl", SourceKind::Muse),
            (
                Shape::Kimi,
                "project/session/agents/agent-0/wire.jsonl",
                SourceKind::Kimi,
            ),
            (
                Shape::Antigravity,
                "conversations/abc.db",
                SourceKind::Antigravity,
            ),
            (
                Shape::Antigravity,
                "brain/comp/.system_generated/logs/overview.txt",
                SourceKind::Antigravity,
            ),
            (
                Shape::Antigravity,
                "brain/comp/.system_generated/logs/transcript.jsonl",
                SourceKind::Antigravity,
            ),
            (
                Shape::Antigravity,
                "brain/comp/.system_generated/logs/transcript_full.jsonl",
                SourceKind::Antigravity,
            ),
        ];
        for (shape, relative, source) in cases {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join(relative);
            write(&path);
            let DirtySelection::Paths { files, databases } =
                select(&[Root::new(temp.path().to_path_buf(), shape)], &path)
            else {
                panic!("unexpected resync for {relative}")
            };
            assert_eq!(files, vec![SourceFile { source, path }]);
            assert!(databases.is_empty());
        }
        for name in ["opencode.db", "opencode-work.db"] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join(name);
            write(&path);
            let wal = temp.path().join(format!("{name}-wal"));
            write(&wal);
            for hint in [&path, &wal] {
                let DirtySelection::Paths { files, databases } = select(
                    &[Root::new(temp.path().to_path_buf(), Shape::Opencode)],
                    hint,
                ) else {
                    panic!("unexpected database resync")
                };
                assert!(files.is_empty());
                assert_eq!(
                    databases,
                    vec![SourceFile {
                        source: SourceKind::Opencode,
                        path: path.clone()
                    }]
                );
            }
        }
    }

    #[test]
    fn selection_ignores_files_outside_discovery_shapes() {
        let cases = [
            (Shape::Claude, "project/deep/session.jsonl"),
            (Shape::Claude, "project/id/subagents/workflow.jsonl"),
            (Shape::Cursor, "project/session.jsonl"),
            (Shape::OpenClaw, "agents/main/sessions/nested/session.jsonl"),
            (Shape::OpenClaw, "agents/main/other/openclaw-agent.sqlite"),
            (
                Shape::OpenClaw,
                "agents/main/agent/openclaw-agent.sqlite-shm",
            ),
            (Shape::OpenClaw, "agents/main/agent/other.db"),
            (Shape::Copilot, "id/notes.jsonl"),
            (Shape::Grok, "updates.jsonl"),
            (Shape::Grok, "a/b/c/updates.jsonl"),
            (Shape::Hermes, "nested/state.db"),
            (Shape::Hermes, "profiles/work/nested/state.db"),
            (Shape::Hermes, "state.db-shm"),
            (Shape::Hermes, "request.json"),
            (Shape::Jcode, "notes.json"),
            (Shape::Muse, "notes.jsonl"),
            (Shape::Antigravity, "notes/abc.db"),
            (Shape::Antigravity, "conversations/backup/abc.db"),
            (
                Shape::Antigravity,
                "notes/.system_generated/logs/transcript.jsonl",
            ),
            (Shape::Kiro, "project/id/snapshots/messages.jsonl"),
            (Shape::Kiro, "project/id/session.json"),
            (Shape::Kimi, "project/session/wire.jsonl"),
            (Shape::Kimi, "project/session/state.json"),
            (
                Shape::Kimi,
                "project/session/agents/main/tasks/bash-1/wire.jsonl",
            ),
            (Shape::Opencode, "nested/opencode.db"),
            (Shape::Opencode, "other.db-wal"),
            (Shape::CodexHome, "settings.json"),
            (Shape::PiSettings, "other.json"),
        ];
        for (shape, relative) in cases {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join(relative);
            write(&path);
            assert!(
                matches!(select(&[Root::new(temp.path().to_path_buf(), shape)], &path),
                DirtySelection::Paths { files, databases } if files.is_empty() && databases.is_empty())
            );
        }
    }

    #[test]
    fn directories_without_transcripts_do_not_force_resync() {
        for (shape, relative) in [
            (Shape::CodexHome, "worktrees/project/target"),
            (Shape::PiSettings, "worktrees/project/target"),
            (Shape::Opencode, "worktrees/project/target"),
            (Shape::Opencode, "storage/session_diff"),
            (Shape::Hermes, "cache/scratch/t0"),
            (Shape::Hermes, "profiles/work/cache"),
            (Shape::Hermes, "profiles/work"),
            (Shape::Claude, "project/session/tool-results"),
            (Shape::Jsonl(SourceKind::Codex), "2026/12/23"),
            (Shape::Jsonl(SourceKind::Pi), "project"),
            (Shape::Cursor, "project/terminals"),
            (Shape::OpenClaw, "workspace/cache"),
            (Shape::OpenClaw, "agents/team/sessions"),
            (Shape::Copilot, "session/checkpoints"),
            (Shape::Grok, "project/session"),
            (Shape::Jcode, "project"),
            (Shape::Muse, "project/id"),
            (Shape::Antigravity, "cache/x"),
            (Shape::Antigravity, "brain/comp/.system_generated/logs"),
            (Shape::Zcode, "backup"),
            (Shape::Kiro, "project/id/snapshots"),
            (Shape::Kilocode, "snapshot/x"),
            (Shape::Kimi, "project/session/agents/main/tasks"),
            (Shape::Goose, "backup"),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let directory = temp.path().join(relative);
            write(&directory.join("nested/output.txt"));
            assert!(
                matches!(select(&[Root::new(temp.path().to_path_buf(), shape)], &directory),
                DirtySelection::Paths { files, databases } if files.is_empty() && databases.is_empty()),
                "{relative}"
            );
        }
    }

    #[test]
    fn directories_that_arrive_with_transcripts_reconcile() {
        for (shape, directory, transcript) in [
            (Shape::Hermes, "profiles", "work/state.db"),
            (Shape::Hermes, "profiles/work", "state.db"),
            (Shape::Claude, "project", "session.jsonl"),
            (Shape::Claude, "project/session", "subagents/agent-a.jsonl"),
            (Shape::Jsonl(SourceKind::Codex), "2026", "12/rollout.jsonl"),
            (Shape::Cursor, "project", "agent-transcripts/id/a.jsonl"),
            (Shape::OpenClaw, "agents/team", "sessions/session.jsonl"),
            (Shape::Copilot, "session", "events.jsonl"),
            (Shape::Grok, "project", "session/updates.jsonl"),
            (Shape::Antigravity, "conversations", "abc.db"),
            (
                Shape::Antigravity,
                "brain",
                "comp/.system_generated/logs/transcript.jsonl",
            ),
            (Shape::Kimi, "project/session", "agents/main/wire.jsonl"),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let roots = [Root::new(temp.path().to_path_buf(), shape)];
            let directory = temp.path().join(directory);
            let transcript = directory.join(transcript);
            write(&transcript);
            assert!(
                matches!(select(&roots, &directory), DirtySelection::Resync),
                "{}",
                transcript.display()
            );
            let excluded =
                PathExcluder::build(&[transcript.to_string_lossy().into_owned()]).unwrap();
            assert!(matches!(
                resolve(
                    &roots,
                    &HashSet::from([directory]),
                    &checkpoint(&temp, &IngestState::default()),
                    &excluded,
                )
                .unwrap(),
                DirtySelection::Paths { .. }
            ));
        }
    }

    #[test]
    fn a_directory_that_lost_its_indexed_transcripts_reconciles() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("projects");
        let project = root.join("project");
        std::fs::create_dir_all(&project).unwrap();
        let mut state = IngestState::default();
        state.files.insert(
            project.join("moved.jsonl").to_string_lossy().into_owned(),
            file_state(),
        );
        assert!(matches!(
            resolve(
                &[Root::new(root, Shape::Claude)],
                &HashSet::from([project]),
                &checkpoint(&temp, &state),
                &PathExcluder::build(&[]).unwrap(),
            )
            .unwrap(),
            DirtySelection::Resync
        ));
    }

    #[test]
    fn selection_reconciles_dependencies_deletions_and_overlap() {
        for (shape, relative) in [
            (Shape::Opencode, "storage/message/ses_a/message.json"),
            (Shape::Opencode, "storage/part/msg_a/part.json"),
            (Shape::Opencode, "storage/session/project/ses_a.json"),
            (Shape::PiSettings, "settings.json"),
            (Shape::Copilot, "id/workspace.yaml"),
            (Shape::Grok, "id/summary.json"),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join(relative);
            write(&path);
            assert!(matches!(
                select(&[Root::new(temp.path().to_path_buf(), shape)], &path),
                DirtySelection::Resync
            ));
        }
        let temp = tempfile::tempdir().unwrap();
        let root = Root::new(temp.path().to_path_buf(), Shape::Jsonl(SourceKind::Pi));
        assert!(matches!(
            select(&[root], &temp.path().join("removed.jsonl")),
            DirtySelection::Resync
        ));
        let path = temp.path().join("session.jsonl");
        write(&path);
        let roots = [
            Root::new(temp.path().to_path_buf(), Shape::Jsonl(SourceKind::Pi)),
            Root::new(temp.path().to_path_buf(), Shape::Jsonl(SourceKind::Omp)),
        ];
        assert!(matches!(select(&roots, &path), DirtySelection::Resync));
        assert!(matches!(
            select(&roots, temp.path()),
            DirtySelection::Resync
        ));
    }

    #[cfg(unix)]
    #[test]
    fn selection_preserves_lexical_root_alias_and_exclusions() {
        let temp = tempfile::tempdir().unwrap();
        let real = temp.path().join("real");
        let path = real.join("session.jsonl");
        write(&path);
        let alias = temp.path().join("alias");
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let roots = [Root::new(alias.clone(), Shape::Jsonl(SourceKind::Pi))];
        let canonical_hint = path.canonicalize().unwrap();
        let DirtySelection::Paths { files, .. } = select(&roots, &canonical_hint) else {
            panic!("root alias should resolve")
        };
        assert_eq!(files[0].path, alias.join("session.jsonl"));
        let exclusions =
            PathExcluder::build(&[alias.join("**").to_string_lossy().into_owned()]).unwrap();
        assert!(matches!(resolve(&roots, &HashSet::from([canonical_hint]),
            &checkpoint(&temp, &IngestState::default()), &exclusions).unwrap(), DirtySelection::Paths { files, databases }
            if files.is_empty() && databases.is_empty()));
    }

    #[test]
    fn selection_uses_overrides_and_preserves_known_codex_history_dedupe() {
        let _lock = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("custom-codex");
        let sessions = temp.path().join("custom-pi");
        let _env = EnvVarGuard::set(&[
            ("CODEX_HOME", Some(home.to_str().unwrap())),
            (
                "PI_CODING_AGENT_SESSION_DIR",
                Some(sessions.to_str().unwrap()),
            ),
        ]);
        let known_id = "11111111-1111-1111-1111-111111111111";
        let new_id = "22222222-2222-2222-2222-222222222222";
        let known = home.join(format!("sessions/rollout-{known_id}.jsonl"));
        let new = home.join(format!("archived_sessions/rollout-{new_id}.jsonl"));
        let history = home.join("history.jsonl");
        let pi = sessions.join("project/session.jsonl");
        for path in [&known, &new, &history, &pi] {
            write(path);
        }
        let mut options = options();
        options.include_codex = true;
        options.include_pi = true;
        let mut state = IngestState::default();
        state
            .files
            .insert(known.to_string_lossy().into_owned(), file_state());
        let state = checkpoint(&temp, &state);
        let DirtySelection::Paths { files, databases } = resolve_dirty(
            &options,
            &HashSet::from([history.clone(), new.clone(), pi.clone()]),
            &state,
        )
        .unwrap() else {
            panic!("overridden sources should resolve directly")
        };
        assert!(databases.is_empty());
        assert_eq!(files.len(), 3);
        assert!(files.contains(&SourceFile {
            source: SourceKind::Pi,
            path: pi
        }));
        assert_eq!(
            codex_session_ids(&options, &state, &files).unwrap(),
            HashSet::from([known_id.to_string(), new_id.to_string()])
        );
        options.exclude_patterns = vec![known.to_string_lossy().into_owned()];
        assert_eq!(
            codex_session_ids(&options, &state, &files).unwrap(),
            HashSet::from([new_id.to_string()])
        );
    }

    #[test]
    fn selection_matches_actual_discovery_for_overridden_sources() {
        let _lock = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let claude = temp.path().join("claude");
        let codex = temp.path().join("codex");
        let pi = temp.path().join("pi");
        let opencode = temp.path().join("opencode");
        let _env = EnvVarGuard::set(&[
            ("CODEX_HOME", Some(codex.to_str().unwrap())),
            ("PI_CODING_AGENT_SESSION_DIR", Some(pi.to_str().unwrap())),
            ("OPENCODE_DATA_DIR", Some(opencode.to_str().unwrap())),
        ]);
        let mut dirty = HashSet::new();
        for (root, relative) in [
            (&claude, "project/main.jsonl"),
            (&claude, "project/deep/ignored.jsonl"),
            (&claude, "project/id/subagents/agent-child.jsonl"),
            (&claude, "project/id/subagents/workflow.jsonl"),
            (&claude, "project/notes.txt"),
            (&codex, "sessions/2026/rollout.jsonl"),
            (&codex, "archived_sessions/old.jsonl"),
            (&codex, "outside.jsonl"),
            (&codex, "history.jsonl"),
            (&pi, "project/deep/session.jsonl"),
            (&pi, "project/notes.txt"),
            (&opencode, "opencode.db"),
            (&opencode, "opencode-work.db"),
            (&opencode, "nested/opencode-ignored.db"),
            (&opencode, "other.db"),
        ] {
            let path = root.join(relative);
            write(&path);
            dirty.insert(path);
        }
        let mut options = options();
        options.claude_sources = vec![claude.clone()];
        options.include_codex = true;
        options.include_pi = true;
        options.include_opencode = true;
        let DirtySelection::Paths { files, databases } = resolve_dirty(
            &options,
            &dirty,
            &checkpoint(&temp, &IngestState::default()),
        )
        .unwrap() else {
            panic!("regular source files should resolve directly")
        };
        let mut discovered = sources::claude::discover(&claude, false, None).unwrap();
        discovered.extend(sources::codex::discover_rollouts(
            &sources::codex::homes(),
            None,
        ));
        discovered.extend(
            sources::codex::history_paths(&sources::codex::homes())
                .into_iter()
                .map(|path| SourceFile {
                    source: SourceKind::Codex,
                    path,
                }),
        );
        discovered.extend(sources::pi::discover(&[sources::pi::sessions_root()], None));
        discovered.sort_by(|left, right| left.path.cmp(&right.path));
        assert_eq!(files, discovered);
        assert_eq!(databases, sources::opencode::discover_databases().unwrap());
    }

    #[test]
    fn selection_matches_codex_discovery_without_sessions_subdirectory() {
        let _lock = env_lock();
        let temp = tempfile::tempdir().unwrap();
        let _env = EnvVarGuard::set(&[("CODEX_HOME", Some(temp.path().to_str().unwrap()))]);
        let dirty = HashSet::from([
            temp.path().join("rollout.jsonl"),
            temp.path().join("history.jsonl"),
        ]);
        for path in &dirty {
            write(path);
        }
        let mut options = options();
        options.include_codex = true;
        let DirtySelection::Paths { files, databases } = resolve_dirty(
            &options,
            &dirty,
            &checkpoint(&temp, &IngestState::default()),
        )
        .unwrap() else {
            panic!("fallback Codex root should resolve directly")
        };
        assert_eq!(
            files,
            sources::codex::discover_rollouts(&sources::codex::homes(), None)
        );
        assert!(databases.is_empty());
    }

    #[test]
    fn nonexistent_noise_is_ignored_but_indexed_deletions_reconcile() {
        let temp = tempfile::tempdir().unwrap();
        let root = Root::new(temp.path().to_path_buf(), Shape::CodexHome);
        let noise = temp.path().join("removed-cache.tmp");
        assert!(
            matches!(select(&[root], &noise), DirtySelection::Paths { files, databases }
            if files.is_empty() && databases.is_empty())
        );
        let mut state = IngestState::default();
        state
            .opencode_databases
            .insert(noise.to_string_lossy().into_owned(), Default::default());
        let root = Root::new(temp.path().to_path_buf(), Shape::CodexHome);
        let state = checkpoint(&temp, &state);
        assert!(matches!(
            resolve(
                &[root],
                &HashSet::from([noise]),
                &state,
                &PathExcluder::build(&[]).unwrap()
            )
            .unwrap(),
            DirtySelection::Resync
        ));
    }

    #[test]
    fn vanished_directory_queries_preserve_path_components_and_exact_keys() {
        let temp = tempfile::tempdir().unwrap();
        let removed = temp.path().join("removed");
        let sibling = temp.path().join("removed-neighbor/session.jsonl");
        let nested = removed.join("./nested/session.jsonl");
        let file: FileState = serde_json::from_value(serde_json::json!({
            "size": 1, "mtime": 0, "offset": 1, "turn_id": 1
        }))
        .unwrap();
        let mut original = IngestState::default();
        original
            .files
            .insert(sibling.to_string_lossy().into_owned(), file.clone());
        let roots = [
            Root::new(temp.path().to_path_buf(), Shape::GlobParent),
            Root::new(temp.path().to_path_buf(), Shape::CodexHome),
        ];
        let excluder = PathExcluder::build(&[]).unwrap();
        let state = checkpoint(&temp, &original);
        let mut hints = HashSet::from([removed]);
        hints.extend((0..16).map(|i| temp.path().join(format!("cache-{i}"))));
        assert!(
            matches!(resolve(&roots, &hints, &state, &excluder).unwrap(),
            DirtySelection::Paths { files, databases } if files.is_empty() && databases.is_empty())
        );
        assert!(state.loaded.is_empty());
        drop(state);
        let nested_key = nested.to_string_lossy().into_owned();
        original.files.insert(nested_key.clone(), file);
        let state = checkpoint(&temp, &original);
        assert!(matches!(
            resolve(&roots, &hints, &state, &excluder).unwrap(),
            DirtySelection::Resync
        ));
        assert!(state.loaded.is_empty());
        assert!(state.file_keys().unwrap().contains(&nested_key));
    }
}
