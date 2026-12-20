//! Restore raw sessions to an output directory, or pull a Claude/Codex session directly into
//! the local harness store to continue it.

use super::SyncCachePaths;
use super::manifest::{ArchivedFile, ArchivedSession, MachineManifest, load_all_manifests};
use super::search::filter_manifests;
use super::store::RemoteStore;
use crate::config::{Paths, UserConfig};
use anyhow::{Context, Result, anyhow, bail};
use serde::Serialize;
use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, Serialize)]
pub struct RestoreReport {
    pub destination: PathBuf,
    pub sessions_restored: usize,
    pub files_restored: usize,
    pub bytes_written: u64,
    pub paths: Vec<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PullAction {
    Created,
    Appended,
    UpToDate,
    Forked,
    Overwritten,
}

#[derive(Debug, Clone, Serialize)]
pub struct PullReport {
    pub source: String,
    pub session_id: String,
    pub machine_id: String,
    pub machine_label: String,
    pub action: PullAction,
    pub dry_run: bool,
    pub files: Vec<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct RestoreOptions<'a> {
    pub session_id: Option<&'a str>,
    pub all: bool,
    pub machine: Option<&'a str>,
    pub group: Option<&'a str>,
    pub dest: &'a Path,
}

pub fn restore_sessions(
    paths: &Paths,
    config: &UserConfig,
    store: &RemoteStore,
    options: &RestoreOptions<'_>,
) -> Result<RestoreReport> {
    let RestoreOptions {
        session_id,
        all,
        machine,
        group,
        dest,
    } = *options;
    if session_id.is_none() && !all {
        bail!("specify either <session> or --all");
    }
    if session_id.is_some() && all {
        bail!("cannot combine <session> with --all");
    }

    if dest.starts_with(&paths.root) {
        bail!(
            "refusing to restore inside memex data directory {}",
            paths.root.display()
        );
    }

    let cache = SyncCachePaths::new(paths);
    let manifests = load_all_manifests(store, &cache, config.sync.manifest_cache_ttl(), true)?;
    let machine_filter: Vec<String> = machine.map(|m| vec![m.to_string()]).unwrap_or_default();
    let selected = filter_manifests(manifests, &machine_filter, group);

    let mut report = RestoreReport {
        destination: dest.to_path_buf(),
        sessions_restored: 0,
        files_restored: 0,
        bytes_written: 0,
        paths: Vec::new(),
    };

    for manifest in selected {
        for session in &manifest.sessions {
            if let Some(target_id) = session_id
                && session.session_id != target_id
            {
                continue;
            }
            for file in &session.files {
                let raw = fetch_and_verify_blob(store, file)?;
                let target = safe_restore_path(dest, &manifest.machine_id, &file.origin_path)?;
                if target.exists() {
                    bail!("refusing to overwrite existing file {}", target.display());
                }
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent)
                        .with_context(|| format!("create {}", parent.display()))?;
                }
                write_new_atomic(&target, &raw)?;
                report.files_restored += 1;
                report.bytes_written += raw.len() as u64;
                report.paths.push(target);
            }
            report.sessions_restored += 1;
        }
    }

    if report.sessions_restored == 0 {
        if let Some(target_id) = session_id {
            bail!("session {target_id:?} not found in remote store");
        }
        bail!("no matching sessions found in remote store");
    }

    Ok(report)
}

#[derive(Debug, Clone)]
pub struct PullOptions {
    pub session_id: String,
    pub machine: Option<String>,
    pub group: Option<String>,
    pub source: Option<String>,
    pub fork: bool,
    pub force: bool,
    pub dry_run: bool,
}

pub fn pull_session(
    paths: &Paths,
    config: &UserConfig,
    store: &RemoteStore,
    options: &PullOptions,
) -> Result<PullReport> {
    let cache = SyncCachePaths::new(paths);
    let manifests = load_all_manifests(store, &cache, config.sync.manifest_cache_ttl(), true)?;
    let machine_filter: Vec<String> = options
        .machine
        .as_deref()
        .map(|m| vec![m.to_string()])
        .unwrap_or_default();
    let selected = filter_manifests(manifests, &machine_filter, options.group.as_deref());

    let mut matches: Vec<(&MachineManifest, &ArchivedSession)> = Vec::new();
    for manifest in &selected {
        for session in &manifest.sessions {
            if session.session_id != options.session_id {
                continue;
            }
            if let Some(src) = &options.source
                && !session.source.eq_ignore_ascii_case(src)
            {
                continue;
            }
            matches.push((manifest, session));
        }
    }

    if matches.is_empty() {
        bail!("session {:?} not found in remote store", options.session_id);
    }
    if matches.len() > 1 {
        let choices: Vec<String> = matches
            .iter()
            .map(|(m, s)| format!("{} ({}, source={})", m.label, m.machine_id, s.source))
            .collect();
        bail!(
            "session {:?} exists on multiple machines ({}); pass --machine or --source",
            options.session_id,
            choices.join(", ")
        );
    }

    let (manifest, session) = matches[0];
    if !matches!(session.source.as_str(), "claude" | "codex") {
        bail!(
            "pull into a local harness store supports claude and codex sessions (got {}); use `memex sync restore {} --to <dir>` instead",
            session.source,
            session.session_id
        );
    }

    let mut written_paths = Vec::new();
    let mut overall_action = PullAction::UpToDate;

    for file in &session.files {
        let raw = fetch_and_verify_blob(store, file)?;
        let mut target = resolve_harness_destination(config, session, file)?;

        let action = if target.exists() {
            let local = fs::read(&target)
                .with_context(|| format!("read existing local file {}", target.display()))?;
            if local == raw {
                PullAction::UpToDate
            } else if raw.starts_with(&local) {
                if !options.dry_run {
                    write_replace_atomic(&target, &raw)?;
                }
                PullAction::Appended
            } else if options.fork {
                target = forked_destination(&target);
                if !options.dry_run {
                    if let Some(parent) = target.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    write_new_atomic(&target, &raw)?;
                }
                PullAction::Forked
            } else if options.force {
                if !options.dry_run {
                    write_replace_atomic(&target, &raw)?;
                }
                PullAction::Overwritten
            } else {
                bail!(
                    "local file {} differs from remote copy (not a fast-forward); pass --fork to write a sibling copy or --force to replace it",
                    target.display()
                );
            }
        } else {
            if !options.dry_run {
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent)
                        .with_context(|| format!("create {}", parent.display()))?;
                }
                write_new_atomic(&target, &raw)?;
            }
            PullAction::Created
        };

        if action != PullAction::UpToDate {
            overall_action = action;
        }
        written_paths.push(target);
    }

    Ok(PullReport {
        source: session.source.clone(),
        session_id: session.session_id.clone(),
        machine_id: manifest.machine_id.clone(),
        machine_label: manifest.label.clone(),
        action: overall_action,
        dry_run: options.dry_run,
        files: written_paths,
    })
}

fn fetch_and_verify_blob(store: &RemoteStore, file: &ArchivedFile) -> Result<Vec<u8>> {
    let compressed = store
        .get(&file.blob_key)?
        .ok_or_else(|| anyhow!("missing remote blob {}", file.blob_key))?;
    let raw = zstd::decode_all(compressed.as_ref())
        .with_context(|| format!("decompress {}", file.blob_key))?;
    if raw.len() as u64 != file.raw_size {
        bail!(
            "blob {} raw size mismatch: expected {}, got {}",
            file.blob_key,
            file.raw_size,
            raw.len()
        );
    }
    let digest = super::sha256_hex(&raw);
    if digest != file.sha256 {
        bail!(
            "blob {} sha256 mismatch: expected {}, got {digest}",
            file.blob_key,
            file.sha256
        );
    }
    Ok(raw)
}

fn resolve_harness_destination(
    config: &UserConfig,
    session: &ArchivedSession,
    file: &ArchivedFile,
) -> Result<PathBuf> {
    match session.source.as_str() {
        "claude" => {
            let projects_root = config
                .claude_sources()
                .into_iter()
                .next()
                .unwrap_or_else(crate::config::default_claude_source);
            if let Some(rel) = &file.rel_hint {
                let sanitized = sanitize_relative(Path::new(rel))?;
                return Ok(projects_root.join(sanitized));
            }
            let project_dir = session
                .cwd
                .as_deref()
                .map(crate::sources::claude::claude_project_dir)
                .unwrap_or_else(|| "pulled".to_string());
            let file_name = Path::new(&file.origin_path)
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(|| anyhow!("invalid claude file name {}", file.origin_path))?;
            Ok(projects_root.join(project_dir).join(file_name))
        }
        "codex" => {
            let codex_home = crate::sources::codex::homes()
                .into_iter()
                .next()
                .unwrap_or_else(|| crate::sources::common::home().join(".codex"));
            if let Some(rel) = &file.rel_hint {
                let sanitized = sanitize_relative(Path::new(rel))?;
                return Ok(codex_home.join(sanitized));
            }
            let file_name = Path::new(&file.origin_path)
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(|| anyhow!("invalid codex file name {}", file.origin_path))?;
            Ok(codex_home.join("sessions").join("pulled").join(file_name))
        }
        other => bail!("unsupported pull source {other}"),
    }
}

fn forked_destination(original: &Path) -> PathBuf {
    let suffix = &uuid::Uuid::now_v7().to_string()[..8];
    let file_name = original
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("session.jsonl");
    let forked = if let Some(stem) = file_name.strip_suffix(".jsonl.zst") {
        format!("{stem}.fork-{suffix}.jsonl.zst")
    } else if let Some(stem) = file_name.strip_suffix(".jsonl") {
        format!("{stem}.fork-{suffix}.jsonl")
    } else {
        format!("{file_name}.fork-{suffix}")
    };
    original.with_file_name(forked)
}

fn safe_restore_path(dest: &Path, machine_id: &str, origin_path: &str) -> Result<PathBuf> {
    let rel = sanitize_relative(Path::new(origin_path))?;
    Ok(dest.join(machine_id).join(rel))
}

fn sanitize_relative(path: &Path) -> Result<PathBuf> {
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => clean.push(part),
            Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
            Component::ParentDir => {
                bail!("refusing path traversal component in {}", path.display());
            }
        }
    }
    if clean.as_os_str().is_empty() {
        bail!("empty path {}", path.display());
    }
    Ok(clean)
}

fn write_new_atomic(target: &Path, bytes: &[u8]) -> Result<()> {
    let parent = target
        .parent()
        .ok_or_else(|| anyhow!("missing parent directory for {}", target.display()))?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist_noclobber(target)
        .map_err(|error| error.error)
        .with_context(|| format!("write {}", target.display()))?;
    Ok(())
}

fn write_replace_atomic(target: &Path, bytes: &[u8]) -> Result<()> {
    let parent = target
        .parent()
        .ok_or_else(|| anyhow!("missing parent directory for {}", target.display()))?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(target)
        .map_err(|error| error.error)
        .with_context(|| format!("replace {}", target.display()))?;
    Ok(())
}
