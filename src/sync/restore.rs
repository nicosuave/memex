//! Restore raw sessions to an output directory, or pull a Claude/Codex session directly into
//! the local harness store to continue it. Supports both a running `memex sync serve` hub
//! (`http://`/`https://`) and direct object storage (`s3://`/`file://`).
//!
//! When `--fork` is used on a divergent local transcript, a fresh UUIDv7 session ID is minted
//! and rewritten inside the forked JSONL (`sessionId` for Claude, `session_meta.id` for Codex)
//! so the harness treats the fork as a genuinely distinct session.

use super::SyncCachePaths;
use super::client::HubClient;
use super::manifest::{ArchivedFile, ArchivedSession, load_all_manifests};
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forked_session_id: Option<String>,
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

pub enum BlobFetcher<'a> {
    Store(&'a RemoteStore),
    Hub(&'a HubClient),
}

impl BlobFetcher<'_> {
    fn fetch_raw(&self, file: &ArchivedFile) -> Result<Vec<u8>> {
        let compressed = match self {
            Self::Store(store) => store
                .get(&file.blob_key)?
                .ok_or_else(|| anyhow!("missing remote blob {}", file.blob_key))?
                .to_vec(),
            Self::Hub(client) => client.get_blob(&file.sha256)?,
        };
        let raw = zstd::decode_all(compressed.as_slice())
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
}

pub fn restore_sessions(
    paths: &Paths,
    config: &UserConfig,
    store: &RemoteStore,
    options: &RestoreOptions<'_>,
) -> Result<RestoreReport> {
    let cache = SyncCachePaths::new(paths);
    let manifests = load_all_manifests(store, &cache, config.sync.manifest_cache_ttl(), true)?;
    let machine_filter: Vec<String> = options
        .machine
        .map(|m| vec![m.to_string()])
        .unwrap_or_default();
    let selected = filter_manifests(manifests, &machine_filter, options.group);

    let mut items = Vec::new();
    for manifest in selected {
        for session in manifest.sessions {
            if let Some(target_id) = options.session_id
                && session.session_id != target_id
            {
                continue;
            }
            items.push((manifest.machine_id.clone(), session));
        }
    }
    restore_items(paths, options, items, BlobFetcher::Store(store))
}

pub fn restore_sessions_from_hub(
    paths: &Paths,
    client: &HubClient,
    options: &RestoreOptions<'_>,
) -> Result<RestoreReport> {
    let matches = client.session_files(options.session_id, options.machine, options.group)?;
    let items: Vec<(String, ArchivedSession)> = matches
        .into_iter()
        .map(|m| (m.machine_id, m.session))
        .collect();
    restore_items(paths, options, items, BlobFetcher::Hub(client))
}

fn restore_items(
    paths: &Paths,
    options: &RestoreOptions<'_>,
    items: Vec<(String, ArchivedSession)>,
    fetcher: BlobFetcher<'_>,
) -> Result<RestoreReport> {
    if options.session_id.is_none() && !options.all {
        bail!("specify either <session> or --all");
    }
    if options.session_id.is_some() && options.all {
        bail!("cannot combine <session> with --all");
    }
    if options.dest.starts_with(&paths.root) {
        bail!(
            "refusing to restore inside memex data directory {}",
            paths.root.display()
        );
    }

    let mut report = RestoreReport {
        destination: options.dest.to_path_buf(),
        sessions_restored: 0,
        files_restored: 0,
        bytes_written: 0,
        paths: Vec::new(),
    };

    for (machine_id, session) in items {
        for file in &session.files {
            let raw = fetcher.fetch_raw(file)?;
            let target = safe_restore_path(options.dest, &machine_id, &file.origin_path)?;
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

    if report.sessions_restored == 0 {
        if let Some(target_id) = options.session_id {
            bail!("session {target_id:?} not found in remote store");
        }
        bail!("no matching sessions found in remote store");
    }

    Ok(report)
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

    let mut matches = Vec::new();
    for manifest in selected {
        for session in manifest.sessions {
            if session.session_id != options.session_id {
                continue;
            }
            if let Some(src) = &options.source
                && !session.source.eq_ignore_ascii_case(src)
            {
                continue;
            }
            matches.push((manifest.machine_id.clone(), manifest.label.clone(), session));
        }
    }

    pull_matched(config, options, matches, BlobFetcher::Store(store))
}

pub fn pull_session_from_hub(
    config: &UserConfig,
    client: &HubClient,
    options: &PullOptions,
) -> Result<PullReport> {
    let found = client.session_files(
        Some(&options.session_id),
        options.machine.as_deref(),
        options.group.as_deref(),
    )?;
    let matches: Vec<(String, String, ArchivedSession)> = found
        .into_iter()
        .filter(|m| {
            options
                .source
                .as_deref()
                .is_none_or(|src| m.session.source.eq_ignore_ascii_case(src))
        })
        .map(|m| (m.machine_id, m.machine_label, m.session))
        .collect();

    pull_matched(config, options, matches, BlobFetcher::Hub(client))
}

fn pull_matched(
    config: &UserConfig,
    options: &PullOptions,
    matches: Vec<(String, String, ArchivedSession)>,
    fetcher: BlobFetcher<'_>,
) -> Result<PullReport> {
    if matches.is_empty() {
        bail!("session {:?} not found in remote store", options.session_id);
    }
    if matches.len() > 1 {
        let choices: Vec<String> = matches
            .iter()
            .map(|(mid, label, s)| format!("{label} ({mid}, source={})", s.source))
            .collect();
        bail!(
            "session {:?} exists on multiple machines ({}); pass --machine or --source",
            options.session_id,
            choices.join(", ")
        );
    }

    let (machine_id, machine_label, session) = &matches[0];
    if !matches!(session.source.as_str(), "claude" | "codex") {
        bail!(
            "pull into a local harness store supports claude and codex sessions (got {}); use `memex sync restore {} --to <dir>` instead",
            session.source,
            session.session_id
        );
    }

    let mut written_paths = Vec::new();
    let mut overall_action = PullAction::UpToDate;
    let mut forked_session_id: Option<String> = None;

    for file in &session.files {
        let raw = fetcher.fetch_raw(file)?;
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
                let new_id = forked_session_id
                    .get_or_insert_with(|| uuid::Uuid::now_v7().to_string())
                    .clone();
                target = forked_destination(&target, &session.session_id, &new_id);
                let rewritten = rewrite_forked_jsonl(
                    &session.source,
                    &raw,
                    &session.session_id,
                    &new_id,
                    file.compressed_origin,
                )?;
                if !options.dry_run {
                    if let Some(parent) = target.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    write_new_atomic(&target, &rewritten)?;
                }
                PullAction::Forked
            } else if options.force {
                if !options.dry_run {
                    write_replace_atomic(&target, &raw)?;
                }
                PullAction::Overwritten
            } else {
                bail!(
                    "local file {} differs from remote copy (not a fast-forward); pass --fork to create an independent forked session or --force to replace it",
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
        forked_session_id,
        machine_id: machine_id.clone(),
        machine_label: machine_label.clone(),
        action: overall_action,
        dry_run: options.dry_run,
        files: written_paths,
    })
}

/// Rewrite JSONL session identity fields inside a forked transcript so Claude Code and Codex
/// treat the fork as a distinct session rather than colliding with the existing local one.
fn rewrite_forked_jsonl(
    source: &str,
    raw: &[u8],
    old_id: &str,
    new_id: &str,
    compressed_origin: bool,
) -> Result<Vec<u8>> {
    let plain = if compressed_origin {
        zstd::decode_all(raw).context("decompress forked rollout")?
    } else {
        raw.to_vec()
    };

    let mut out = Vec::with_capacity(plain.len() + 256);
    for line in plain.split(|&b| b == b'\n') {
        if line.is_empty() {
            continue;
        }
        if let Ok(mut val) = serde_json::from_slice::<serde_json::Value>(line) {
            if let Some(obj) = val.as_object_mut() {
                match source {
                    "claude" => {
                        if obj.get("sessionId").and_then(|v| v.as_str()) == Some(old_id) {
                            obj.insert(
                                "sessionId".to_string(),
                                serde_json::Value::String(new_id.to_string()),
                            );
                        }
                    }
                    "codex" => {
                        if obj.get("type").and_then(|v| v.as_str()) == Some("session_meta")
                            && let Some(payload) =
                                obj.get_mut("payload").and_then(|v| v.as_object_mut())
                            && payload.get("id").and_then(|v| v.as_str()) == Some(old_id)
                        {
                            payload.insert(
                                "id".to_string(),
                                serde_json::Value::String(new_id.to_string()),
                            );
                        }
                    }
                    _ => {}
                }
            }
            serde_json::to_writer(&mut out, &val)?;
        } else {
            out.extend_from_slice(line);
        }
        out.push(b'\n');
    }

    if compressed_origin {
        zstd::encode_all(out.as_slice(), 3).context("recompress forked rollout")
    } else {
        Ok(out)
    }
}

fn forked_destination(original: &Path, old_id: &str, new_id: &str) -> PathBuf {
    let file_name = original
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("session.jsonl");
    if file_name.contains(old_id) {
        return original.with_file_name(file_name.replace(old_id, new_id));
    }
    let forked = if let Some(stem) = file_name.strip_suffix(".jsonl.zst") {
        format!("{stem}-{new_id}.jsonl.zst")
    } else if let Some(stem) = file_name.strip_suffix(".jsonl") {
        format!("{stem}-{new_id}.jsonl")
    } else {
        format!("{file_name}-{new_id}")
    };
    original.with_file_name(forked)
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
