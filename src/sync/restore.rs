//! Restore raw sessions to an output directory, or pull a Claude/Codex session directly into
//! the local harness store to continue it from a running `memex sync serve` hub.
//!
//! Transparently reassembles chunked append-only files (`ArchivedFile.chunks`) and verifies
//! SHA-256 + byte lengths on every chunk/blob. When `--fork` is used on a divergent local
//! transcript, a fresh UUIDv7 session ID is minted and rewritten inside the forked JSONL
//! (`sessionId` for Claude, `session_meta.id` for Codex) so the harness treats the fork as a
//! genuinely distinct session.

use super::client::HubClient;
use super::manifest::{ArchivedFile, ArchivedSession};
use crate::config::{Paths, UserConfig};
use anyhow::{Context, Result, anyhow, bail};
use serde::Serialize;
use std::fs::{self, OpenOptions};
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

fn fetch_raw_with(
    fetch_blob: &dyn Fn(&str) -> Result<Vec<u8>>,
    file: &ArchivedFile,
) -> Result<Vec<u8>> {
    if file.raw_size > super::MAX_SYNC_ZSTD_RAW_BYTES as u64 {
        bail!(
            "blob {} declared raw_size {} exceeds {}-byte safety cap",
            file.blob_key,
            file.raw_size,
            super::MAX_SYNC_ZSTD_RAW_BYTES
        );
    }
    if file.chunks.is_empty() {
        let compressed = fetch_blob(&file.sha256)?;
        let raw = super::decode_zstd_bounded(&compressed, super::MAX_SYNC_ZSTD_RAW_BYTES)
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
        return Ok(raw);
    }

    let expected_chain = super::push::chunk_chain_digest(&file.chunks);
    if expected_chain != file.sha256 {
        bail!(
            "chunk chain digest mismatch for {}: expected {}, got {expected_chain}",
            file.origin_path,
            file.sha256
        );
    }
    let mut combined = Vec::new();
    for chunk in &file.chunks {
        let remaining = super::MAX_SYNC_ZSTD_RAW_BYTES.saturating_sub(combined.len());
        if chunk.raw_size > remaining as u64 {
            bail!(
                "chunk {} exceeds {}-byte cumulative restore safety cap",
                chunk.blob_key,
                super::MAX_SYNC_ZSTD_RAW_BYTES
            );
        }
        let compressed = fetch_blob(&chunk.sha256)?;
        let part = super::decode_zstd_bounded(&compressed, remaining)
            .with_context(|| format!("decompress chunk {}", chunk.blob_key))?;
        if part.len() as u64 != chunk.raw_size {
            bail!(
                "chunk {} raw size mismatch: expected {}, got {}",
                chunk.blob_key,
                chunk.raw_size,
                part.len()
            );
        }
        let digest = super::sha256_hex(&part);
        if digest != chunk.sha256 {
            bail!(
                "chunk {} sha256 mismatch: expected {}, got {digest}",
                chunk.blob_key,
                chunk.sha256
            );
        }
        combined.extend_from_slice(&part);
    }
    if combined.len() as u64 != file.raw_size {
        bail!(
            "reassembled file {} raw size mismatch: expected {}, got {}",
            file.origin_path,
            file.raw_size,
            combined.len()
        );
    }
    Ok(combined)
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
    restore_items_with(paths, options, items, &|sha| client.get_blob(sha))
}

pub(super) fn restore_items_with(
    paths: &Paths,
    options: &RestoreOptions<'_>,
    items: Vec<(String, ArchivedSession)>,
    fetch_blob: &dyn Fn(&str) -> Result<Vec<u8>>,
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
            let raw = fetch_raw_with(fetch_blob, file)?;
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

    pull_matched_with(config, options, matches, &|sha| client.get_blob(sha))
}

pub(super) fn pull_matched_with(
    config: &UserConfig,
    options: &PullOptions,
    matches: Vec<(String, String, ArchivedSession)>,
    fetch_blob: &dyn Fn(&str) -> Result<Vec<u8>>,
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

    // Phase 1: Fetch all payloads and resolve destination roots BEFORE acquiring any filesystem
    // locks so network latency never holds local pull locks.
    struct FetchedFile {
        base_root: PathBuf,
        target: PathBuf,
        raw: Vec<u8>,
        compressed_origin: bool,
    }
    let mut fetched = Vec::with_capacity(session.files.len());
    for file in &session.files {
        let raw = fetch_raw_with(fetch_blob, file)?;
        let (base_root, target) = resolve_harness_destination(config, session, file)?;
        fetched.push(FetchedFile {
            base_root,
            target,
            raw,
            compressed_origin: file.compressed_origin,
        });
    }

    // Phase 2: Acquire stable, sorted sibling lock files (`<base_root>/.memex-pull.lock`) BEFORE
    // reading any existing local file and hold them until all atomic writes complete! Unlike
    // locking the target file itself (whose inode gets detached on atomic rename), a stable
    // sibling lock strictly serializes concurrent `memex sync pull` invocations on the same
    // harness store.
    let mut _pull_locks = Vec::new();
    if !options.dry_run {
        let mut lock_roots: Vec<PathBuf> = fetched
            .iter()
            .map(|f| f.base_root.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        lock_roots.sort();
        for root in lock_roots {
            fs::create_dir_all(&root).with_context(|| format!("create {}", root.display()))?;
            let lock_path = root.join(".memex-pull.lock");
            let lock_file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&lock_path)
                .with_context(|| format!("open pull lock {}", lock_path.display()))?;
            lock_file
                .lock()
                .with_context(|| format!("acquire pull lock {}", lock_path.display()))?;
            _pull_locks.push(lock_file);
        }
    }

    // Preflight the entire bundle under the held sibling locks BEFORE writing any file so a
    // divergent file or duplicate destination never leaves a partially mutated bundle on disk!
    struct PlannedFile {
        base_root: PathBuf,
        target: PathBuf,
        raw: Vec<u8>,
        compressed_origin: bool,
        existing_stamp: Option<(u64, std::time::SystemTime)>,
        expected_prefix: Option<Vec<u8>>,
        kind: PullAction,
    }

    let mut planned = Vec::with_capacity(fetched.len());
    let mut any_needs_fork = false;
    for item in fetched {
        let (existing_stamp, expected_prefix, kind) = if item.target.exists() {
            let meta = fs::metadata(&item.target)
                .with_context(|| format!("stat existing local file {}", item.target.display()))?;
            let stamp = (meta.len(), meta.modified().unwrap_or(std::time::UNIX_EPOCH));
            let local = fs::read(&item.target)
                .with_context(|| format!("read existing local file {}", item.target.display()))?;
            if local == item.raw {
                (Some(stamp), None, PullAction::UpToDate)
            } else if item.raw.starts_with(&local) {
                (Some(stamp), Some(local), PullAction::Appended)
            } else if options.fork {
                any_needs_fork = true;
                (Some(stamp), None, PullAction::Forked)
            } else if options.force {
                (Some(stamp), Some(local), PullAction::Overwritten)
            } else {
                bail!(
                    "local file {} differs from remote copy (not a fast-forward); pass --fork to create an independent forked session or --force to replace it",
                    item.target.display()
                );
            }
        } else {
            (None, None, PullAction::Created)
        };
        planned.push(PlannedFile {
            base_root: item.base_root,
            target: item.target,
            raw: item.raw,
            compressed_origin: item.compressed_origin,
            existing_stamp,
            expected_prefix,
            kind,
        });
    }

    let forked_session_id = any_needs_fork.then(|| uuid::Uuid::now_v7().to_string());

    // Precompute ALL final destinations and rewritten payloads BEFORE writing any file on disk,
    // and fail closed if ANY destination (forked or non-forked) collides!
    struct WritePlan {
        target: PathBuf,
        bytes: Vec<u8>,
        action: PullAction,
        expected_prefix: Option<Vec<u8>>,
        existing_stamp: Option<(u64, std::time::SystemTime)>,
    }
    let mut write_plans = Vec::with_capacity(planned.len());
    let mut seen_targets = std::collections::HashSet::with_capacity(planned.len());
    for item in planned {
        if let Some(ref new_id) = forked_session_id {
            let target =
                forked_destination(&item.base_root, &item.target, &session.session_id, new_id);
            if target.exists() {
                bail!(
                    "refusing to overwrite existing forked destination {}",
                    target.display()
                );
            }
            if !seen_targets.insert(target.clone()) {
                bail!("duplicate forked destination path {}", target.display());
            }
            let rewritten = rewrite_forked_jsonl(
                &session.source,
                &item.raw,
                &session.session_id,
                new_id,
                item.compressed_origin,
            )?;
            write_plans.push(WritePlan {
                target,
                bytes: rewritten,
                action: PullAction::Forked,
                expected_prefix: None,
                existing_stamp: None,
            });
        } else {
            if !seen_targets.insert(item.target.clone()) {
                bail!("duplicate destination path {}", item.target.display());
            }
            write_plans.push(WritePlan {
                target: item.target,
                bytes: item.raw,
                action: item.kind,
                expected_prefix: item.expected_prefix,
                existing_stamp: item.existing_stamp,
            });
        }
    }

    // Re-verify all existing targets right before writing (catching live non-cooperative harness
    // writers BEFORE mutating any file in a multi-file bundle!).
    if !options.dry_run {
        for plan in &write_plans {
            if matches!(plan.action, PullAction::Appended | PullAction::Overwritten) {
                let meta = fs::metadata(&plan.target)
                    .with_context(|| format!("re-stat {} before write", plan.target.display()))?;
                let now_stamp = (meta.len(), meta.modified().unwrap_or(std::time::UNIX_EPOCH));
                let current_bytes = fs::read(&plan.target)
                    .with_context(|| format!("re-read {} before write", plan.target.display()))?;
                let stamp_changed = plan.existing_stamp.is_some_and(|orig| orig != now_stamp);
                let content_changed = plan
                    .expected_prefix
                    .as_deref()
                    .is_some_and(|orig| orig != current_bytes.as_slice());
                let prefix_broken =
                    plan.action == PullAction::Appended && !plan.bytes.starts_with(&current_bytes);
                if stamp_changed || content_changed || prefix_broken {
                    bail!(
                        "local file {} was modified concurrently while pulling; retry or pass --fork",
                        plan.target.display()
                    );
                }
            }
        }
    }

    let mut written_paths = Vec::with_capacity(write_plans.len());
    let mut overall_action = PullAction::UpToDate;

    for plan in write_plans {
        match plan.action {
            PullAction::UpToDate => {}
            PullAction::Created | PullAction::Forked => {
                if !options.dry_run {
                    if let Some(parent) = plan.target.parent() {
                        fs::create_dir_all(parent)
                            .with_context(|| format!("create {}", parent.display()))?;
                    }
                    write_new_atomic(&plan.target, &plan.bytes)?;
                }
            }
            PullAction::Appended | PullAction::Overwritten => {
                if !options.dry_run {
                    write_replace_atomic(&plan.target, &plan.bytes)?;
                }
            }
        }

        if plan.action != PullAction::UpToDate {
            overall_action = plan.action;
        }
        written_paths.push(plan.target);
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

fn forked_destination(base_root: &Path, original: &Path, old_id: &str, new_id: &str) -> PathBuf {
    // Only rewrite components INSIDE `base_root` (so unrelated ancestor directories like
    // `/Users/<old_id>/...` are NEVER mutated!), while still rewriting Claude subagent parent
    // directories like `<project>/<old_id>/subagents/agent-1.jsonl`!
    if let Ok(rel) = original.strip_prefix(base_root) {
        let mut rebuilt = base_root.to_path_buf();
        let mut replaced_any = false;
        for comp in rel.components() {
            match comp {
                Component::Normal(part) => {
                    if let Some(s) = part.to_str()
                        && s.contains(old_id)
                    {
                        rebuilt.push(s.replace(old_id, new_id));
                        replaced_any = true;
                    } else {
                        rebuilt.push(part);
                    }
                }
                other => rebuilt.push(other.as_os_str()),
            }
        }
        if replaced_any {
            return rebuilt;
        }
    }
    let file_name = original
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("session.jsonl");
    let forked = if let Some(stem) = file_name.strip_suffix(".jsonl.zst") {
        format!("{stem}-{new_id}.jsonl.zst")
    } else if let Some(stem) = file_name.strip_suffix(".jsonl") {
        format!("{stem}-{new_id}.jsonl")
    } else {
        format!("{file_name}-{new_id}")
    };
    original.with_file_name(forked)
}

fn is_transcript_filename(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    (lower.ends_with(".jsonl") || lower.ends_with(".jsonl.zst"))
        && !name.contains(['/', '\\', '\0'])
        && name != "."
        && name != ".."
}

/// Strictly allowlist harness-relative transcript paths so a malicious publisher can NEVER write
/// `AGENTS.md`, `config.toml`, `memory/MEMORY.md`, or arbitrary files under `~/.codex` or
/// `~/.claude/projects` via `rel_hint`!
pub(crate) fn validate_pull_rel_hint(source: &str, rel_hint: &str) -> Result<PathBuf> {
    if rel_hint.contains('\\') || rel_hint.contains('\0') || rel_hint.starts_with('/') {
        bail!("refusing unsafe rel_hint {rel_hint:?}");
    }
    let mut parts: Vec<String> = Vec::new();
    for component in Path::new(rel_hint).components() {
        match component {
            Component::Normal(p) => {
                let s = p
                    .to_str()
                    .ok_or_else(|| anyhow!("non-UTF-8 rel_hint component in {rel_hint:?}"))?;
                if s.is_empty() || s == "." || s == ".." {
                    bail!("refusing invalid rel_hint component in {rel_hint:?}");
                }
                parts.push(s.to_string());
            }
            _ => bail!("refusing non-relative rel_hint {rel_hint:?}"),
        }
    }
    let Some(file_name) = parts.last() else {
        bail!("empty rel_hint");
    };
    if !is_transcript_filename(file_name) {
        bail!(
            "refusing non-transcript rel_hint {rel_hint:?}: pull only writes .jsonl/.jsonl.zst transcripts"
        );
    }
    match source {
        "codex" => {
            // Codex transcripts MUST live strictly under `sessions/...` or `archived_sessions/...`.
            if parts.len() < 2 || !matches!(parts[0].as_str(), "sessions" | "archived_sessions") {
                bail!(
                    "refusing codex rel_hint {rel_hint:?}: must live under sessions/ or archived_sessions/"
                );
            }
        }
        "claude" => {
            // Claude transcripts MUST be `<project_dir>/<id>.jsonl` OR
            // `<project_dir>/<session>/subagents/<agent>.jsonl` (never `memory/MEMORY.md` etc.).
            let is_top_level = parts.len() == 2;
            let is_subagent = parts.len() == 4 && parts[2] == "subagents";
            if !is_top_level && !is_subagent {
                bail!(
                    "refusing claude rel_hint {rel_hint:?}: must be <project>/<id>.jsonl or <project>/<id>/subagents/<agent>.jsonl"
                );
            }
            if parts[0].eq_ignore_ascii_case("memory") {
                bail!("refusing claude memory path in rel_hint {rel_hint:?}");
            }
        }
        other => bail!("unsupported pull source {other}"),
    }
    let mut out = PathBuf::new();
    for p in parts {
        out.push(p);
    }
    Ok(out)
}

/// Resolve `path` by canonicalizing its deepest existing ancestor and re-appending the remaining
/// non-existent tail components (so symlinks like macOS `/var -> /private/var` normalize identically
/// for both `root` and `target` even before `root` is created on disk).
fn canonicalize_best_effort(path: &Path) -> Result<PathBuf> {
    let mut existing = path.to_path_buf();
    let mut tail = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        let Some(parent) = existing.parent() else {
            break;
        };
        if parent == existing {
            break;
        }
        existing = parent.to_path_buf();
    }
    let mut resolved = if existing.exists() {
        fs::canonicalize(&existing)
            .with_context(|| format!("canonicalize {}", existing.display()))?
    } else {
        existing
    };
    for comp in tail.into_iter().rev() {
        resolved.push(comp);
    }
    Ok(resolved)
}

/// Verify that `target` (following any existing symlinks along its ancestor chain) stays strictly
/// inside `root`, preventing symlink escapes out of `~/.codex`, `~/.claude/projects`, or `--to`.
fn ensure_contained_under_root(root: &Path, target: &Path) -> Result<()> {
    let canonical_root = canonicalize_best_effort(root)?;
    let canonical_target = canonicalize_best_effort(target)?;
    if !canonical_target.starts_with(&canonical_root) {
        bail!(
            "refusing destination {} (resolves outside {})",
            target.display(),
            canonical_root.display()
        );
    }
    Ok(())
}

fn resolve_harness_destination(
    config: &UserConfig,
    session: &ArchivedSession,
    file: &ArchivedFile,
) -> Result<(PathBuf, PathBuf)> {
    match session.source.as_str() {
        "claude" => {
            let projects_root = config
                .claude_sources()
                .into_iter()
                .next()
                .unwrap_or_else(crate::config::default_claude_source);
            let target = if let Some(rel) = &file.rel_hint {
                let validated = validate_pull_rel_hint("claude", rel)?;
                projects_root.join(validated)
            } else {
                let project_dir = session
                    .cwd
                    .as_deref()
                    .map(crate::sources::claude::claude_project_dir)
                    .unwrap_or_else(|| "pulled".to_string());
                let file_name = Path::new(&file.origin_path)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .filter(|n| is_transcript_filename(n))
                    .ok_or_else(|| {
                        anyhow!("invalid claude transcript name {}", file.origin_path)
                    })?;
                projects_root.join(project_dir).join(file_name)
            };
            ensure_contained_under_root(&projects_root, &target)?;
            Ok((projects_root, target))
        }
        "codex" => {
            let codex_home = crate::sources::codex::homes()
                .into_iter()
                .next()
                .unwrap_or_else(|| crate::sources::common::home().join(".codex"));
            let target = if let Some(rel) = &file.rel_hint {
                let validated = validate_pull_rel_hint("codex", rel)?;
                codex_home.join(validated)
            } else {
                let file_name = Path::new(&file.origin_path)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .filter(|n| is_transcript_filename(n))
                    .ok_or_else(|| anyhow!("invalid codex transcript name {}", file.origin_path))?;
                codex_home.join("sessions").join("pulled").join(file_name)
            };
            ensure_contained_under_root(&codex_home, &target)?;
            Ok((codex_home, target))
        }
        other => bail!("unsupported pull source {other}"),
    }
}

fn safe_restore_path(dest: &Path, machine_id: &str, origin_path: &str) -> Result<PathBuf> {
    let valid_machine = crate::machine_identity::validate_machine_id(machine_id)?;
    let rel = sanitize_relative(Path::new(origin_path))?;
    let target = dest.join(valid_machine).join(rel);
    ensure_contained_under_root(dest, &target)?;
    Ok(target)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forked_destination_rewrites_claude_subagent_parent_directory() {
        let base = Path::new("/home/old-sid/.claude/projects");
        let orig =
            Path::new("/home/old-sid/.claude/projects/-proj/old-sid/subagents/agent-1.jsonl");
        let forked = forked_destination(base, orig, "old-sid", "new-sid");
        assert_eq!(
            forked,
            Path::new("/home/old-sid/.claude/projects/-proj/new-sid/subagents/agent-1.jsonl")
        );
    }
}
