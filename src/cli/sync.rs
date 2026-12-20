//! `memex sync`: zero-ceremony remote object-store sync (`s3://` or `file://`) for durable
//! raw session archives, instant cross-sandbox search, and session pull/restore.

use super::*;
use crate::machine_identity::MachineIdentity;
use crate::sync::manifest::fetch_manifest;
use crate::sync::prune::{PruneOptions, prune};
use crate::sync::push::{PushOptions, push};
use crate::sync::remote_dir::RemoteIndexMode;
use crate::sync::restore::{PullOptions, RestoreOptions, pull_session, restore_sessions};
use crate::sync::search::{
    RemoteSearchRequest, RemoteSessionQuery, list_remote_machines, list_remote_sessions,
    search_remote,
};
use crate::sync::store::RemoteStore;
use anyhow::bail;

#[derive(Subcommand)]
pub(super) enum SyncCommand {
    /// Archive local sessions and publish this machine's search index to the remote store
    #[command(
        after_help = "EXAMPLES:\n    memex sync push\n    MEMEX_SYNC_URL=s3://my-bucket/memex MEMEX_SYNC_GROUP=ci memex sync push --ephemeral"
    )]
    Push(SyncPushArgs),
    /// Search across your machines and sandboxes directly from the remote store
    #[command(
        after_help = "EXAMPLES:\n    memex sync search \"database migration\"\n    memex sync search \"auth\" --group ci --mode range"
    )]
    Search(SyncSearchArgs),
    /// List sessions across all machines and sandboxes from remote manifests
    Sessions(SyncSessionsArgs),
    /// List machines and ephemeral sandbox groups in the remote store
    Machines(SyncMachinesArgs),
    /// Restore raw session files to a directory (byte-verified, never overwrites)
    Restore(SyncRestoreArgs),
    /// Pull a Claude or Codex session straight into the local harness store to continue it
    Pull(SyncPullArgs),
    /// Show local machine identity, resolved remote URL, and remote sync state
    Status(SyncStatusArgs),
    /// Delete expired ephemeral sandboxes or sweep unreferenced blobs under this machine's prefix
    Prune(SyncPruneArgs),
}

#[derive(Args)]
pub(super) struct SyncPushArgs {
    /// Remote store URL (`s3://bucket/prefix` or `file:///path`); overrides MEMEX_SYNC_URL and [sync] url
    #[arg(long)]
    url: Option<String>,
    /// Human-readable machine label; overrides MEMEX_SYNC_LABEL and [sync] label
    #[arg(long)]
    label: Option<String>,
    /// Fleet group label (e.g. `sandboxes`, `ci`); overrides MEMEX_SYNC_GROUP and [sync] group
    #[arg(long)]
    group: Option<String>,
    /// Mint an ephemeral machine ID for this short-lived sandbox run
    #[arg(long)]
    ephemeral: bool,
    /// Skip running an incremental local index before pushing
    #[arg(long)]
    no_index: bool,
    /// Archive raw session files without publishing a Tantivy search index
    #[arg(long)]
    raw_only: bool,
    /// Show what would be uploaded without writing to the remote store
    #[arg(long)]
    dry_run: bool,
    /// Emit JSON output
    #[arg(long)]
    json: bool,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
}

#[derive(Clone, Copy, ValueEnum)]
enum CliRemoteMode {
    Auto,
    Range,
    Download,
}

impl From<CliRemoteMode> for RemoteIndexMode {
    fn from(value: CliRemoteMode) -> Self {
        match value {
            CliRemoteMode::Auto => RemoteIndexMode::Auto,
            CliRemoteMode::Range => RemoteIndexMode::Range,
            CliRemoteMode::Download => RemoteIndexMode::Download,
        }
    }
}

#[derive(Args)]
pub(super) struct SyncSearchArgs {
    /// Search query
    query: String,
    /// Remote store URL (`s3://bucket/prefix` or `file:///path`)
    #[arg(long)]
    url: Option<String>,
    /// Limit to specific machine IDs or labels (repeatable)
    #[arg(long)]
    machine: Vec<String>,
    /// Limit to one fleet group
    #[arg(long)]
    group: Option<String>,
    /// Filter by project
    #[arg(long)]
    project: Option<String>,
    /// Filter by role (repeatable)
    #[arg(long = "role")]
    roles: Vec<String>,
    /// Filter by tool name
    #[arg(long)]
    tool: Option<String>,
    /// Filter by session ID
    #[arg(long)]
    session_id: Option<String>,
    /// Filter by source (claude, codex, opencode, cursor, pi, ...)
    #[arg(long)]
    source: Option<SourceFilter>,
    /// Only records on or after this Unix timestamp (ms) or RFC3339 date
    #[arg(long)]
    since: Option<String>,
    /// Only records on or before this Unix timestamp (ms) or RFC3339 date
    #[arg(long)]
    until: Option<String>,
    /// Maximum number of results to return
    #[arg(long, default_value_t = 20)]
    limit: usize,
    /// Remote index read strategy: auto (download small, range-read large), range, or download
    #[arg(long, value_enum, default_value_t = CliRemoteMode::Auto)]
    mode: CliRemoteMode,
    /// Bypass local manifest cache and re-list the remote store
    #[arg(long)]
    refresh: bool,
    /// Emit JSON output
    #[arg(long)]
    json: bool,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
}

#[derive(Args)]
pub(super) struct SyncSessionsArgs {
    /// Remote store URL (`s3://bucket/prefix` or `file:///path`)
    #[arg(long)]
    url: Option<String>,
    /// Filter by machine ID or label (repeatable)
    #[arg(long)]
    machine: Vec<String>,
    /// Filter by fleet group
    #[arg(long)]
    group: Option<String>,
    /// Filter by source
    #[arg(long)]
    source: Option<SourceFilter>,
    /// Filter by project substring
    #[arg(long)]
    project: Option<String>,
    /// Maximum number of sessions
    #[arg(long, default_value_t = 30)]
    limit: usize,
    /// Bypass local manifest cache
    #[arg(long)]
    refresh: bool,
    /// Emit JSON output
    #[arg(long)]
    json: bool,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
}

#[derive(Args)]
pub(super) struct SyncMachinesArgs {
    /// Remote store URL (`s3://bucket/prefix` or `file:///path`)
    #[arg(long)]
    url: Option<String>,
    /// Filter by fleet group
    #[arg(long)]
    group: Option<String>,
    /// Expand folded ephemeral sandbox groups into individual machine rows
    #[arg(long)]
    expand: bool,
    /// Bypass local manifest cache
    #[arg(long)]
    refresh: bool,
    /// Emit JSON output
    #[arg(long)]
    json: bool,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
}

#[derive(Args)]
pub(super) struct SyncRestoreArgs {
    /// Session ID to restore (omit with --all)
    session: Option<String>,
    /// Restore all matching sessions
    #[arg(long)]
    all: bool,
    /// Destination directory (must not be inside ~/.memex)
    #[arg(long = "to")]
    to: PathBuf,
    /// Remote store URL (`s3://bucket/prefix` or `file:///path`)
    #[arg(long)]
    url: Option<String>,
    /// Limit to one machine ID or label
    #[arg(long)]
    machine: Option<String>,
    /// Limit to one fleet group
    #[arg(long)]
    group: Option<String>,
    /// Emit JSON output
    #[arg(long)]
    json: bool,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
}

#[derive(Args)]
pub(super) struct SyncPullArgs {
    /// Session ID to pull into the local Claude or Codex harness store
    session: String,
    /// Remote store URL (`s3://bucket/prefix` or `file:///path`)
    #[arg(long)]
    url: Option<String>,
    /// Machine ID or label when the session exists on multiple machines
    #[arg(long)]
    machine: Option<String>,
    /// Limit to one fleet group
    #[arg(long)]
    group: Option<String>,
    /// Disambiguate source (`claude` or `codex`)
    #[arg(long)]
    source: Option<String>,
    /// If a divergent local copy exists, write a sibling fork instead of failing
    #[arg(long)]
    fork: bool,
    /// Replace a divergent local copy in place
    #[arg(long, conflicts_with = "fork")]
    force: bool,
    /// Show destination and action without writing files
    #[arg(long)]
    dry_run: bool,
    /// Emit JSON output
    #[arg(long)]
    json: bool,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
}

#[derive(Args)]
pub(super) struct SyncStatusArgs {
    /// Remote store URL (`s3://bucket/prefix` or `file:///path`)
    #[arg(long)]
    url: Option<String>,
    /// Emit JSON output
    #[arg(long)]
    json: bool,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
}

#[derive(Args)]
pub(super) struct SyncPruneArgs {
    /// Remote store URL (`s3://bucket/prefix` or `file:///path`)
    #[arg(long)]
    url: Option<String>,
    /// Delete a specific machine prefix (by ID or label)
    #[arg(long)]
    machine: Option<String>,
    /// Delete machines belonging to this fleet group
    #[arg(long)]
    group: Option<String>,
    /// Only delete machines older than this many days
    #[arg(long)]
    older_than_days: Option<u64>,
    /// Restrict deletion to ephemeral sandboxes
    #[arg(long)]
    ephemeral_only: bool,
    /// Instead of deleting machines, sweep unreferenced blobs/index files under this machine's prefix
    #[arg(long)]
    sweep_orphans: bool,
    /// Preview deletions without modifying the remote store
    #[arg(long)]
    dry_run: bool,
    /// Skip safety confirmation for destructive deletes
    #[arg(long)]
    yes: bool,
    /// Emit JSON output
    #[arg(long)]
    json: bool,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
}

fn resolve_url(explicit: Option<&str>, config: &UserConfig) -> Result<String> {
    if let Some(url) = explicit.map(str::trim).filter(|value| !value.is_empty()) {
        return Ok(url.to_string());
    }
    config.sync.resolved_url().ok_or_else(|| {
        anyhow!(
            "no remote sync URL configured; pass --url <s3://bucket/prefix|file:///path>, set MEMEX_SYNC_URL, or add `[sync] url = \"...\"` to config.toml"
        )
    })
}

fn run_local_index(paths: &Paths, config: &UserConfig) -> Result<()> {
    let cli = Cli::try_parse_from(["memex", "index", "--no-embeddings"])?;
    let Some(Commands::Index { mut index, .. }) = cli.command else {
        unreachable!()
    };
    index.root = Some(paths.root.clone());
    let options = build_ingest_options(&index, config)?;
    paths.ensure_dirs()?;
    let lease = IngestLease::acquire(paths, "sync push index", INGEST_LEASE_TIMEOUT)?;
    let search_index = SearchIndex::open_or_create_for_ingest(&paths.index)?;
    let _report = ingest_all(paths, &search_index, &options, &lease)?;
    Ok(())
}

pub(super) fn run(command: SyncCommand) -> Result<()> {
    match command {
        SyncCommand::Push(args) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let url = resolve_url(args.url.as_deref(), &config)?;
            if !args.no_index {
                run_local_index(&paths, &config)?;
            }
            let store = RemoteStore::open(&url)?;
            let options = PushOptions {
                label: args.label.or_else(|| config.sync.resolved_label()),
                group: args.group.or_else(|| config.sync.resolved_group()),
                ephemeral: args.ephemeral || config.sync.is_ephemeral(),
                publish_index: config.sync.publish_index(),
                raw_only: args.raw_only,
                dry_run: args.dry_run,
            };
            let report = push(&paths, &config, &store, &options)?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                let prefix = if report.dry_run { "[dry-run] " } else { "" };
                println!(
                    "{prefix}Synced machine {} ({}){}: {} sessions ({} files uploaded, {} reused, {})",
                    report.label,
                    report.machine_id,
                    report
                        .group
                        .as_deref()
                        .map(|g| format!(" [group: {g}]"))
                        .unwrap_or_default(),
                    report.sessions_total,
                    report.files_uploaded,
                    report.files_reused,
                    format_bytes(report.bytes_uploaded),
                );
                if report.index_published {
                    println!(
                        "{prefix}Published search index gen {}: {} files uploaded, {} reused ({})",
                        report.index_generation.unwrap_or(0),
                        report.index_files_uploaded,
                        report.index_files_reused,
                        format_bytes(report.index_bytes_uploaded),
                    );
                }
                if report.non_file_sessions_skipped > 0 {
                    println!(
                        "Note: skipped {} database-backed or missing session entries",
                        report.non_file_sessions_skipped
                    );
                }
            }
            Ok(())
        }

        SyncCommand::Search(args) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let url = resolve_url(args.url.as_deref(), &config)?;
            let store = RemoteStore::open(&url)?;
            let since = args.since.as_deref().map(parse_ts_ms).transpose()?;
            let until = args.until.as_deref().map(parse_ts_ms).transpose()?;
            let request = RemoteSearchRequest {
                query: args.query,
                machines: args.machine,
                group: args.group,
                project: args.project,
                roles: args.roles,
                tool: args.tool,
                session_id: args.session_id,
                source: args.source,
                since,
                until,
                limit: args.limit,
                mode: args.mode.into(),
                refresh: args.refresh,
            };
            let report = search_remote(&paths, &config, &store, &request)?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                for warning in &report.warnings {
                    eprintln!("warning: {warning}");
                }
                if report.hits.is_empty() {
                    println!("No remote matches.");
                } else {
                    for hit in &report.hits {
                        let snippet: String = hit
                            .record
                            .text
                            .split_whitespace()
                            .collect::<Vec<_>>()
                            .join(" ")
                            .chars()
                            .take(140)
                            .collect();
                        let group_tag = hit
                            .group
                            .as_deref()
                            .map(|g| format!("/{g}"))
                            .unwrap_or_default();
                        println!(
                            "[{}{}] ({:.2}) {} {} [{}] {}",
                            hit.machine_label,
                            group_tag,
                            hit.score,
                            hit.record.source.storage_label(),
                            hit.record.session_id,
                            hit.record.role,
                            snippet
                        );
                    }
                }
                if !report.machines.is_empty() {
                    let reqs: usize = report.machines.iter().map(|m| m.stats.requests).sum();
                    let bytes: u64 = report.machines.iter().map(|m| m.stats.bytes).sum();
                    eprintln!(
                        "Searched {} remote machine(s): {} GET(s), {} transferred",
                        report.machines.len(),
                        reqs,
                        format_bytes(bytes),
                    );
                }
            }
            Ok(())
        }

        SyncCommand::Sessions(args) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let url = resolve_url(args.url.as_deref(), &config)?;
            let store = RemoteStore::open(&url)?;
            let rows = list_remote_sessions(
                &paths,
                &config,
                &store,
                &RemoteSessionQuery {
                    machines: &args.machine,
                    group: args.group.as_deref(),
                    source: args.source,
                    project: args.project.as_deref(),
                    limit: args.limit,
                    refresh: args.refresh,
                },
            )?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&rows)?);
            } else if rows.is_empty() {
                println!("No remote sessions found.");
            } else {
                for row in rows {
                    let title = row.title.as_deref().unwrap_or("(untitled)");
                    let group_tag = row
                        .group
                        .as_deref()
                        .map(|g| format!("/{g}"))
                        .unwrap_or_default();
                    println!(
                        "{}{}  {}  {}  {} msgs  {}  {}",
                        row.machine_label,
                        group_tag,
                        row.source,
                        row.session_id,
                        row.message_count,
                        format_bytes(row.raw_bytes),
                        title
                    );
                }
            }
            Ok(())
        }

        SyncCommand::Machines(args) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let url = resolve_url(args.url.as_deref(), &config)?;
            let store = RemoteStore::open(&url)?;
            let report = list_remote_machines(
                &paths,
                &config,
                &store,
                args.group.as_deref(),
                args.expand,
                args.refresh,
            )?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                if report.machines.is_empty() && report.ephemeral_groups.is_empty() {
                    println!("No machines in remote store.");
                }
                for m in &report.machines {
                    let group_tag = m
                        .group
                        .as_deref()
                        .map(|g| format!(" [group: {g}]"))
                        .unwrap_or_default();
                    let eph = if m.ephemeral { " (ephemeral)" } else { "" };
                    let idx = m
                        .index_bytes
                        .map(|b| format!(", index {}", format_bytes(b)))
                        .unwrap_or_else(|| ", raw-only".to_string());
                    println!(
                        "{} ({}){}{}: {} sessions, raw {}{}",
                        m.label,
                        m.machine_id,
                        group_tag,
                        eph,
                        m.sessions,
                        format_bytes(m.raw_bytes),
                        idx
                    );
                }
                for g in &report.ephemeral_groups {
                    println!(
                        "group {} ({} ephemeral sandbox(es)): {} sessions, raw {}, index {}",
                        g.group,
                        g.machines,
                        g.sessions,
                        format_bytes(g.raw_bytes),
                        format_bytes(g.index_bytes),
                    );
                }
            }
            Ok(())
        }

        SyncCommand::Restore(args) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let url = resolve_url(args.url.as_deref(), &config)?;
            let store = RemoteStore::open(&url)?;
            let report = restore_sessions(
                &paths,
                &config,
                &store,
                &RestoreOptions {
                    session_id: args.session.as_deref(),
                    all: args.all,
                    machine: args.machine.as_deref(),
                    group: args.group.as_deref(),
                    dest: &args.to,
                },
            )?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "Restored {} session(s), {} file(s) ({}) to {}",
                    report.sessions_restored,
                    report.files_restored,
                    format_bytes(report.bytes_written),
                    report.destination.display()
                );
            }
            Ok(())
        }

        SyncCommand::Pull(args) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let url = resolve_url(args.url.as_deref(), &config)?;
            let store = RemoteStore::open(&url)?;
            let options = PullOptions {
                session_id: args.session,
                machine: args.machine,
                group: args.group,
                source: args.source,
                fork: args.fork,
                force: args.force,
                dry_run: args.dry_run,
            };
            let report = pull_session(&paths, &config, &store, &options)?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                let prefix = if report.dry_run { "[dry-run] " } else { "" };
                println!(
                    "{prefix}{:?} {} session {} from {} ({}):",
                    report.action,
                    report.source,
                    report.session_id,
                    report.machine_label,
                    report.machine_id
                );
                for path in &report.files {
                    println!("  {}", path.display());
                }
            }
            Ok(())
        }

        SyncCommand::Status(args) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let ephemeral = config.sync.is_ephemeral();
            let identity = MachineIdentity::resolve(
                &paths,
                ephemeral,
                config.sync.resolved_label().as_deref(),
            )?;
            let url = args.url.or_else(|| config.sync.resolved_url());
            let remote_manifest = match &url {
                Some(url) => {
                    let store = RemoteStore::open(url)?;
                    fetch_manifest(&store, &identity.uuid)?
                }
                None => None,
            };

            #[derive(Serialize)]
            struct StatusOut {
                machine_id: String,
                label: String,
                group: Option<String>,
                ephemeral: bool,
                url: Option<String>,
                remote_sessions: Option<usize>,
                remote_raw_bytes: Option<u64>,
                remote_index_generation: Option<u64>,
                remote_index_bytes: Option<u64>,
            }
            let out = StatusOut {
                machine_id: identity.uuid,
                label: identity.label,
                group: config.sync.resolved_group(),
                ephemeral,
                url,
                remote_sessions: remote_manifest.as_ref().map(|m| m.sessions.len()),
                remote_raw_bytes: remote_manifest.as_ref().map(|m| m.total_raw_bytes()),
                remote_index_generation: remote_manifest
                    .as_ref()
                    .and_then(|m| m.index.as_ref().map(|i| i.generation)),
                remote_index_bytes: remote_manifest
                    .as_ref()
                    .and_then(|m| m.index.as_ref().map(|i| i.total_bytes)),
            };
            if args.json {
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!("machine: {} ({})", out.label, out.machine_id);
                if let Some(group) = &out.group {
                    println!("group:   {group}");
                }
                println!(
                    "url:     {}",
                    out.url.as_deref().unwrap_or("(not configured)")
                );
                if let Some(sessions) = out.remote_sessions {
                    println!(
                        "remote:  {} session(s), raw {}, index gen {:?} ({})",
                        sessions,
                        format_bytes(out.remote_raw_bytes.unwrap_or(0)),
                        out.remote_index_generation,
                        format_bytes(out.remote_index_bytes.unwrap_or(0)),
                    );
                } else if out.url.is_some() {
                    println!("remote:  not pushed yet");
                }
            }
            Ok(())
        }

        SyncCommand::Prune(args) => {
            if !args.dry_run && !args.yes {
                bail!("pass --yes to confirm deletion (or use --dry-run to preview)");
            }
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let url = resolve_url(args.url.as_deref(), &config)?;
            let store = RemoteStore::open(&url)?;
            let options = PruneOptions {
                machine: args.machine,
                group: args.group,
                older_than_days: args.older_than_days,
                ephemeral_only: args.ephemeral_only,
                sweep_orphans: args.sweep_orphans,
                dry_run: args.dry_run,
            };
            let report = prune(&paths, &config, &store, &options)?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                let prefix = if report.dry_run { "[dry-run] " } else { "" };
                println!(
                    "{prefix}Deleted {} object(s) across {} machine(s)",
                    report.objects_deleted,
                    report.machines_deleted.len()
                );
            }
            Ok(())
        }
    }
}

fn parse_ts_ms(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    if let Ok(num) = trimmed.parse::<u64>() {
        // Treat <= 10-digit numbers as Unix seconds, larger as milliseconds.
        return Ok(if num < 10_000_000_000 {
            num * 1000
        } else {
            num
        });
    }
    let dt = chrono::DateTime::parse_from_rfc3339(trimmed)
        .with_context(|| format!("invalid timestamp {raw:?}; expected RFC3339 or Unix epoch"))?;
    Ok(dt.timestamp_millis().max(0) as u64)
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}
