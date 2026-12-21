//! `memex sync`: remote sync backed by a running `memex sync serve` hub (`http://`/`https://`)
//! or direct object storage (`s3://`/`file://`) for multi-machine and multi-sandbox fleets.

use super::*;
use crate::machine_identity::MachineIdentity;
use crate::sync::client::{HubClient, is_hub_url};
use crate::sync::hub::{Hub, HubPruneRequest, HubSearchRequest, serve_blocking};
use crate::sync::manifest::fetch_manifest;
use crate::sync::prune::{PruneOptions, prune};
use crate::sync::push::{PushOptions, push, push_to_hub};
use crate::sync::remote_dir::RemoteIndexMode;
use crate::sync::restore::{
    PullOptions, RestoreOptions, pull_session, pull_session_from_hub, restore_sessions,
    restore_sessions_from_hub,
};
use crate::sync::search::{
    RemoteSearchRequest, RemoteSessionQuery, list_remote_machines, list_remote_sessions,
    search_remote,
};
use crate::sync::store::RemoteStore;
use crate::sync::tokens::TokenRole;
use anyhow::bail;
use std::net::SocketAddr;

#[derive(Subcommand)]
pub(super) enum SyncCommand {
    /// Run the Memex sync & search hub process (unified Tantivy + SQLite + zstd blobs + optional S3 mirror)
    #[command(
        after_help = "EXAMPLES:\n    memex sync serve --listen 127.0.0.1:7742\n    memex sync serve --listen 0.0.0.0:7742 --mirror s3://my-bucket/memex"
    )]
    Serve(SyncServeArgs),
    /// Manage per-sandbox and per-machine revocable bearer tokens for `memex sync serve`
    Token {
        #[command(subcommand)]
        action: SyncTokenCommand,
    },
    /// Archive local sessions and index updates to a running hub (`http://`) or object store (`s3://`, `file://`)
    #[command(
        after_help = "EXAMPLES:\n    memex sync push\n    MEMEX_SYNC_URL=http://hub:7742 MEMEX_SYNC_TOKEN=mmx_... MEMEX_SYNC_GROUP=sandboxes memex sync push --ephemeral"
    )]
    Push(SyncPushArgs),
    /// Search across your machines and sandboxes from the remote hub or object store
    Search(SyncSearchArgs),
    /// List sessions across all machines and sandboxes
    Sessions(SyncSessionsArgs),
    /// List machines and folded ephemeral sandbox groups
    Machines(SyncMachinesArgs),
    /// Restore raw session files to a directory (byte-verified, never overwrites)
    Restore(SyncRestoreArgs),
    /// Pull a Claude or Codex session straight into the local harness store to continue it
    Pull(SyncPullArgs),
    /// Show local machine identity, resolved remote URL, and remote sync state
    Status(SyncStatusArgs),
    /// Delete expired ephemeral sandboxes or sweep unreferenced blobs
    Prune(SyncPruneArgs),
}

#[derive(Args)]
pub(super) struct SyncServeArgs {
    /// Address and port to bind
    #[arg(long, default_value = "127.0.0.1:7742")]
    listen: SocketAddr,
    /// Optional S3 or file:// URL to mirror raw blobs and machine manifests to
    #[arg(long)]
    mirror: Option<String>,
    /// Disable Bearer token authentication (only recommended for loopback/isolated testing)
    #[arg(long)]
    no_auth: bool,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
}

#[derive(Subcommand)]
pub(super) enum SyncTokenCommand {
    /// Mint a new revocable bearer token (`mmx_...`)
    Create {
        /// Human-readable token name (e.g. `runner-42` or `macbook`)
        #[arg(long)]
        name: String,
        /// Permission role: `sandbox` (push + read), `read` (read-only), or `admin`
        #[arg(long, default_value = "sandbox")]
        role: String,
        /// Restrict pushes to one fleet group
        #[arg(long)]
        group: Option<String>,
        /// Restrict pushes to one exact machine ID
        #[arg(long)]
        machine_id: Option<String>,
        /// Emit JSON output
        #[arg(long)]
        json: bool,
        /// Path to memex data directory [default: ~/.memex]
        #[arg(long)]
        root: Option<PathBuf>,
    },
    /// List all tokens (active and revoked)
    List {
        /// Emit JSON output
        #[arg(long)]
        json: bool,
        /// Path to memex data directory [default: ~/.memex]
        #[arg(long)]
        root: Option<PathBuf>,
    },
    /// Revoke an active token immediately by ID or name
    Revoke {
        /// Token ID or exact token name
        target: String,
        /// Emit JSON output
        #[arg(long)]
        json: bool,
        /// Path to memex data directory [default: ~/.memex]
        #[arg(long)]
        root: Option<PathBuf>,
    },
}

#[derive(Args)]
pub(super) struct SyncPushArgs {
    /// Remote hub (`http://`, `https://`) or object-store (`s3://`, `file://`) URL
    #[arg(long)]
    url: Option<String>,
    /// Bearer token for hub authentication; overrides MEMEX_SYNC_TOKEN and [sync] token
    #[arg(long)]
    token: Option<String>,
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
    /// Archive raw session files without publishing/indexing search records
    #[arg(long)]
    raw_only: bool,
    /// Show what would be uploaded without writing remotely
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
pub(super) enum CliRemoteMode {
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
    /// Remote hub (`http://`, `https://`) or object-store (`s3://`, `file://`) URL
    #[arg(long)]
    url: Option<String>,
    /// Bearer token for hub authentication
    #[arg(long)]
    token: Option<String>,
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
    /// S3/file index read strategy: auto (download small, range-read large), range, or download
    #[arg(long, value_enum, default_value_t = CliRemoteMode::Auto)]
    mode: CliRemoteMode,
    /// Bypass local S3/file manifest cache and re-list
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
    /// Remote hub or object-store URL
    #[arg(long)]
    url: Option<String>,
    /// Bearer token for hub authentication
    #[arg(long)]
    token: Option<String>,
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
    /// Remote hub or object-store URL
    #[arg(long)]
    url: Option<String>,
    /// Bearer token for hub authentication
    #[arg(long)]
    token: Option<String>,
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
    /// Remote hub or object-store URL
    #[arg(long)]
    url: Option<String>,
    /// Bearer token for hub authentication
    #[arg(long)]
    token: Option<String>,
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
    /// Remote hub or object-store URL
    #[arg(long)]
    url: Option<String>,
    /// Bearer token for hub authentication
    #[arg(long)]
    token: Option<String>,
    /// Machine ID or label when the session exists on multiple machines
    #[arg(long)]
    machine: Option<String>,
    /// Limit to one fleet group
    #[arg(long)]
    group: Option<String>,
    /// Disambiguate source (`claude` or `codex`)
    #[arg(long)]
    source: Option<String>,
    /// If a divergent local copy exists, create an independent fork with a fresh session ID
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
    /// Remote hub or object-store URL
    #[arg(long)]
    url: Option<String>,
    /// Bearer token for hub authentication
    #[arg(long)]
    token: Option<String>,
    /// Emit JSON output
    #[arg(long)]
    json: bool,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
}

#[derive(Args)]
pub(super) struct SyncPruneArgs {
    /// Remote hub or object-store URL
    #[arg(long)]
    url: Option<String>,
    /// Bearer token for hub authentication
    #[arg(long)]
    token: Option<String>,
    /// Delete a specific machine (by ID or label)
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
    /// Sweep unreferenced blobs instead of deleting machines
    #[arg(long)]
    sweep_orphans: bool,
    /// Preview deletions without modifying remote state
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
            "no remote sync URL configured; pass --url <http://...|s3://...|file://...>, set MEMEX_SYNC_URL, or add `[sync] url = \"...\"` to config.toml"
        )
    })
}

fn resolve_token(explicit: Option<String>, config: &UserConfig) -> Option<String> {
    explicit
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| config.sync.resolved_token())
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

/// Entrypoint invoked by `memex search --remote` so primary search queries the configured
/// remote hub (`http://`/`https://`) or object store (`s3://`/`file://`) directly.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_remote_search_from_cli(
    query: String,
    machines: Vec<String>,
    group: Option<String>,
    project: Option<String>,
    roles: Vec<String>,
    tool: Option<String>,
    session_id: Option<String>,
    source: Option<SourceFilter>,
    since: Option<String>,
    until: Option<String>,
    limit: usize,
    format: SearchFormat,
    pretty: bool,
    root: Option<PathBuf>,
) -> Result<()> {
    let paths = Paths::new(root)?;
    let config = UserConfig::load(&paths)?;
    let url = resolve_url(None, &config)?;
    let token = resolve_token(None, &config);
    let since = since.as_deref().map(parse_ts_ms).transpose()?;
    let until = until.as_deref().map(parse_ts_ms).transpose()?;

    let report = if is_hub_url(&url) {
        let client = HubClient::new(&url, token)?;
        client.search(&HubSearchRequest {
            query,
            machines,
            group,
            project,
            roles,
            tool,
            session_id,
            source,
            since,
            until,
            limit,
        })?
    } else {
        let store = RemoteStore::open(&url)?;
        search_remote(
            &paths,
            &config,
            &store,
            &RemoteSearchRequest {
                query,
                machines,
                group,
                project,
                roles,
                tool,
                session_id,
                source,
                since,
                until,
                limit,
                mode: RemoteIndexMode::Auto,
                refresh: false,
            },
        )?
    };

    for warning in &report.warnings {
        eprintln!("warning: {warning}");
    }

    match format {
        SearchFormat::Json => {
            if pretty {
                println!("{}", serde_json::to_string_pretty(&report.hits)?);
            } else {
                println!("{}", serde_json::to_string(&report.hits)?);
            }
        }
        SearchFormat::Jsonl | SearchFormat::Toon => {
            for hit in &report.hits {
                println!("{}", serde_json::to_string(hit)?);
            }
        }
        SearchFormat::Text => {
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
                    println!(
                        "[{}] ({:.2}) {} {} [{}] {}",
                        hit.machine_label,
                        hit.score,
                        hit.record.source.storage_label(),
                        hit.record.session_id,
                        hit.record.role,
                        snippet
                    );
                }
            }
        }
    }
    Ok(())
}

pub(super) fn run(command: SyncCommand) -> Result<()> {
    match command {
        SyncCommand::Serve(args) => {
            let paths = Paths::new(args.root)?;
            let mirror = args.mirror.as_deref().map(RemoteStore::open).transpose()?;
            let hub = Hub::open(&paths, !args.no_auth, mirror)?;
            if let Some(created) = hub.ensure_bootstrap_token()? {
                eprintln!(
                    "Bootstrapped admin token ({}):\n  export MEMEX_SYNC_TOKEN={}",
                    created.record.id, created.secret
                );
                eprintln!(
                    "Mint scoped sandbox tokens with: memex sync token create --name <sandbox> --role sandbox --group sandboxes"
                );
            }
            eprintln!(
                "Memex sync hub listening on http://{} (auth: {})",
                args.listen,
                if args.no_auth {
                    "disabled"
                } else {
                    "bearer token"
                }
            );
            serve_blocking(hub, args.listen)
        }

        SyncCommand::Token { action } => match action {
            SyncTokenCommand::Create {
                name,
                role,
                group,
                machine_id,
                json,
                root,
            } => {
                let paths = Paths::new(root)?;
                let hub = Hub::open(&paths, true, None)?;
                let parsed_role = TokenRole::parse(&role)?;
                let created =
                    hub.create_token(&name, parsed_role, group.as_deref(), machine_id.as_deref())?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&created)?);
                } else {
                    println!(
                        "Created {} token {:?} (id={}):",
                        created.record.role.as_str(),
                        created.record.name,
                        created.record.id
                    );
                    println!("  export MEMEX_SYNC_TOKEN={}", created.secret);
                    println!("Save this token now — only its SHA-256 hash is stored.");
                }
                Ok(())
            }
            SyncTokenCommand::List { json, root } => {
                let paths = Paths::new(root)?;
                let hub = Hub::open(&paths, true, None)?;
                let tokens = hub.list_tokens()?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&tokens)?);
                } else if tokens.is_empty() {
                    println!("No tokens created yet.");
                } else {
                    for token in tokens {
                        let status = if token.is_revoked() {
                            "revoked"
                        } else {
                            "active"
                        };
                        let scope = match (&token.group, &token.machine_id) {
                            (Some(g), Some(m)) => format!(" group={g} machine={m}"),
                            (Some(g), None) => format!(" group={g}"),
                            (None, Some(m)) => format!(" machine={m}"),
                            (None, None) => String::new(),
                        };
                        println!(
                            "{}  {}  role={}  [{}]{}",
                            token.id,
                            token.name,
                            token.role.as_str(),
                            status,
                            scope
                        );
                    }
                }
                Ok(())
            }
            SyncTokenCommand::Revoke { target, json, root } => {
                let paths = Paths::new(root)?;
                let hub = Hub::open(&paths, true, None)?;
                let revoked = hub.revoke_token(&target)?;
                if json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(
                            &serde_json::json!({ "target": target, "revoked": revoked })
                        )?
                    );
                } else if revoked == 0 {
                    println!("No active token matched {target:?}.");
                } else {
                    println!("Revoked {revoked} token(s) matching {target:?}.");
                }
                Ok(())
            }
        },

        SyncCommand::Push(args) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let url = resolve_url(args.url.as_deref(), &config)?;
            let token = resolve_token(args.token, &config);
            if !args.no_index {
                run_local_index(&paths, &config)?;
            }
            let options = PushOptions {
                label: args.label.or_else(|| config.sync.resolved_label()),
                group: args.group.or_else(|| config.sync.resolved_group()),
                ephemeral: args.ephemeral || config.sync.is_ephemeral(),
                publish_index: config.sync.publish_index(),
                raw_only: args.raw_only,
                dry_run: args.dry_run,
                settle_secs: 0,
            };
            let report = if is_hub_url(&url) {
                let client = HubClient::new(&url, token)?;
                push_to_hub(&paths, &config, &client, &options)?
            } else {
                let store = RemoteStore::open(&url)?;
                push(&paths, &config, &store, &options)?
            };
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
                if report.records_indexed > 0 {
                    println!(
                        "{prefix}Indexed {} record(s) on hub",
                        report.records_indexed
                    );
                } else if report.index_unchanged {
                    println!("{prefix}Search index unchanged (0 bytes uploaded)");
                } else if report.index_published {
                    println!(
                        "{prefix}Published search index gen {}: {} files uploaded, {} reused ({})",
                        report.index_generation.unwrap_or(0),
                        report.index_files_uploaded,
                        report.index_files_reused,
                        format_bytes(report.index_bytes_uploaded),
                    );
                }
                if report.sqlite_snapshots_captured > 0 {
                    println!(
                        "{prefix}Captured {} SQLite database snapshot(s)",
                        report.sqlite_snapshots_captured
                    );
                }
                if report.non_file_sessions_skipped > 0 {
                    println!(
                        "Note: skipped {} missing or non-file session entries",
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
            let token = resolve_token(args.token, &config);
            let since = args.since.as_deref().map(parse_ts_ms).transpose()?;
            let until = args.until.as_deref().map(parse_ts_ms).transpose()?;
            let report = if is_hub_url(&url) {
                let client = HubClient::new(&url, token)?;
                client.search(&HubSearchRequest {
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
                })?
            } else {
                let store = RemoteStore::open(&url)?;
                search_remote(
                    &paths,
                    &config,
                    &store,
                    &RemoteSearchRequest {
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
                    },
                )?
            };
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
            }
            Ok(())
        }

        SyncCommand::Sessions(args) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let url = resolve_url(args.url.as_deref(), &config)?;
            let token = resolve_token(args.token, &config);
            let rows = if is_hub_url(&url) {
                let client = HubClient::new(&url, token)?;
                let source_str = args.source.map(|s| s.storage_labels()[0]);
                client.sessions(
                    args.machine.first().map(String::as_str),
                    args.group.as_deref(),
                    source_str,
                    args.project.as_deref(),
                    args.limit,
                )?
            } else {
                let store = RemoteStore::open(&url)?;
                list_remote_sessions(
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
                )?
            };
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
            let token = resolve_token(args.token, &config);
            let report = if is_hub_url(&url) {
                let client = HubClient::new(&url, token)?;
                client.machines(args.group.as_deref(), args.expand)?
            } else {
                let store = RemoteStore::open(&url)?;
                list_remote_machines(
                    &paths,
                    &config,
                    &store,
                    args.group.as_deref(),
                    args.expand,
                    args.refresh,
                )?
            };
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
                    println!(
                        "{} ({}){}{}: {} sessions, raw {}",
                        m.label,
                        m.machine_id,
                        group_tag,
                        eph,
                        m.sessions,
                        format_bytes(m.raw_bytes),
                    );
                }
                for g in &report.ephemeral_groups {
                    println!(
                        "group {} ({} ephemeral sandbox(es)): {} sessions, raw {}",
                        g.group,
                        g.machines,
                        g.sessions,
                        format_bytes(g.raw_bytes),
                    );
                }
            }
            Ok(())
        }

        SyncCommand::Restore(args) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let url = resolve_url(args.url.as_deref(), &config)?;
            let token = resolve_token(args.token, &config);
            let opts = RestoreOptions {
                session_id: args.session.as_deref(),
                all: args.all,
                machine: args.machine.as_deref(),
                group: args.group.as_deref(),
                dest: &args.to,
            };
            let report = if is_hub_url(&url) {
                let client = HubClient::new(&url, token)?;
                restore_sessions_from_hub(&paths, &client, &opts)?
            } else {
                let store = RemoteStore::open(&url)?;
                restore_sessions(&paths, &config, &store, &opts)?
            };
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
            let token = resolve_token(args.token, &config);
            let options = PullOptions {
                session_id: args.session,
                machine: args.machine,
                group: args.group,
                source: args.source,
                fork: args.fork,
                force: args.force,
                dry_run: args.dry_run,
            };
            let report = if is_hub_url(&url) {
                let client = HubClient::new(&url, token)?;
                pull_session_from_hub(&config, &client, &options)?
            } else {
                let store = RemoteStore::open(&url)?;
                pull_session(&paths, &config, &store, &options)?
            };
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                let prefix = if report.dry_run { "[dry-run] " } else { "" };
                let fork_note = report
                    .forked_session_id
                    .as_deref()
                    .map(|id| format!(" -> forked session {id}"))
                    .unwrap_or_default();
                println!(
                    "{prefix}{:?} {} session {}{} from {} ({}):",
                    report.action,
                    report.source,
                    report.session_id,
                    fork_note,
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
            let token = resolve_token(args.token, &config);

            #[derive(Serialize)]
            struct StatusOut {
                machine_id: String,
                label: String,
                group: Option<String>,
                ephemeral: bool,
                url: Option<String>,
                backend: &'static str,
                remote_sessions: Option<usize>,
                remote_raw_bytes: Option<u64>,
                hub_machines: Option<usize>,
                hub_sessions: Option<usize>,
            }

            let mut out = StatusOut {
                machine_id: identity.uuid.clone(),
                label: identity.label,
                group: config.sync.resolved_group(),
                ephemeral,
                url: url.clone(),
                backend: "none",
                remote_sessions: None,
                remote_raw_bytes: None,
                hub_machines: None,
                hub_sessions: None,
            };

            if let Some(url_str) = &url {
                if is_hub_url(url_str) {
                    out.backend = "hub";
                    let client = HubClient::new(url_str, token)?;
                    let health = client.health()?;
                    out.hub_machines = Some(health.machines);
                    out.hub_sessions = Some(health.sessions);
                } else {
                    out.backend = "object-store";
                    let store = RemoteStore::open(url_str)?;
                    if let Some(manifest) = fetch_manifest(&store, &identity.uuid)? {
                        out.remote_sessions = Some(manifest.sessions.len());
                        out.remote_raw_bytes = Some(manifest.total_raw_bytes());
                    }
                }
            }

            if args.json {
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!("machine: {} ({})", out.label, out.machine_id);
                if let Some(group) = &out.group {
                    println!("group:   {group}");
                }
                println!(
                    "url:     {} ({})",
                    out.url.as_deref().unwrap_or("(not configured)"),
                    out.backend
                );
                if let (Some(m), Some(s)) = (out.hub_machines, out.hub_sessions) {
                    println!("hub:     {m} machine(s), {s} session(s)");
                } else if let Some(sessions) = out.remote_sessions {
                    println!(
                        "remote:  {} session(s), raw {}",
                        sessions,
                        format_bytes(out.remote_raw_bytes.unwrap_or(0)),
                    );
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
            let token = resolve_token(args.token, &config);
            let report = if is_hub_url(&url) {
                let client = HubClient::new(&url, token)?;
                client.prune(&HubPruneRequest {
                    machine: args.machine,
                    group: args.group,
                    older_than_days: args.older_than_days,
                    ephemeral_only: args.ephemeral_only,
                    sweep_orphans: args.sweep_orphans,
                    dry_run: args.dry_run,
                })?
            } else {
                let store = RemoteStore::open(&url)?;
                prune(
                    &paths,
                    &config,
                    &store,
                    &PruneOptions {
                        machine: args.machine,
                        group: args.group,
                        older_than_days: args.older_than_days,
                        ephemeral_only: args.ephemeral_only,
                        sweep_orphans: args.sweep_orphans,
                        dry_run: args.dry_run,
                    },
                )?
            };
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
