//! `memex sync`: share history between machines through a depot.
use super::{OutputArgs, OutputFormat};
use crate::config::{Paths, UserConfig};
use crate::sync::{DepotClient, FoldOptions, Freshness, Listing, SyncTarget, serve};
use anyhow::{Result, anyhow, bail};
use clap::{Args, Subcommand, ValueEnum};
use memex_depot::{Claims, Scope, mint};
use std::path::PathBuf;

#[derive(Debug, Args)]
pub(super) struct SyncArgs {
    #[command(subcommand)]
    action: SyncCommand,
    /// Path to memex data directory [default: ~/.memex]
    #[arg(long, global = true)]
    root: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
enum SyncCommand {
    /// Publish this machine's index: uploads only segments the depot does not have
    Push {
        /// Publish the index as it is instead of indexing new sessions first
        #[arg(long)]
        no_index: bool,
        /// The daemon has just indexed with the current settings
        #[arg(long, hide = true, requires = "no_index")]
        indexed: bool,
        #[command(flatten)]
        output: OutputArgs,
    },
    /// Show what a push would publish and what it would hold back, without uploading anything
    Preview(PreviewArgs),
    /// Merge the small indexes of quiet machines, such as finished sandboxes, into one
    ///
    /// Pushing from a machine with a `full` token does this by itself once it is worthwhile.
    Fold {
        /// Merge only if at least this many machines qualify
        #[arg(long, default_value_t = FoldOptions::default().min_machines)]
        min_machines: usize,
        /// Minutes a machine must have published nothing
        #[arg(long, default_value_t = FoldOptions::default().idle.as_secs() / 60)]
        idle_minutes: u64,
        #[command(flatten)]
        output: OutputArgs,
    },
    /// Show which machines have published history
    Status {
        #[command(flatten)]
        output: OutputArgs,
    },
    /// Delete a machine's published history from the depot
    Remove { machine: String },
    /// Create an access token for a machine
    Token {
        /// Machine the token may publish; end with `*` for a family, such as `sandbox-*`
        #[arg(long)]
        machine: String,
        /// What the token allows: push cannot read any history back
        #[arg(long, value_enum, default_value_t = TokenScope::Push)]
        scope: TokenScope,
        /// Days until the token stops working [default: never]
        #[arg(long)]
        days: Option<u64>,
        /// Depot directory holding the signing secret [default: MEMEX_DEPOT_SECRET]
        #[arg(long)]
        data: Option<PathBuf>,
    },
    /// Generate a client-side encryption keypair for the depot
    ///
    /// Keep the private key (`mxk1...`) on machines that search and fold; give the public key
    /// (`mxp1...`) to push-only sandboxes so they can upload encrypted history without reading
    /// other machines.
    Keygen {
        #[command(flatten)]
        output: OutputArgs,
    },
    /// Host a depot over a directory or an S3 bucket
    Serve {
        /// Directory to keep everything in, or `s3://bucket/prefix` with the usual AWS_* variables
        #[arg(long)]
        data: PathBuf,
        #[arg(long, default_value = "127.0.0.1:4711")]
        listen: String,
        /// Command that makes written files durable, run before each commit is acknowledged
        #[arg(long)]
        persist_command: Option<String>,
    },
}

#[derive(Debug, Args)]
struct PreviewArgs {
    /// List these sessions, one per line, instead of counting
    #[arg(long, value_enum)]
    list: Option<Listing>,
    /// Look at the index as it is instead of indexing new sessions first
    #[arg(long)]
    no_index: bool,
    #[command(flatten)]
    output: OutputArgs,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum TokenScope {
    Push,
    Read,
    Full,
}

pub(super) fn run(args: SyncArgs) -> Result<()> {
    match args.action {
        SyncCommand::Serve {
            data,
            listen,
            persist_command,
        } => serve::run(&data, &listen, persist_command),
        SyncCommand::Token {
            machine,
            scope,
            days,
            data,
        } => {
            let secret = serve::secret(&data.unwrap_or_default(), false)?;
            let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
            let claims = Claims {
                machine,
                scope: match scope {
                    TokenScope::Push => Scope::Push,
                    TokenScope::Read => Scope::Read,
                    TokenScope::Full => Scope::Full,
                },
                expires_at_ms: days.map(|days| now.saturating_add(days.saturating_mul(86_400_000))),
            };
            println!(
                "{}",
                mint(&secret, &claims).map_err(|error| anyhow!(error))?
            );
            Ok(())
        }
        SyncCommand::Keygen { output } => {
            let private = crate::sync::VaultPrivateKey::generate()?;
            print(
                output,
                vec![serde_json::json!({
                    "private_key": private.encode(),
                    "public_key": private.public_key().encode(),
                    "key_id": private.key_id(),
                })],
            )
        }
        SyncCommand::Push {
            no_index,
            indexed,
            output,
        } => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            // The index may be from before MEMEX_SYNC_URL turned redaction on.
            if no_index && !indexed && config.redaction_is_implied() {
                bail!(
                    "cannot tell whether this index was redacted: leave out --no-index, or set \
                     `[redaction] enabled = true` and run `memex index`"
                );
            }
            let freshness = if no_index {
                Freshness::Background
            } else {
                crate::machine::index_for_push(&paths, &config)?;
                Freshness::Now
            };
            let target = SyncTarget::resolve(&config.sync)?;
            // Only the daemon uses these, but it can only log a mistake.
            crate::sync::schedule::Flush::resolve(&config.sync)?;
            // Neither exchanging edits nor merging may keep new history from being published.
            // The next push tries again.
            let snapshot = crate::sync::is_trusted(&target)
                .then(|| crate::sync::adopt_edits(&paths, &config))
                .and_then(|adopted| {
                    adopted
                        .inspect_err(|error| {
                            eprintln!("could not take over other machines' edits: {error:#}")
                        })
                        .ok()
                });
            let report = crate::sync::push(&paths, &config, freshness)?;
            if let Some(snapshot) = snapshot
                && let Err(error) =
                    crate::sync::fold(&paths, &config, FoldOptions::default(), Some(snapshot))
            {
                eprintln!("could not merge small published indexes: {error:#}");
            }
            print(output, vec![serde_json::to_value(report)?])
        }
        SyncCommand::Preview(PreviewArgs {
            list,
            no_index,
            output,
        }) => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            if !no_index {
                crate::machine::index_for_push(&paths, &config)?;
            }
            print(output, crate::sync::preview(&paths, &config, list)?)
        }
        SyncCommand::Fold {
            min_machines,
            idle_minutes,
            output,
        } => {
            let paths = Paths::new(args.root)?;
            let config = UserConfig::load(&paths)?;
            let idle = std::time::Duration::from_secs(idle_minutes.saturating_mul(60));
            let options = FoldOptions {
                min_machines: min_machines.max(1),
                idle,
            };
            let report = crate::sync::fold(&paths, &config, options, None)?;
            print(output, vec![serde_json::to_value(report)?])
        }
        SyncCommand::Status { output } => {
            let config = UserConfig::load(&Paths::new(args.root)?)?;
            print(output, crate::sync::status(&config.sync)?)
        }
        SyncCommand::Remove { machine } => {
            let config = UserConfig::load(&Paths::new(args.root)?)?;
            DepotClient::new(&SyncTarget::resolve(&config.sync)?).remove(&machine)?;
            eprintln!("removed {machine}");
            Ok(())
        }
    }
}

fn print(output: OutputArgs, rows: Vec<serde_json::Value>) -> Result<()> {
    output
        .resolve(OutputFormat::Jsonl, None, false)?
        .print_values(rows)
}
