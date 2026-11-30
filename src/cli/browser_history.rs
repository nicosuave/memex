use super::*;

#[derive(Subcommand)]
pub(super) enum BrowserHistoryCommand {
    /// Register Memex's Chrome extension and native host (does not sign in or sync)
    Setup {
        #[arg(long)]
        root: Option<PathBuf>,
    },
    /// Chrome native messaging entry point
    #[command(hide = true)]
    Host {
        #[arg(long)]
        root: Option<PathBuf>,
        /// Chrome supplies the extension origin when starting its native host
        origin: String,
    },
}

fn index_browser_history(paths: &Paths) -> Result<()> {
    let cli = Cli::try_parse_from([
        "memex",
        "index",
        "--only-source",
        "chatgpt",
        "--only-source",
        "claude-ai",
        "--no-embeddings",
    ])?;
    let Some(Commands::Index { mut index, .. }) = cli.command else {
        unreachable!()
    };
    index.root = Some(paths.root.clone());
    let config = UserConfig::load(paths)?;
    let options = build_ingest_options(&index, &config)?;
    paths.ensure_dirs()?;
    let lease = IngestLease::acquire(paths, "browser history index", INGEST_LEASE_TIMEOUT)?;
    let index = SearchIndex::open_or_create_for_ingest(&paths.index)?;
    let report = ingest_all(paths, &index, &options, &lease)?;
    anyhow::ensure!(
        report.failed_files.is_empty() && report.files_deferred == 0,
        "browser history saved, but some snapshots could not be indexed; retry after correcting the failing snapshot"
    );
    Ok(())
}

pub(super) fn run(command: BrowserHistoryCommand) -> Result<()> {
    match command {
        BrowserHistoryCommand::Setup { root } => {
            let paths = Paths::new(root)?;
            let extension = crate::browser_history::setup(&paths)?;
            println!("Chrome extension prepared at {}", extension.display());
            println!(
                "In Google Chrome, open chrome://extensions, enable Developer mode, and Load unpacked that directory. Use the Memex extension to sync the profile's existing ChatGPT or Claude.ai session. No sign-in is performed by Memex."
            );
            Ok(())
        }
        BrowserHistoryCommand::Host { root, origin } => {
            let paths = Paths::new(root)?;
            crate::browser_history::native_host(&paths, &origin, || index_browser_history(&paths))
        }
    }
}
