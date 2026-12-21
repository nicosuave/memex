//! Background daemon sync worker and optional embedded hub server for `memex daemon`.
//!
//! When `[sync] url` (or `MEMEX_SYNC_URL`) is configured and `auto_push` is enabled, the
//! daemon periodically runs incremental stat-cached pushes in a background thread without
//! blocking indexing. When `[sync] serve_listen` is set, the daemon also hosts the sync hub
//! directly inside the same running process.

use super::client::{HubClient, is_hub_url};
use super::hub::{Hub, RunningHub, spawn_background};
use super::push::{PushOptions, push, push_to_hub};
use super::store::RemoteStore;
use crate::config::{Paths, UserConfig};
use anyhow::{Context, Result};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub struct SyncDaemonHandle {
    shutdown: Arc<AtomicBool>,
    push_thread: Option<std::thread::JoinHandle<()>>,
    _hub: Option<RunningHub>,
}

impl SyncDaemonHandle {
    /// Start optional embedded hub + background auto-push worker for `paths` based on
    /// `config.toml` / env vars. Returns `None` when neither is configured.
    pub fn start(paths: &Paths) -> Result<Option<Self>> {
        let config = UserConfig::load(paths)?;

        let running_hub = if let Some(listen_raw) = config
            .sync
            .serve_listen
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let addr: SocketAddr = listen_raw
                .parse()
                .with_context(|| format!("invalid [sync] serve_listen address {listen_raw:?}"))?;
            let hub = Hub::open(paths, true, None)?;
            if let Some(created) = hub.ensure_bootstrap_token()? {
                eprintln!(
                    "daemon: bootstrapped sync hub admin token ({}): export MEMEX_SYNC_TOKEN={}",
                    created.record.id, created.secret
                );
            }
            let running = spawn_background(hub, addr)?;
            eprintln!("daemon: sync hub listening on http://{addr}");
            Some(running)
        } else {
            None
        };

        let auto_push_url = config
            .sync
            .auto_push()
            .then(|| config.sync.resolved_url())
            .flatten();

        if running_hub.is_none() && auto_push_url.is_none() {
            return Ok(None);
        }

        let shutdown = Arc::new(AtomicBool::new(false));
        let push_thread = if let Some(url) = auto_push_url {
            let paths = paths.clone();
            let flag = Arc::clone(&shutdown);
            let interval = config.sync.push_interval();
            let handle = std::thread::Builder::new()
                .name("memex-daemon-sync".to_string())
                .spawn(move || {
                    run_push_worker(&paths, &url, interval, &flag);
                })
                .context("spawn daemon sync push worker")?;
            Some(handle)
        } else {
            None
        };

        Ok(Some(Self {
            shutdown,
            push_thread,
            _hub: running_hub,
        }))
    }
}

impl Drop for SyncDaemonHandle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.push_thread.take() {
            let _ = handle.join();
        }
    }
}

fn run_push_worker(paths: &Paths, url: &str, interval: Duration, shutdown: &AtomicBool) {
    // Brief startup delay so the daemon's initial index pass can finish first.
    if !sleep_interruptible(Duration::from_secs(5).min(interval), shutdown) {
        return;
    }
    while !shutdown.load(Ordering::Relaxed) {
        if let Err(error) = run_one_push(paths, url) {
            eprintln!("daemon sync push failed: {error:#}");
        }
        if !sleep_interruptible(interval, shutdown) {
            break;
        }
    }
}

fn run_one_push(paths: &Paths, url: &str) -> Result<()> {
    let config = UserConfig::load(paths)?;
    let options = PushOptions {
        label: config.sync.resolved_label(),
        group: config.sync.resolved_group(),
        ephemeral: config.sync.is_ephemeral(),
        publish_index: config.sync.publish_index(),
        raw_only: false,
        dry_run: false,
        settle_secs: 60,
    };
    if is_hub_url(url) {
        let client = HubClient::new(url, config.sync.resolved_token())?;
        let _ = push_to_hub(paths, &config, &client, &options)?;
    } else {
        let store = RemoteStore::open(url)?;
        let _ = push(paths, &config, &store, &options)?;
    }
    Ok(())
}

fn sleep_interruptible(duration: Duration, shutdown: &AtomicBool) -> bool {
    let started = Instant::now();
    while !shutdown.load(Ordering::Relaxed) && started.elapsed() < duration {
        let remaining = duration.saturating_sub(started.elapsed());
        std::thread::sleep(remaining.min(Duration::from_millis(250)));
    }
    !shutdown.load(Ordering::Relaxed)
}
