//! Background daemon sync worker and optional embedded hub server for `memex daemon`.
//!
//! - When `[sync] serve_listen` is set, `memex daemon` hosts `memex sync serve` directly inside
//!   the same running process (optionally mirroring blobs + manifests to `[sync] serve_mirror`).
//! - When `[sync] url` (or `MEMEX_SYNC_URL`) points to a hub and `auto_push` is enabled, the
//!   daemon periodically pushes incremental byte/record deltas (with a 60s settle window and
//!   zero-write idle short-circuit).
//! - When `[sync] pull_replica = true` (for persistent offline workstations), the same worker
//!   also pulls new `GET /v1/records?since=<seq>` entries into the local index.

use super::cas::{
    DEFAULT_GC_GRACE_MS, compact_cas, load_cas_manifest, needs_cas_compaction, push_to_cas,
    push_to_cloud,
};
use super::client::{HubClient, is_hub_url};
use super::hub::{Hub, RunningHub, spawn_background};
use super::push::{PushOptions, push_to_hub};
use super::replica::pull_replica;
use super::store::RemoteStore;
use crate::config::{Paths, UserConfig};
use anyhow::{Context, Result};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub struct SyncDaemonHandle {
    shutdown: Arc<AtomicBool>,
    sync_thread: Option<std::thread::JoinHandle<()>>,
    _hub: Option<RunningHub>,
}

impl SyncDaemonHandle {
    /// Start optional embedded hub + background sync worker for `paths` based on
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
            let mirror = config
                .sync
                .serve_mirror
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(RemoteStore::open)
                .transpose()?;
            let hub = Hub::open(paths, true, mirror)?;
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

        let sync_url = (config.sync.auto_push() || config.sync.pull_replica())
            .then(|| config.sync.resolved_url())
            .flatten();

        if running_hub.is_none() && sync_url.is_none() {
            return Ok(None);
        }

        let shutdown = Arc::new(AtomicBool::new(false));
        let sync_thread = if let Some(url) = sync_url {
            let paths = paths.clone();
            let flag = Arc::clone(&shutdown);
            let interval = config.sync.push_interval();
            let handle = std::thread::Builder::new()
                .name("memex-daemon-sync".to_string())
                .spawn(move || {
                    run_sync_worker(&paths, &url, interval, &flag);
                })
                .context("spawn daemon sync worker")?;
            Some(handle)
        } else {
            None
        };

        Ok(Some(Self {
            shutdown,
            sync_thread,
            _hub: running_hub,
        }))
    }
}

impl Drop for SyncDaemonHandle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.sync_thread.take() {
            let _ = handle.join();
        }
    }
}

fn run_sync_worker(paths: &Paths, url: &str, interval: Duration, shutdown: &AtomicBool) {
    // Brief startup delay so the daemon's initial index pass can finish first.
    if !sleep_interruptible(Duration::from_secs(5).min(interval), shutdown) {
        return;
    }
    while !shutdown.load(Ordering::Relaxed) {
        if let Err(error) = run_one_cycle(paths, url) {
            eprintln!("daemon sync cycle failed: {error:#}");
        }
        if !sleep_interruptible(interval, shutdown) {
            break;
        }
    }
}

fn run_one_cycle(paths: &Paths, url: &str) -> Result<()> {
    let config = UserConfig::load(paths)?;
    let label = config.sync.resolved_label();
    let ephemeral = config.sync.is_ephemeral();

    if is_hub_url(url) {
        let client = HubClient::new(url, config.sync.resolved_token())?;
        let is_cloud = client.is_cloud_backend().unwrap_or(false);
        if config.sync.auto_push() {
            let options = PushOptions {
                label: label.clone(),
                group: config.sync.resolved_group(),
                ephemeral,
                raw_only: false,
                dry_run: false,
                settle_secs: 60,
            };
            if is_cloud {
                let _ = push_to_cloud(paths, &config, &client, &options)?;
            } else {
                let _ = push_to_hub(paths, &config, &client, &options)?;
            }
        }
        if config.sync.pull_replica() {
            let _ = pull_replica(paths, &client, ephemeral, label.as_deref())?;
        }
    } else {
        let store = RemoteStore::open(url)?;
        if config.sync.auto_push() {
            let options = PushOptions {
                label,
                group: config.sync.resolved_group(),
                ephemeral,
                raw_only: false,
                dry_run: false,
                settle_secs: 60,
            };
            let _ = push_to_cas(paths, &config, &store, &options, true)?;
        }
        if !ephemeral
            && let Some((manifest, _)) = load_cas_manifest(&store)?
            && needs_cas_compaction(&manifest)
        {
            let _ = compact_cas(&store, false, DEFAULT_GC_GRACE_MS);
        }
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
