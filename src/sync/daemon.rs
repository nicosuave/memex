//! Background daemon sync worker and optional embedded hub server for `memex daemon`.
//!
//! - When `[sync] serve_listen` is set, `memex daemon` hosts `memex sync serve` directly inside
//!   the same running process (optionally mirroring blobs + manifests to `[sync] serve_mirror`).
//! - When `[sync] url` (or `MEMEX_SYNC_URL`) points to a hub and `auto_push` is enabled, the
//!   daemon periodically pushes incremental byte/record deltas (with a 60s settle window and
//!   zero-write idle short-circuit).
//! - When `[sync] pull_replica = true` (for persistent offline workstations), the same worker
//!   also pulls new `GET /v1/records?since=<seq>` entries into the local index.

use super::cas::push_to_cloud;
use super::client::{HubClient, is_hub_url};
use super::hub::{Hub, RunningHub, spawn_background};
use super::push::{PushOptions, push_to_hub};
use super::replica::pull_replica_with_identity;
use super::store::RemoteStore;
use crate::config::{Paths, UserConfig};
use crate::machine_identity::MachineIdentity;
use anyhow::{Context, Result, bail};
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
        let sync_thread = if sync_url.is_some() {
            let paths = paths.clone();
            let flag = Arc::clone(&shutdown);
            let interval = config.sync.push_interval();
            let handle = std::thread::Builder::new()
                .name("memex-daemon-sync".to_string())
                .spawn(move || {
                    run_sync_worker(&paths, interval, &flag);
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

fn run_sync_worker(paths: &Paths, interval: Duration, shutdown: &AtomicBool) {
    // Brief startup delay so the daemon's initial index pass can finish first.
    if !sleep_interruptible(Duration::from_secs(5).min(interval), shutdown) {
        return;
    }
    // Pin one ephemeral UUID for the lifetime of this daemon process so ephemeral mode does not
    // mint a new machine_id on every tick, while still honoring label updates on config reload!
    let mut ephemeral_uuid: Option<String> = None;
    while !shutdown.load(Ordering::Relaxed) {
        if let Err(error) = run_one_cycle(paths, &mut ephemeral_uuid) {
            eprintln!("daemon sync cycle failed: {error:#}");
        }
        if !sleep_interruptible(interval, shutdown) {
            break;
        }
    }
}

fn run_one_cycle(paths: &Paths, ephemeral_uuid: &mut Option<String>) -> Result<()> {
    let config = UserConfig::load(paths)?;
    let Some(url) = config.sync.resolved_url() else {
        return Ok(());
    };
    if !is_hub_url(&url) {
        bail!(
            "unsupported sync URL {url:?}; daemon sync requires an http:// or https:// Cloudflare DO+R2 worker or `memex sync serve` hub"
        );
    }
    let label = config.sync.resolved_label();
    let ephemeral = config.sync.is_ephemeral();
    let identity_override = if ephemeral {
        let mut resolved = MachineIdentity::resolve(paths, true, label.as_deref())?;
        resolved.uuid = ephemeral_uuid.get_or_insert(resolved.uuid).clone();
        Some(resolved)
    } else {
        None
    };

    let client = HubClient::new(&url, config.sync.resolved_token())?;
    let mut first_err: Option<anyhow::Error> = None;
    if config.sync.auto_push() {
        let options = PushOptions {
            label: label.clone(),
            group: config.sync.resolved_group(),
            ephemeral,
            raw_only: false,
            dry_run: false,
            settle_secs: 60,
            skip_fingerprint_advance: false,
            identity_override: identity_override.clone(),
        };
        let push_res = match client
            .is_cloud_backend()
            .context("detect sync backend via GET /v1/health")
        {
            Ok(true) => push_to_cloud(paths, &config, &client, &options),
            Ok(false) => push_to_hub(paths, &config, &client, &options),
            Err(err) => Err(err),
        };
        if let Err(err) = push_res {
            first_err = Some(err);
        }
    }
    // Always attempt pull_replica even if push failed so a transient push error never starves pulls!
    if config.sync.pull_replica()
        && let Err(err) = pull_replica_with_identity(
            paths,
            &client,
            ephemeral,
            label.as_deref(),
            identity_override.as_ref(),
        )
        && first_err.is_none()
    {
        first_err = Some(err);
    }

    if let Some(err) = first_err {
        return Err(err);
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
