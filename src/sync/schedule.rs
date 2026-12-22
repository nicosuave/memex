//! Publishes from the daemon every few minutes, in a child process so that a slow upload never
//! delays indexing.

use super::SyncTarget;
use crate::config::{Paths, UserConfig};
use anyhow::Result;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const DEFAULT_MINUTES: u64 = 5;
/// How often to look whether syncing was turned on.
const CHECK_INTERVAL: Duration = Duration::from_secs(30);

pub struct SyncScheduler {
    root: Option<PathBuf>,
    child: Option<Child>,
    next: Instant,
    /// Already logged, so that it is not repeated at every check.
    problem: Option<String>,
}

/// How long to wait between automatic pushes, or `None` when this machine should make none.
/// Fails when it was set up to push but cannot.
fn interval(config: &UserConfig) -> Result<Option<Duration>> {
    let sync = &config.sync;
    if !sync.auto.unwrap_or(true) || !SyncTarget::is_configured(sync) {
        return Ok(None);
    }
    let target = SyncTarget::resolve(sync)?;
    let may_push = memex_depot::peek(&target.token).is_none_or(|claims| claims.scope.can_push());
    if !may_push {
        return Ok(None);
    }
    super::check_redaction(config)?;
    let minutes = sync.every_minutes.unwrap_or(DEFAULT_MINUTES).max(1);
    Ok(Some(Duration::from_secs(minutes * 60)))
}

impl SyncScheduler {
    pub fn new(root: Option<PathBuf>) -> Self {
        Self {
            root,
            child: None,
            next: Instant::now(),
            problem: None,
        }
    }

    /// One cheap step of the daemon loop. Failures are logged and never fail indexing.
    pub fn service(&mut self, paths: &Paths) {
        if let Some(child) = self.child.as_mut() {
            match child.try_wait() {
                Ok(None) => return,
                Ok(Some(status)) if status.success() => {}
                Ok(Some(status)) => eprintln!("sync: scheduled push failed ({status})"),
                Err(error) => eprintln!("sync: cannot poll scheduled push: {error}"),
            }
            self.child = None;
        }
        if Instant::now() < self.next {
            return;
        }
        self.next = Instant::now() + CHECK_INTERVAL;
        let Ok(config) = UserConfig::load(paths) else {
            return;
        };
        let interval = match interval(&config) {
            Ok(Some(interval)) => interval,
            Ok(None) => return,
            Err(error) => {
                let problem = format!("{error:#}");
                if self.problem.as_ref() != Some(&problem) {
                    eprintln!("sync: not publishing automatically: {problem}");
                    self.problem = Some(problem);
                }
                return;
            }
        };
        self.next = Instant::now() + interval;
        let mut command = match std::env::current_exe() {
            Ok(executable) => Command::new(executable),
            Err(error) => return eprintln!("sync: cannot locate memex executable: {error}"),
        };
        // The daemon has just indexed, so the push only publishes.
        command.args(["--no-update-check", "sync", "push", "--no-index"]);
        if let Some(root) = &self.root {
            command.arg("--root").arg(root);
        }
        match command.stdin(Stdio::null()).stdout(Stdio::null()).spawn() {
            Ok(child) => self.child = Some(child),
            Err(error) => eprintln!("sync: cannot start scheduled push: {error}"),
        }
    }

    pub fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            // Interrupting an upload is safe: nothing is published until its last request.
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for SyncScheduler {
    fn drop(&mut self) {
        self.stop();
    }
}
