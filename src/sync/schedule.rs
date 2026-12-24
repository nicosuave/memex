//! Publishes from the daemon, in a child process so that a slow upload never delays indexing.

use super::SyncTarget;
use crate::config::{Paths, SyncConfig, UserConfig};
use crate::index::SearchIndex;
use anyhow::{Context, Result, bail};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const DEFAULT_INTERVAL: Duration = Duration::from_secs(5 * 60);
/// How often to look whether an upload is due.
const CHECK_INTERVAL: Duration = Duration::from_secs(10);
/// How long after a failed upload to try again. Doubles each time, up to the usual interval.
const RETRY_DELAY: Duration = Duration::from_secs(30);
/// Service managers kill a daemon that takes much longer to stop.
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(10);
/// How long indexing may take before the last upload, out of [`SHUTDOWN_LIMIT`].
const SHUTDOWN_INDEX_LIMIT: Duration = Duration::from_secs(5);

/// When to upload: whichever of these comes first.
#[derive(Debug, Clone, PartialEq)]
pub struct Flush {
    interval: Duration,
    size: Option<u64>,
    idle: Option<Duration>,
    on_shutdown: bool,
}

impl Flush {
    pub fn resolve(config: &SyncConfig) -> Result<Self> {
        let duration = |key: &str, value: &Option<String>| -> Result<Option<Duration>> {
            let Some(value) = value else { return Ok(None) };
            let units = [("s", 1), ("m", 60), ("h", 60 * 60), ("d", 24 * 60 * 60)];
            let seconds = quantity(value, &units)
                .with_context(|| format!("`[sync] {key}` must look like \"30s\" or \"5m\""))?;
            let duration = Duration::from_secs(seconds);
            if duration < CHECK_INTERVAL {
                bail!("`[sync] {key}` must be at least {CHECK_INTERVAL:?}");
            }
            Ok(Some(duration))
        };
        let units = [("KB", 1_000), ("MB", 1_000_000), ("GB", 1_000_000_000)];
        let size = config.flush_size.as_ref().map(|value| {
            quantity(value, &units).context("`[sync] flush_size` must look like \"16MB\"")
        });
        Ok(Self {
            interval: duration("flush_interval", &config.flush_interval)?
                .unwrap_or(DEFAULT_INTERVAL),
            size: size.transpose()?,
            idle: duration("flush_idle", &config.flush_idle)?,
            on_shutdown: config.flush_on_shutdown.unwrap_or(false),
        })
    }

    fn watches_index(&self) -> bool {
        self.size.is_some() || self.idle.is_some()
    }
}

/// A positive whole number followed by one of `units`.
fn quantity(value: &str, units: &[(&str, u64)]) -> Option<u64> {
    let value = value.trim();
    let digits = value.len() - value.trim_start_matches(|c: char| c.is_ascii_digit()).len();
    let (number, unit) = value.split_at(digits);
    let (_, factor) = units
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(unit.trim()))?;
    let number: u64 = number.parse().ok()?;
    number.checked_mul(*factor).filter(|total| *total > 0)
}

/// Index files and their sizes.
type Files = Vec<(String, u64)>;

/// What has been indexed but not uploaded.
#[derive(Debug, Default)]
struct Backlog {
    /// When the last successful upload started, and the index at that time.
    uploaded: Option<(Instant, Files)>,
    /// The same for the upload under way.
    uploading: Option<(Instant, Files)>,
    /// How many uploads have failed since one succeeded, and when the last did.
    failed: Option<(u32, Instant)>,
    files: Files,
    changed_at: Option<Instant>,
}

impl Backlog {
    fn observe(&mut self, files: Files, now: Instant) {
        if files != self.files {
            self.files = files;
            self.changed_at = Some(now);
        }
    }

    fn started_upload(&mut self, now: Instant) {
        self.uploading = Some((now, self.files.clone()));
    }

    fn finished_upload(&mut self, succeeded: bool, now: Instant) {
        let upload = self.uploading.take();
        if succeeded {
            self.uploaded = upload;
            self.failed = None;
        } else {
            let failures = self.failed.map_or(0, |(failures, _)| failures);
            self.failed = Some((failures.saturating_add(1), now));
        }
    }

    fn is_pending(&self) -> bool {
        self.uploaded
            .as_ref()
            .is_none_or(|(_, files)| *files != self.files)
    }

    fn is_due(&self, flush: &Flush, now: Instant) -> bool {
        // Whatever made the failed upload due still does.
        if let Some((failures, at)) = self.failed {
            let delay = RETRY_DELAY.saturating_mul(2u32.saturating_pow(failures - 1));
            return now.duration_since(at) >= delay.min(flush.interval);
        }
        let Some((at, uploaded)) = &self.uploaded else {
            return true;
        };
        if now.duration_since(*at) >= flush.interval {
            return true;
        }
        let bytes = |files: &Files| files.iter().map(|(_, bytes)| bytes).sum::<u64>();
        // Growth rather than new files: compaction rewrites old records into new files.
        let grown = bytes(&self.files).saturating_sub(bytes(uploaded));
        let quiet = self.changed_at.map(|changed| now.duration_since(changed));
        self.is_pending()
            && (flush.size.is_some_and(|size| grown >= size)
                || flush.idle.is_some_and(|idle| quiet >= Some(idle)))
    }
}

pub struct SyncScheduler {
    root: Option<PathBuf>,
    child: Option<Child>,
    next_check: Instant,
    backlog: Backlog,
    /// Already logged, so that it is not repeated at every check.
    problem: Option<String>,
}

/// When to upload, or `None` when this machine should not do so by itself.
/// Fails when it was set up to push but cannot.
fn automatic(config: &UserConfig) -> Result<Option<Flush>> {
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
    super::exclude::Rules::read(sync)?;
    Flush::resolve(sync).map(Some)
}

impl SyncScheduler {
    pub fn new(root: Option<PathBuf>) -> Self {
        Self {
            root,
            child: None,
            next_check: Instant::now(),
            backlog: Backlog::default(),
            problem: None,
        }
    }

    /// One cheap step of the daemon loop. Failures are logged and never fail indexing.
    pub fn service(&mut self, paths: &Paths) {
        if self.is_uploading() || Instant::now() < self.next_check {
            return;
        }
        self.next_check = Instant::now() + CHECK_INTERVAL;
        if let Some(flush) = self.flush(paths)
            && self.backlog.is_due(&flush, Instant::now())
        {
            self.upload();
        }
    }

    /// Upload what is left if that is wanted, then stop. `index` adds what was said since the
    /// daemon last looked.
    pub fn shut_down(
        &mut self,
        paths: &Paths,
        index: impl FnOnce() -> Result<()> + Send + 'static,
    ) {
        let deadline = Instant::now() + SHUTDOWN_LIMIT;
        if self.flush(paths).is_some_and(|flush| flush.on_shutdown) {
            index_within(SHUTDOWN_INDEX_LIMIT, index);
            self.wait_for_upload(deadline);
            // Always, because tags and the like change without the index. An upload with
            // nothing new writes nothing.
            if self.child.is_none() {
                self.upload();
                self.wait_for_upload(deadline);
            }
        }
        self.stop();
    }

    fn wait_for_upload(&mut self, deadline: Instant) {
        while self.is_uploading() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn is_uploading(&mut self) -> bool {
        let Some(child) = self.child.as_mut() else {
            return false;
        };
        let succeeded = match child.try_wait() {
            Ok(None) => return true,
            Ok(Some(status)) => {
                if !status.success() {
                    eprintln!("sync: scheduled push failed ({status})");
                }
                status.success()
            }
            Err(error) => {
                eprintln!("sync: cannot poll scheduled push: {error}");
                false
            }
        };
        self.child = None;
        self.backlog.finished_upload(succeeded, Instant::now());
        false
    }

    /// The current settings, after looking at the index if they depend on it.
    fn flush(&mut self, paths: &Paths) -> Option<Flush> {
        let config = UserConfig::load(paths).ok()?;
        let flush = automatic(&config).unwrap_or_else(|error| {
            let problem = format!("{error:#}");
            if self.problem.as_ref() != Some(&problem) {
                eprintln!("sync: not publishing automatically: {problem}");
                self.problem = Some(problem);
            }
            None
        })?;
        if flush.watches_index()
            && let Ok(files) = SearchIndex::published_sizes(&paths.index)
        {
            self.backlog.observe(files, Instant::now());
        }
        Some(flush)
    }

    fn upload(&mut self) {
        self.backlog.started_upload(Instant::now());
        match self.start_push() {
            Ok(child) => self.child = Some(child),
            Err(error) => {
                eprintln!("sync: cannot start scheduled push: {error}");
                self.backlog.finished_upload(false, Instant::now());
            }
        }
    }

    fn start_push(&self) -> std::io::Result<Child> {
        let mut command = Command::new(std::env::current_exe()?);
        // The daemon has just indexed, so the push only publishes.
        command.args([
            "--no-update-check",
            "sync",
            "push",
            "--no-index",
            "--indexed",
        ]);
        if let Some(root) = &self.root {
            command.arg("--root").arg(root);
        }
        command.stdin(Stdio::null()).stdout(Stdio::null()).spawn()
    }

    pub fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            // Interrupting an upload is safe: nothing is published until its last request.
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Whatever goes wrong here, what is already indexed can still be uploaded.
fn index_within(limit: Duration, index: impl FnOnce() -> Result<()> + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    // If it takes too long, it ends with the process. Interrupting it is safe: the next start
    // repeats what was not finished.
    std::thread::spawn(move || {
        let _ = done.send(index());
    });
    match finished.recv_timeout(limit) {
        Ok(Ok(())) => {}
        Ok(Err(error)) => eprintln!("sync: cannot index before the last upload: {error:#}"),
        Err(_) => eprintln!("sync: not everything was indexed before the last upload"),
    }
}

impl Drop for SyncScheduler {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flush(interval: &str, size: Option<&str>, idle: Option<&str>) -> Result<Flush> {
        Flush::resolve(&SyncConfig {
            flush_interval: Some(interval.into()),
            flush_size: size.map(Into::into),
            flush_idle: idle.map(Into::into),
            ..SyncConfig::default()
        })
    }

    #[test]
    fn settings_are_read_with_their_units() {
        let read = flush("2h", Some("16 mb"), Some("90s")).unwrap();
        assert_eq!(read.interval, Duration::from_secs(2 * 60 * 60));
        assert_eq!(read.size, Some(16_000_000));
        assert_eq!(read.idle, Some(Duration::from_secs(90)));
        let defaults = Flush::resolve(&SyncConfig::default()).unwrap();
        assert_eq!(defaults.interval, DEFAULT_INTERVAL);
        assert!(!defaults.watches_index());
        for wrong in ["", "5", "m", "0m", "1s", "-5m", "5 parsecs", "5é"] {
            let error = flush(wrong, None, None).unwrap_err().to_string();
            assert!(error.contains("flush_interval"), "{wrong}: {error}");
        }
        assert!(flush("5m", Some("16m"), None).is_err());
    }

    #[test]
    fn indexing_that_fails_or_hangs_does_not_hold_up_the_last_upload() {
        let started = Instant::now();
        index_within(Duration::from_secs(60), || bail!("no space left"));
        index_within(Duration::from_secs(60), || panic!("a broken transcript"));
        index_within(Duration::from_millis(50), || {
            std::thread::sleep(Duration::from_secs(60));
            Ok(())
        });
        assert!(started.elapsed() < Duration::from_secs(30));
    }

    #[test]
    fn whichever_limit_is_reached_first_causes_an_upload() {
        let start = Instant::now();
        let after = |seconds| start + Duration::from_secs(seconds);
        let files = |sizes: &[u64]| -> Files {
            let named = sizes.iter().map(|bytes| (format!("{bytes}.store"), *bytes));
            named.collect()
        };
        let all = flush("1h", Some("1KB"), Some("1m")).unwrap();
        let timed = flush("1h", None, None).unwrap();

        let mut backlog = Backlog::default();
        backlog.observe(files(&[5000]), start);
        assert!(backlog.is_due(&timed, start), "at startup");
        backlog.started_upload(start);
        backlog.finished_upload(true, after(5));
        assert!(!backlog.is_due(&all, after(600)), "nothing is new");
        assert!(backlog.is_due(&all, after(3600)), "interval");

        backlog.observe(files(&[5000, 400]), after(700));
        assert!(!backlog.is_due(&all, after(759)));
        assert!(backlog.is_due(&all, after(760)), "idle");
        backlog.observe(files(&[5000, 400, 500]), after(750));
        assert!(!backlog.is_due(&all, after(760)), "still busy");
        backlog.observe(files(&[5000, 400, 601]), after(765));
        assert!(backlog.is_due(&all, after(765)), "size");
        assert!(!backlog.is_due(&timed, after(765)));

        backlog.started_upload(after(765));
        backlog.finished_upload(true, after(766));
        backlog.observe(files(&[5900]), after(770));
        assert!(!backlog.is_due(&all, after(770)), "compaction adds nothing");
    }

    #[test]
    fn a_failed_upload_is_repeated_soon_but_less_and_less_often() {
        let start = Instant::now();
        let after = |seconds| start + Duration::from_secs(seconds);
        let files = |bytes: u64| vec![("a.store".to_string(), bytes)];
        let hourly = flush("1h", None, Some("1m")).unwrap();

        let mut backlog = Backlog::default();
        backlog.observe(files(1), start);
        backlog.started_upload(start);
        backlog.finished_upload(true, start);
        backlog.observe(files(2), after(100));
        assert!(backlog.is_due(&hourly, after(160)), "idle");
        let mut now = 160;
        for delay in [30, 60, 120, 240, 480, 960, 1920, 3600, 3600] {
            backlog.started_upload(after(now));
            backlog.finished_upload(false, after(now));
            assert!(!backlog.is_due(&hourly, after(now + delay - 1)), "{delay}");
            assert!(backlog.is_due(&hourly, after(now + delay)), "{delay}");
            now += delay;
        }
        // Failing changed nothing about what still has to be uploaded.
        assert!(backlog.is_pending());
        backlog.started_upload(after(now));
        backlog.finished_upload(true, after(now + 1));
        assert!(!backlog.is_pending());
        assert!(!backlog.is_due(&hourly, after(now + 3599)));
        assert!(backlog.is_due(&hourly, after(now + 3600)), "interval");
    }
}
