//! How long to leave a segment alone after a rewrite of it went to waste.
//!
//! A deletion that lands in a segment during its rewrite makes the output unusable. For a large
//! segment that is gigabytes of writes, so the next attempt waits, longer each time.

use super::compaction::MIN_RECLAIM_BYTES;
use super::{HashSet, Path, SegmentId};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

const FILE_NAME: &str = "compaction-backoff.json";
const FIRST_WAIT_SECS: u64 = 60 * 60;
const MAX_WAIT_SECS: u64 = 24 * 60 * 60;

/// Only the holder of the compaction lock changes the file.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct ReclaimBackoff {
    segments: HashMap<SegmentId, Attempts>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Attempts {
    /// Rewrites started since the segment was written, none of them published.
    count: u32,
    retry_at: u64,
}

/// Which segments may be rewritten on their own.
pub(crate) struct ReclaimRule {
    pub min_bytes: u64,
    pub waiting: HashSet<SegmentId>,
}

impl ReclaimBackoff {
    /// A missing or unreadable file means that nothing waits.
    pub(crate) fn load(state_dir: &Path) -> Self {
        std::fs::read(state_dir.join(FILE_NAME))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default()
    }

    pub(crate) fn save(&self, state_dir: &Path) -> Result<()> {
        let path = state_dir.join(FILE_NAME);
        if !self.segments.is_empty() {
            return crate::state::atomic_write(&path, &serde_json::to_vec(self)?)
                .context("record compaction backoff");
        }
        match std::fs::remove_file(&path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                Err(error).context("clear compaction backoff")
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn rule(&self, now: u64) -> ReclaimRule {
        let waiting = self.segments.iter().filter(|(_, attempts)| {
            // A longer wait than any we set means that the clock was moved back.
            attempts.retry_at > now && attempts.retry_at - now <= MAX_WAIT_SECS
        });
        ReclaimRule {
            min_bytes: MIN_RECLAIM_BYTES,
            waiting: waiting.map(|(id, _)| *id).collect(),
        }
    }

    /// Call before a rewrite, so that one that is killed also counts.
    pub(crate) fn start(&mut self, segment: SegmentId, now: u64) {
        let attempts = self.segments.entry(segment).or_default();
        attempts.count = attempts.count.saturating_add(1);
        self.wait_from(segment, now);
    }

    /// Restart the wait of the latest attempt. Call when it fails: the rewrite itself may have
    /// taken longer than the wait that began with it.
    pub(crate) fn wait_from(&mut self, segment: SegmentId, now: u64) {
        if let Some(attempts) = self.segments.get_mut(&segment) {
            let doublings = attempts.count.saturating_sub(1).min(MAX_WAIT_SECS.ilog2());
            attempts.retry_at = now + (FIRST_WAIT_SECS << doublings).min(MAX_WAIT_SECS);
        }
    }

    /// Forget segments that a rewrite or merge has replaced.
    pub(crate) fn keep_only(&mut self, current: &[SegmentId]) {
        self.segments.retain(|id, _| current.contains(id));
    }
}
