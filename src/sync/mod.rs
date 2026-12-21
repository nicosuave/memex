//! Remote object-store sync (`s3://bucket/prefix` or `file:///path`) for durable raw session
//! archives, instant cross-sandbox search, and session pull/restore.
//!
//! # Layout
//!
//! Every machine writes exclusively under its own prefix (`machines/<machine-id>/`), so
//! hundreds of sandboxes can push concurrently with zero lock contention and per-sandbox
//! IAM/R2 write credentials can be scoped to one prefix and revoked independently.
//!
//! ```text
//! machines/<machine-id>/manifest.json                 machine metadata, session catalog, index pointer
//! machines/<machine-id>/blobs/<sha256>.zst            zstd-compressed raw session files
//! machines/<machine-id>/index/files/<sha256>          immutable Tantivy segment files
//! machines/<machine-id>/index/hotcache/<sha256>.zst   single-GET zstd bundle of small index files
//! ```

pub mod client;
pub mod daemon;
pub mod hub;
pub mod manifest;
pub mod prune;
pub mod push;
pub mod remote_dir;
pub mod restore;
pub mod search;
pub mod store;
pub mod tokens;

use crate::config::Paths;
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

/// Local cache directories under `<root>/sync/`.
#[derive(Debug, Clone)]
pub struct SyncCachePaths {
    pub root: PathBuf,
    pub manifests: PathBuf,
    pub files: PathBuf,
    pub hotcache: PathBuf,
    pub pages: PathBuf,
}

impl SyncCachePaths {
    pub fn new(paths: &Paths) -> Self {
        let root = paths.root.join("sync").join("cache");
        Self {
            manifests: root.join("manifests"),
            files: root.join("files"),
            hotcache: root.join("hotcache"),
            pages: root.join("pages"),
            root,
        }
    }

    pub fn ensure_dirs(&self) -> anyhow::Result<()> {
        std::fs::create_dir_all(&self.manifests)?;
        std::fs::create_dir_all(&self.files)?;
        std::fs::create_dir_all(&self.hotcache)?;
        std::fs::create_dir_all(&self.pages)?;
        Ok(())
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
