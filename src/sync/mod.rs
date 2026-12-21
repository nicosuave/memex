//! Hub-first remote sync (`memex sync serve` + optional S3/`file://` backup mirror).
//!
//! Architecture:
//! - One running `memex sync serve` hub per user/team (or embedded in `memex daemon` via
//!   `[sync] serve_listen`): unified Tantivy index (continuous ingest + tiered compaction),
//!   SQLite WAL catalog + monotonic `record_log`, content-addressed zstd chunk/blob store,
//!   per-sandbox revocable bearer tokens, and optional `--mirror s3://...` backup.
//! - Append-only byte-chunk + incremental record delta pushes (`push.rs`): long-running JSONL
//!   sessions upload only appended bytes and index only new records; mutable SQLite sources use
//!   `db + -wal + -shm` stat caching and online backup snapshots; idle ticks do 0 HTTP and 0 disk
//!   writes.
//! - Two client consumption modes:
//!   1. **Thin/ephemeral sandboxes (default):** 0 bytes downloaded; `memex search`, `sessions`,
//!      `session`, `show`, `context`, `mcp`, `web`, and `tui` natively federate to `"hub"` via
//!      `POST /v1/rpc`.
//!   2. **Persistent offline workstations (`pull_replica = true`):** pull incremental entries from
//!      `GET /v1/records?since=<seq>` into the local index for instant 0ms offline search.

pub mod cas;
pub mod client;
pub mod daemon;
pub mod hub;
pub mod manifest;
pub mod meta;
pub mod push;
pub mod replica;
pub mod restore;
pub mod store;
pub mod tokens;
pub mod vectors;

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use std::io::Read;
use std::time::{SystemTime, UNIX_EPOCH};

/// Maximum decompressed payload accepted by sync zstd decoders unless a tighter per-artifact cap applies.
pub const MAX_SYNC_ZSTD_RAW_BYTES: usize = 256 * 1024 * 1024;

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Stream-decompress zstd bytes with a strict output byte ceiling to prevent decompression bombs.
pub fn decode_zstd_bounded(compressed: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    let decoder = zstd::stream::read::Decoder::new(compressed).context("open zstd decoder")?;
    let limit = max_bytes.saturating_add(1) as u64;
    let mut out = Vec::new();
    decoder
        .take(limit)
        .read_to_end(&mut out)
        .context("decompress zstd stream")?;
    if out.len() > max_bytes {
        bail!("decompressed zstd payload exceeded {max_bytes}-byte limit");
    }
    Ok(out)
}
