//! A depot stores each machine's immutable index segments and says which ones are current.
//!
//! It never opens an index. Machines build segments and searchers read them with range requests,
//! so the same few operations run unchanged over a directory, a Modal Volume, or R2.

mod model;
mod service;
mod token;

pub use model::{
    Blob, FOLDS, FileSpan, Fold, FoldedOrigin, Head, Origin, PART_BYTES, RETIRED_GRACE_MS, Retired,
    Snapshot, blob_name, part_count, part_len,
};
pub use service::{Depot, Method, Reply, Request};
pub use token::{Claims, Scope, mint, peek, verify};

use std::fmt::Display;
use std::ops::Range;

/// What a host must provide. Objects are never overwritten, which is what makes every commit
/// atomic without a database, lock, or lease.
///
/// Hosts differ in whether futures are `Send` (Workers are single-threaded), so the service is
/// generic and never spawns.
#[allow(async_fn_in_trait)]
pub trait Store {
    type Error: Display;

    /// Read an object, or the part of it in `range`. `None` when it does not exist.
    async fn get(
        &self,
        key: &str,
        range: Option<Range<u64>>,
    ) -> Result<Option<Vec<u8>>, Self::Error>;

    /// Create an object. `false`, leaving the existing object alone, when the key is taken.
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<bool, Self::Error>;

    /// Every key starting with `prefix`, with its size, in key order.
    async fn list(&self, prefix: &str) -> Result<Vec<(String, u64)>, Self::Error>;

    async fn delete(&self, key: &str) -> Result<(), Self::Error>;

    /// Return once everything created so far survives losing this process.
    async fn persist(&self) -> Result<(), Self::Error>;
}
