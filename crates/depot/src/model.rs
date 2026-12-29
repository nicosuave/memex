use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Blobs are stored in parts of this size, so uploads resume and every host's request limit
/// and memory (128 MB for a Worker) is respected. Part N holds bytes N*PART_BYTES onwards.
pub const PART_BYTES: u64 = 8 * 1024 * 1024;

pub fn part_count(bytes: u64) -> u64 {
    bytes.div_ceil(PART_BYTES)
}

pub fn part_len(bytes: u64, part: u64) -> u64 {
    bytes.saturating_sub(part * PART_BYTES).min(PART_BYTES)
}

/// Name a blob that `generation` of its machine's head will be the first to use.
///
/// Only that head may start using it, and later ones only keep what their predecessor used. Once
/// that generation exists, a blob its newest head does not use can therefore never be used
/// again, however old the information of whoever deletes it is. See "Cleanup" in docs/sync-internals.md.
pub fn blob_name(generation: u64, contents: &str) -> String {
    format!("{generation}-{contents}")
}

/// The generation in a blob's name. Names without one belong to no future head.
pub(crate) fn generation_of(blob: &str) -> u64 {
    blob.split_once('-')
        .and_then(|(generation, _)| generation.parse().ok())
        .unwrap_or(0)
}

/// How long an unused blob outlives the head that dropped it, for searches still reading it.
pub const RETIRED_GRACE_MS: u64 = 60 * 60 * 1000;

/// The one head that belongs to no machine. It holds [`Fold`]s, and only a token that may read
/// everything can write it, because it decides what searches see of other machines.
pub const FOLDS: &str = "folds";

/// One machine's complete current index. Publishing a head replaces the previous one whole.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Head {
    pub machine: String,
    /// One more than the head this replaces. Never starts over, even after the machine was
    /// removed or folded.
    pub generation: u64,
    /// Tantivy's `meta.json`, opaque to the depot. Omitted when `manifest` is set.
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub meta: serde_json::Value,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub files: BTreeMap<String, FileSpan>,
    pub blobs: BTreeMap<String, Blob>,
    /// Published alongside the index: session lists, edits, usage and vectors, named by kind.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub data: BTreeMap<String, FileSpan>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub folds: Vec<Fold>,
    /// Encrypted manifest carrying `meta`, `files`, `data`, `folds`, and per-blob keys.
    /// Opaque to the depot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest: Option<String>,
    /// Minimal fold-origin markers used by the depot to close folded heads and drop removal
    /// markers when `folds` are stored inside `manifest`. Only set on the shared `folds` head.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub folded_origins: Vec<FoldedOrigin>,
    /// Published with a `full` token, so what it says about other machines' sessions counts.
    /// Set by the depot.
    #[serde(default)]
    pub trusted: bool,
    /// Blobs this machine stopped using, kept briefly for searches that already started.
    /// Maintained by the depot.
    #[serde(default)]
    pub retired: Vec<Retired>,
    #[serde(default)]
    pub committed_at_ms: u64,
}

/// Minimal origin triple visible to the depot when `FOLDS` uses an encrypted manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoldedOrigin {
    pub machine: String,
    pub generation: u64,
    pub committed_at_ms: u64,
}

/// The indexes of many small machines merged into one segment, replacing their heads.
///
/// A machine that publishes again gets a new head, which always wins over what is folded here.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Fold {
    pub meta: serde_json::Value,
    pub files: BTreeMap<String, FileSpan>,
    /// The machines' `data`, packed together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive: Option<FileSpan>,
    /// Whose records these are, in document order.
    pub origins: Vec<Origin>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Origin {
    pub machine: String,
    /// The head these records came from.
    pub generation: u64,
    pub committed_at_ms: u64,
    #[serde(default)]
    pub trusted: bool,
    pub docs: u64,
}

/// Where an index file lives inside a blob.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FileSpan {
    pub blob: String,
    pub offset: u64,
    pub bytes: u64,
    /// Ranges every search reads, worth keeping on the searcher's disk.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hot: Vec<(u64, u64)>,
    /// Set for files whose name does not identify their contents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Blob {
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Retired {
    /// Set when the blob belongs to another machine, whose head was folded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    pub blob: String,
    pub bytes: u64,
    pub at_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Snapshot {
    pub heads: Vec<Head>,
    /// When each removed machine was removed. Folded records older than that are gone.
    #[serde(default)]
    pub removed: BTreeMap<String, u64>,
}

/// Machine and blob names become path components on some hosts.
pub(crate) fn valid_name(name: &str) -> bool {
    (1..=128).contains(&name.len())
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}
