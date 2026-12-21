//! Self-describing per-machine manifest format stored at `machines/<machine-id>/manifest.json`.
//!
//! Each manifest carries:
//! - Machine identity, human label, optional fleet group, and ephemeral flag.
//! - Every archived raw session with lightweight metadata (`title`, `project`, `cwd`, timestamps,
//!   record counts) so `memex sync sessions` and `memex sync machines` never touch raw blobs.
//! - An optional pointer to the machine's published Tantivy index generation + hotcache bundle.

use super::SyncCachePaths;
use super::store::RemoteStore;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

pub const MANIFEST_FORMAT: u32 = 1;
pub const ENCODING_ZSTD: &str = "zstd";

pub fn machine_prefix(machine_id: &str) -> String {
    format!("machines/{machine_id}")
}

pub fn manifest_key(machine_id: &str) -> String {
    format!("machines/{machine_id}/manifest.json")
}

pub fn blob_key(machine_id: &str, sha256: &str) -> String {
    format!("machines/{machine_id}/blobs/{sha256}.zst")
}

pub fn index_file_key(machine_id: &str, sha256: &str) -> String {
    format!("machines/{machine_id}/index/files/{sha256}")
}

pub fn hotcache_key(machine_id: &str, sha256: &str) -> String {
    format!("machines/{machine_id}/index/hotcache/{sha256}.zst")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachineManifest {
    pub format: u32,
    /// Payload encoding (`"zstd"` today; reserved so client-side encryption can plug in later).
    pub encoding: String,
    pub machine_id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default)]
    pub ephemeral: bool,
    pub updated_ms: i64,
    #[serde(default)]
    pub sessions: Vec<ArchivedSession>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<PublishedIndex>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchivedSession {
    pub source: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default)]
    pub started_at: u64,
    #[serde(default)]
    pub last_at: u64,
    #[serde(default)]
    pub message_count: u64,
    pub files: Vec<ArchivedFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchivedFile {
    /// Original path on the publishing machine.
    pub origin_path: String,
    /// Relative hint under the source root when known (used for clean restore/pull layout).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rel_hint: Option<String>,
    /// Object key in the remote store (`machines/<id>/blobs/<sha256>.zst`).
    pub blob_key: String,
    /// SHA-256 of the raw uncompressed file bytes.
    pub sha256: String,
    pub raw_size: u64,
    pub compressed_size: u64,
    pub mtime_ms: i64,
    /// True if the original source file on disk was already zstd-compressed (e.g. Codex `.jsonl.zst`).
    #[serde(default)]
    pub compressed_origin: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishedIndex {
    pub generation: u64,
    pub published_ms: i64,
    pub memex_version: String,
    pub schema_fingerprint: String,
    pub total_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hotcache: Option<HotcacheRef>,
    /// Map from Tantivy filename (e.g. `meta.json`, `<seg>.store`) to its remote object.
    pub files: BTreeMap<String, IndexFileRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotcacheRef {
    pub key: String,
    pub sha256: String,
    pub compressed_size: u64,
    pub raw_size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexFileRef {
    pub key: String,
    pub size: u64,
    pub sha256: String,
}

impl MachineManifest {
    pub fn total_raw_bytes(&self) -> u64 {
        self.sessions
            .iter()
            .flat_map(|session| &session.files)
            .map(|file| file.raw_size)
            .sum()
    }

    pub fn validate(&self) -> Result<()> {
        if self.format != MANIFEST_FORMAT {
            bail!(
                "unsupported remote manifest format {} for machine {}",
                self.format,
                self.machine_id
            );
        }
        if self.encoding != ENCODING_ZSTD {
            bail!(
                "unsupported remote manifest encoding {:?} for machine {}",
                self.encoding,
                self.machine_id
            );
        }
        crate::machine_identity::validate_machine_id(&self.machine_id)?;
        Ok(())
    }

    pub fn matches_selector(&self, selector: &str) -> bool {
        let needle = selector.trim();
        !needle.is_empty()
            && (self.machine_id.eq_ignore_ascii_case(needle)
                || self.label.eq_ignore_ascii_case(needle))
    }
}

/// Fetch one machine's manifest directly from the remote store.
pub fn fetch_manifest(store: &RemoteStore, machine_id: &str) -> Result<Option<MachineManifest>> {
    let key = manifest_key(machine_id);
    let Some(bytes) = store.get(&key)? else {
        return Ok(None);
    };
    let manifest: MachineManifest =
        serde_json::from_slice(&bytes).with_context(|| format!("parse {key}"))?;
    manifest.validate()?;
    Ok(Some(manifest))
}

/// List all machine manifests in the store, using a short-TTL local cache so repeated commands
/// and sandbox searches stay fast.
pub fn load_all_manifests(
    store: &RemoteStore,
    cache: &SyncCachePaths,
    ttl: Duration,
    force_refresh: bool,
) -> Result<Vec<MachineManifest>> {
    cache.ensure_dirs()?;
    let cache_file = cache.manifests.join(format!(
        "{}.json",
        super::sha256_hex(store.label().as_bytes())
    ));

    if !force_refresh
        && ttl > Duration::ZERO
        && let Ok(meta) = std::fs::metadata(&cache_file)
        && let Ok(modified) = meta.modified()
        && let Ok(age) = SystemTime::now().duration_since(modified)
        && age <= ttl
        && let Ok(raw) = std::fs::read(&cache_file)
        && let Ok(cached) = serde_json::from_slice::<Vec<MachineManifest>>(&raw)
    {
        return Ok(cached);
    }

    let listing = store.list_level("machines")?;
    let keys: Vec<String> = listing
        .prefixes
        .into_iter()
        .filter_map(|prefix| {
            let machine_id = prefix
                .strip_prefix("machines/")
                .map(|s| s.trim_matches('/'))?;
            if machine_id.is_empty() || machine_id.contains('/') {
                return None;
            }
            Some(manifest_key(machine_id))
        })
        .collect();

    let raw_manifests = store.get_many_concurrent(keys.clone(), 32)?;
    let mut manifests = Vec::with_capacity(raw_manifests.len());
    for (key, maybe_bytes) in keys.into_iter().zip(raw_manifests) {
        let Some(bytes) = maybe_bytes else {
            continue;
        };
        let manifest: MachineManifest =
            serde_json::from_slice(&bytes).with_context(|| format!("parse {key}"))?;
        manifest.validate()?;
        manifests.push(manifest);
    }
    manifests.sort_by_key(|a| std::cmp::Reverse(a.updated_ms));

    // Best-effort cache write; a read-only cache dir only costs a future listing.
    if let Ok(json) = serde_json::to_vec(&manifests)
        && let Ok(mut tmp) = tempfile::NamedTempFile::new_in(&cache.manifests)
    {
        use std::io::Write;
        if tmp.write_all(&json).is_ok() {
            let _ = tmp.persist(&cache_file);
        }
    }

    Ok(manifests)
}
