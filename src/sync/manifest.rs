//! Session archive and chunk metadata shared between clients, the hub catalog, and the
//! optional `--mirror` object-store backup.

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

pub const MANIFEST_FORMAT: u32 = 1;
pub const ENCODING_ZSTD: &str = "zstd";

pub fn manifest_key(machine_id: &str) -> String {
    format!("machines/{machine_id}/manifest.json")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachineManifest {
    pub format: u32,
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
    pub repo_project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_common_dir: Option<String>,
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

/// One immutable zstd-compressed byte chunk of an append-only transcript file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedChunk {
    pub blob_key: String,
    pub sha256: String,
    pub raw_size: u64,
    pub compressed_size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchivedFile {
    /// Original path on the publishing machine.
    pub origin_path: String,
    /// Relative hint under the source root when known (used for clean restore/pull layout).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rel_hint: Option<String>,
    /// Object key in the remote store (`blobs/<sha256>.zst`). Used directly when `chunks` is empty.
    pub blob_key: String,
    /// Content digest: SHA-256 of the raw file bytes when `chunks` is empty, or deterministic
    /// chunk-chain digest (`sha256(c0 || c1 || ...)`) when chunked.
    pub sha256: String,
    pub raw_size: u64,
    pub compressed_size: u64,
    pub mtime_ms: i64,
    /// True if the original source file on disk was already zstd-compressed (e.g. Codex `.jsonl.zst`).
    #[serde(default)]
    pub compressed_origin: bool,
    /// Ordered list of immutable append-only byte chunks whose concatenation equals the exact
    /// raw file bytes. Empty for single-blob (whole-file or SQLite snapshot) archives.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub chunks: Vec<ArchivedChunk>,
}

impl ArchivedFile {
    /// All content-addressed blob SHA-256s referenced on the hub by this archived file.
    pub fn referenced_shas(&self) -> Vec<&str> {
        if self.chunks.is_empty() {
            vec![self.sha256.as_str()]
        } else {
            self.chunks.iter().map(|c| c.sha256.as_str()).collect()
        }
    }
}

impl MachineManifest {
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
}
