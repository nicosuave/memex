//! Persistent and ephemeral machine identity for multi-machine and sandbox sync.
//!
//! Long-lived machines generate a UUIDv7 once at `<root>/machine-id`. Ephemeral sandboxes
//! (or runs with `MEMEX_SYNC_EPHEMERAL=1`) mint a fresh UUIDv7 per invocation unless an
//! explicit `MEMEX_SYNC_MACHINE_ID` is provided.

use crate::config::Paths;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use uuid::Uuid;

const IDENTITY_FORMAT: u32 = 1;
const IDENTITY_FILE: &str = "machine-id";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MachineIdentity {
    pub format: u32,
    pub uuid: String,
    pub label: String,
}

impl MachineIdentity {
    /// Load or create the persistent identity stored at `<root>/machine-id`.
    pub fn load_or_create(paths: &Paths, label_override: Option<&str>) -> Result<Self> {
        if let Some(explicit) = env_machine_id()? {
            let label = resolved_label(label_override);
            return Ok(Self {
                format: IDENTITY_FORMAT,
                uuid: explicit,
                label,
            });
        }

        let path = identity_path(paths);
        if path.try_exists()? {
            let mut identity = read_identity(&path)?;
            if let Some(label) = label_override.filter(|value| !value.trim().is_empty()) {
                identity.label = label.trim().to_string();
            }
            return Ok(identity);
        }

        fs::create_dir_all(&paths.root)
            .with_context(|| format!("create {}", paths.root.display()))?;
        let identity = Self {
            format: IDENTITY_FORMAT,
            uuid: Uuid::now_v7().to_string(),
            label: resolved_label(label_override),
        };
        write_identity_atomic(&path, &identity)?;
        Ok(identity)
    }

    /// Mint an ephemeral identity for a short-lived sandbox (without writing `<root>/machine-id`),
    /// honoring `MEMEX_SYNC_MACHINE_ID` if explicitly set.
    pub fn ephemeral(label_override: Option<&str>) -> Result<Self> {
        let uuid = match env_machine_id()? {
            Some(explicit) => explicit,
            None => Uuid::now_v7().to_string(),
        };
        Ok(Self {
            format: IDENTITY_FORMAT,
            uuid,
            label: resolved_label(label_override),
        })
    }

    /// Resolve the identity to use for a sync operation.
    pub fn resolve(paths: &Paths, ephemeral: bool, label_override: Option<&str>) -> Result<Self> {
        if ephemeral {
            Self::ephemeral(label_override)
        } else {
            Self::load_or_create(paths, label_override)
        }
    }
}

pub fn identity_path(paths: &Paths) -> PathBuf {
    paths.root.join(IDENTITY_FILE)
}

pub fn validate_machine_id(id: &str) -> Result<String> {
    let trimmed = id.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || trimmed.contains(['/', '\\', '\0'])
        || trimmed == "."
        || trimmed == ".."
        || trimmed.eq_ignore_ascii_case("local")
        || !trimmed
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        bail!(
            "invalid machine id {id:?}: must be 1..=128 ASCII letters, digits, '-', '_' or '.' (and cannot be reserved 'local')"
        );
    }
    Ok(trimmed.to_string())
}

fn env_machine_id() -> Result<Option<String>> {
    match std::env::var("MEMEX_SYNC_MACHINE_ID") {
        Ok(value) if !value.trim().is_empty() => Ok(Some(validate_machine_id(&value)?)),
        _ => Ok(None),
    }
}

fn resolved_label(override_label: Option<&str>) -> String {
    if let Some(label) = override_label
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return label.to_string();
    }
    hostname().unwrap_or_else(|| "unknown".to_string())
}

fn hostname() -> Option<String> {
    for var in ["HOSTNAME", "COMPUTERNAME"] {
        if let Ok(value) = std::env::var(var) {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        // SAFETY: `gethostname` writes a NUL-terminated string up to `buf.len()` bytes.
        let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
        if rc == 0 {
            let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            let name = String::from_utf8_lossy(&buf[..len]).trim().to_string();
            if !name.is_empty() {
                return Some(name);
            }
        }
    }
    None
}

fn read_identity(path: &Path) -> Result<MachineIdentity> {
    let raw = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let identity: MachineIdentity =
        serde_json::from_slice(&raw).with_context(|| format!("parse {}", path.display()))?;
    if identity.format != IDENTITY_FORMAT {
        bail!(
            "unsupported machine-id format {} in {}",
            identity.format,
            path.display()
        );
    }
    validate_machine_id(&identity.uuid)?;
    Ok(identity)
}

fn write_identity_atomic(path: &Path, identity: &MachineIdentity) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("missing parent directory for {}", path.display()))?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer_pretty(tmp.as_file_mut(), identity)?;
    tmp.as_file_mut().write_all(b"\n")?;
    tmp.as_file().sync_all()?;
    match tmp.persist_noclobber(path) {
        Ok(_) => Ok(()),
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error.error).with_context(|| format!("persist {}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistent_identity_is_stable_across_loads() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(dir.path().to_path_buf())).unwrap();
        let first = MachineIdentity::load_or_create(&paths, Some("macbook")).unwrap();
        let second = MachineIdentity::load_or_create(&paths, None).unwrap();
        assert_eq!(first.uuid, second.uuid);
        assert_eq!(first.label, "macbook");
        assert_eq!(second.label, "macbook");
    }

    #[test]
    fn ephemeral_identity_mints_distinct_ids() {
        let a = MachineIdentity::ephemeral(Some("sb-1")).unwrap();
        let b = MachineIdentity::ephemeral(Some("sb-2")).unwrap();
        assert_ne!(a.uuid, b.uuid);
        assert_eq!(a.label, "sb-1");
        assert_eq!(b.label, "sb-2");
    }

    #[test]
    fn invalid_machine_ids_are_rejected() {
        assert!(validate_machine_id("").is_err());
        assert!(validate_machine_id("../evil").is_err());
        assert!(validate_machine_id("a/b").is_err());
        assert!(validate_machine_id("sandbox-01_a.b").is_ok());
    }
}
