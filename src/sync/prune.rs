//! Clean up expired ephemeral sandbox prefixes or unreferenced objects under a machine's
//! prefix.

use super::SyncCachePaths;
use super::manifest::{fetch_manifest, load_all_manifests, machine_prefix, manifest_key};
use super::store::RemoteStore;
use crate::config::{Paths, UserConfig};
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Debug, Clone)]
pub struct PruneOptions {
    pub machine: Option<String>,
    pub group: Option<String>,
    pub older_than_days: Option<u64>,
    pub ephemeral_only: bool,
    pub sweep_orphans: bool,
    pub dry_run: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PruneReport {
    pub dry_run: bool,
    pub machines_deleted: Vec<String>,
    pub objects_deleted: usize,
}

pub fn prune(
    paths: &Paths,
    config: &UserConfig,
    store: &RemoteStore,
    options: &PruneOptions,
) -> Result<PruneReport> {
    if !options.sweep_orphans
        && options.machine.is_none()
        && options.group.is_none()
        && options.older_than_days.is_none()
    {
        bail!("specify --machine, --group, --older-than-days, or --sweep-orphans");
    }

    let cache = SyncCachePaths::new(paths);
    let manifests = load_all_manifests(store, &cache, config.sync.manifest_cache_ttl(), true)?;
    let cutoff_ms = options
        .older_than_days
        .map(|days| super::now_ms().saturating_sub((days as i64).saturating_mul(86_400_000)));

    let mut report = PruneReport {
        dry_run: options.dry_run,
        ..Default::default()
    };

    if options.sweep_orphans {
        let identity = crate::machine_identity::MachineIdentity::load_or_create(paths, None)?;
        let Some(manifest) = fetch_manifest(store, &identity.uuid)? else {
            return Ok(report);
        };
        let mut live = HashSet::new();
        live.insert(manifest_key(&identity.uuid));
        for session in &manifest.sessions {
            for file in &session.files {
                live.insert(file.blob_key.clone());
            }
        }
        if let Some(index) = &manifest.index {
            if let Some(hc) = &index.hotcache {
                live.insert(hc.key.clone());
            }
            for file in index.files.values() {
                live.insert(file.key.clone());
            }
        }
        let objects = store.list_all(&machine_prefix(&identity.uuid))?;
        for obj in objects {
            if !live.contains(&obj.key) {
                if !options.dry_run {
                    store.delete(&obj.key)?;
                }
                report.objects_deleted += 1;
            }
        }
        return Ok(report);
    }

    for manifest in manifests {
        if options.ephemeral_only && !manifest.ephemeral {
            continue;
        }
        if let Some(selector) = &options.machine
            && !manifest.matches_selector(selector)
        {
            continue;
        }
        if let Some(group) = &options.group
            && manifest.group.as_deref() != Some(group.as_str())
        {
            continue;
        }
        if let Some(cutoff) = cutoff_ms
            && manifest.updated_ms > cutoff
        {
            continue;
        }
        let prefix = machine_prefix(&manifest.machine_id);
        let count = if options.dry_run {
            store.list_all(&prefix)?.len()
        } else {
            store.delete_prefix(&prefix)?
        };
        report.machines_deleted.push(manifest.machine_id);
        report.objects_deleted += count;
    }

    Ok(report)
}
