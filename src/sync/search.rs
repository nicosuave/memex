//! Cross-machine and cross-sandbox search, session listing, and machine inventory directly
//! against the remote object store.

use super::SyncCachePaths;
use super::manifest::{MachineManifest, load_all_manifests};
use super::remote_dir::{RemoteIndexMode, RemoteReadStats, open_remote_directory};
use super::store::RemoteStore;
use crate::config::{Paths, UserConfig};
use crate::index::{QueryOptions, SearchIndex};
use crate::types::{Record, SourceFilter};
use anyhow::Result;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub struct RemoteSearchRequest {
    pub query: String,
    pub machines: Vec<String>,
    pub group: Option<String>,
    pub project: Option<String>,
    pub roles: Vec<String>,
    pub tool: Option<String>,
    pub session_id: Option<String>,
    pub source: Option<SourceFilter>,
    pub since: Option<u64>,
    pub until: Option<u64>,
    pub limit: usize,
    pub mode: RemoteIndexMode,
    pub refresh: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteSearchHit {
    pub machine_id: String,
    pub machine_label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub score: f32,
    pub record: Record,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachineSearchSummary {
    pub machine_id: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub mode: RemoteIndexMode,
    pub hits: usize,
    pub stats: RemoteReadStats,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteSearchReport {
    pub hits: Vec<RemoteSearchHit>,
    pub machines: Vec<MachineSearchSummary>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteSessionEntry {
    pub machine_id: String,
    pub machine_label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub ephemeral: bool,
    pub source: String,
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    pub started_at: u64,
    pub last_at: u64,
    pub message_count: u64,
    pub files: usize,
    pub raw_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachineRow {
    pub machine_id: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub ephemeral: bool,
    pub updated_ms: i64,
    pub sessions: usize,
    pub raw_bytes: u64,
    pub index_bytes: Option<u64>,
    pub index_generation: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupRow {
    pub group: String,
    pub machines: usize,
    pub sessions: usize,
    pub raw_bytes: u64,
    pub index_bytes: u64,
    pub newest_updated_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MachinesReport {
    pub machines: Vec<MachineRow>,
    pub ephemeral_groups: Vec<GroupRow>,
}

pub fn filter_manifests(
    manifests: Vec<MachineManifest>,
    machines: &[String],
    group: Option<&str>,
) -> Vec<MachineManifest> {
    manifests
        .into_iter()
        .filter(|manifest| {
            if let Some(group_filter) = group
                && manifest.group.as_deref() != Some(group_filter)
            {
                return false;
            }
            if !machines.is_empty()
                && !machines
                    .iter()
                    .any(|selector| manifest.matches_selector(selector))
            {
                return false;
            }
            true
        })
        .collect()
}

pub fn search_remote(
    paths: &Paths,
    config: &UserConfig,
    store: &RemoteStore,
    request: &RemoteSearchRequest,
) -> Result<RemoteSearchReport> {
    let cache = SyncCachePaths::new(paths);
    let manifests = load_all_manifests(
        store,
        &cache,
        config.sync.manifest_cache_ttl(),
        request.refresh,
    )?;
    let selected = filter_manifests(manifests, &request.machines, request.group.as_deref());
    let auto_max = config.sync.auto_download_max_bytes();

    let per_machine_limit = request.limit.max(20);
    let query_options = QueryOptions {
        query: request.query.clone(),
        project: request.project.clone(),
        roles: request.roles.clone(),
        tool: request.tool.clone(),
        session_id: request.session_id.clone(),
        session_scope: None,
        source: request.source,
        since: request.since,
        until: request.until,
        limit: per_machine_limit,
    };

    let per_machine: Vec<Result<(Vec<RemoteSearchHit>, MachineSearchSummary), String>> =
        selected
            .par_iter()
            .filter_map(|manifest| {
                let published = manifest.index.as_ref()?;
                let result = (|| -> Result<(Vec<RemoteSearchHit>, MachineSearchSummary)> {
                    let (dir, mode, counters) = open_remote_directory(
                        store.clone(),
                        published,
                        &cache,
                        request.mode,
                        auto_max,
                    )?;
                    let snapshot_id =
                        format!("remote:{}:g{}", manifest.machine_id, published.generation);
                    let index = SearchIndex::open_read_only_directory(dir, snapshot_id)?;
                    let results = index.search(&query_options)?;
                    let hits: Vec<RemoteSearchHit> = results
                        .into_iter()
                        .map(|(score, record)| RemoteSearchHit {
                            machine_id: manifest.machine_id.clone(),
                            machine_label: manifest.label.clone(),
                            group: manifest.group.clone(),
                            score,
                            record,
                        })
                        .collect();
                    let summary = MachineSearchSummary {
                        machine_id: manifest.machine_id.clone(),
                        label: manifest.label.clone(),
                        group: manifest.group.clone(),
                        mode,
                        hits: hits.len(),
                        stats: counters.snapshot(),
                    };
                    Ok((hits, summary))
                })();
                Some(result.map_err(|error| {
                    format!("{} ({}): {error}", manifest.label, manifest.machine_id)
                }))
            })
            .collect();

    let mut per_machine_hits: Vec<Vec<RemoteSearchHit>> = Vec::new();
    let mut summaries = Vec::new();
    let mut warnings = Vec::new();

    for manifest in &selected {
        if manifest.index.is_none() {
            warnings.push(format!(
                "{} ({}) has no published search index (raw archive only)",
                manifest.label, manifest.machine_id
            ));
        }
    }

    for outcome in per_machine {
        match outcome {
            Ok((hits, summary)) => {
                per_machine_hits.push(hits);
                summaries.push(summary);
            }
            Err(warning) => warnings.push(warning),
        }
    }

    // Reciprocal Rank Fusion (RRF, k=60) normalizes rankings across machines with vastly
    // different corpus sizes (e.g., a 2-session sandbox vs. a 10k-session workstation), and
    // deduplicates identical records across copies by canonical_record_id.
    const RRF_K: f32 = 60.0;
    let mut fused: std::collections::HashMap<(String, String, String), RemoteSearchHit> =
        std::collections::HashMap::new();
    for hits in per_machine_hits {
        for (rank, mut hit) in hits.into_iter().enumerate() {
            let rrf_score = 1.0 / (RRF_K + (rank as f32) + 1.0);
            let dedup_key = (
                hit.record.source.storage_label().to_string(),
                hit.record.session_id.clone(),
                crate::retrieval::canonical_record_id(&hit.record),
            );
            hit.score = rrf_score;
            fused
                .entry(dedup_key)
                .and_modify(|existing| {
                    existing.score += rrf_score;
                })
                .or_insert(hit);
        }
    }

    let mut all_hits: Vec<RemoteSearchHit> = fused.into_values().collect();
    all_hits.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| b.record.ts.cmp(&a.record.ts))
    });
    all_hits.truncate(request.limit);

    Ok(RemoteSearchReport {
        hits: all_hits,
        machines: summaries,
        warnings,
    })
}

#[derive(Debug, Clone)]
pub struct RemoteSessionQuery<'a> {
    pub machines: &'a [String],
    pub group: Option<&'a str>,
    pub source: Option<SourceFilter>,
    pub project: Option<&'a str>,
    pub limit: usize,
    pub refresh: bool,
}

pub fn list_remote_sessions(
    paths: &Paths,
    config: &UserConfig,
    store: &RemoteStore,
    query: &RemoteSessionQuery<'_>,
) -> Result<Vec<RemoteSessionEntry>> {
    let RemoteSessionQuery {
        machines,
        group,
        source,
        project,
        limit,
        refresh,
    } = *query;
    let cache = SyncCachePaths::new(paths);
    let manifests = load_all_manifests(store, &cache, config.sync.manifest_cache_ttl(), refresh)?;
    let selected = filter_manifests(manifests, machines, group);
    let project_needle = project.map(|value| value.to_ascii_lowercase());

    let mut rows = Vec::new();
    for manifest in selected {
        for session in manifest.sessions {
            if let Some(filter) = source
                && !filter.storage_labels().contains(&session.source.as_str())
            {
                continue;
            }
            if let Some(needle) = &project_needle {
                let matches = session
                    .project
                    .as_deref()
                    .is_some_and(|p| p.to_ascii_lowercase().contains(needle));
                if !matches {
                    continue;
                }
            }
            let raw_bytes = session.files.iter().map(|file| file.raw_size).sum();
            rows.push(RemoteSessionEntry {
                machine_id: manifest.machine_id.clone(),
                machine_label: manifest.label.clone(),
                group: manifest.group.clone(),
                ephemeral: manifest.ephemeral,
                source: session.source,
                session_id: session.session_id,
                title: session.title,
                project: session.project,
                cwd: session.cwd,
                started_at: session.started_at,
                last_at: session.last_at,
                message_count: session.message_count,
                files: session.files.len(),
                raw_bytes,
            });
        }
    }

    rows.sort_by(|a, b| {
        b.last_at
            .cmp(&a.last_at)
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    rows.truncate(limit);
    Ok(rows)
}

pub fn list_remote_machines(
    paths: &Paths,
    config: &UserConfig,
    store: &RemoteStore,
    group: Option<&str>,
    expand: bool,
    refresh: bool,
) -> Result<MachinesReport> {
    let cache = SyncCachePaths::new(paths);
    let manifests = load_all_manifests(store, &cache, config.sync.manifest_cache_ttl(), refresh)?;
    let selected = filter_manifests(manifests, &[], group);

    let mut machines = Vec::new();
    let mut grouped: BTreeMap<String, GroupRow> = BTreeMap::new();

    for manifest in selected {
        let raw_bytes = manifest.total_raw_bytes();
        let index_bytes = manifest.index.as_ref().map(|idx| idx.total_bytes);
        let index_generation = manifest.index.as_ref().map(|idx| idx.generation);

        if manifest.ephemeral && !expand {
            let group_name = manifest
                .group
                .clone()
                .unwrap_or_else(|| "ephemeral".to_string());
            let entry = grouped.entry(group_name.clone()).or_insert(GroupRow {
                group: group_name,
                machines: 0,
                sessions: 0,
                raw_bytes: 0,
                index_bytes: 0,
                newest_updated_ms: 0,
            });
            entry.machines += 1;
            entry.sessions += manifest.sessions.len();
            entry.raw_bytes += raw_bytes;
            entry.index_bytes += index_bytes.unwrap_or(0);
            entry.newest_updated_ms = entry.newest_updated_ms.max(manifest.updated_ms);
        } else {
            machines.push(MachineRow {
                machine_id: manifest.machine_id,
                label: manifest.label,
                group: manifest.group,
                ephemeral: manifest.ephemeral,
                updated_ms: manifest.updated_ms,
                sessions: manifest.sessions.len(),
                raw_bytes,
                index_bytes,
                index_generation,
            });
        }
    }

    Ok(MachinesReport {
        machines,
        ephemeral_groups: grouped.into_values().collect(),
    })
}
