//! Merge the indexes of machines that have gone quiet, such as finished sandboxes.
//!
//! Every head costs a searcher some requests and every segment some memory, so hundreds of tiny
//! ones add up. A trusted machine merges them into one segment in the shared head, and the depot
//! then deletes the originals. A machine that publishes again simply gets a head again.

use super::crypto::{BlobKey, KeyRing, OpenedHead};
use super::directory::cached_files;
use super::push::{NewFile, Packed};
use super::view::{self, Layout, is_current, layout_key, layouts};
use super::{DepotClient, SyncTarget, data};
use crate::config::{Paths, UserConfig};
use anyhow::{Context, Result, bail};
use memex_depot::{Blob, FOLDS, FileSpan, Fold, Head, Origin, Snapshot};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

/// Machines with more than this keep their own head.
const MAX_MACHINE_BYTES: u64 = 64 * 1024 * 1024;
/// Merging into a fold at most this many times larger keeps rewriting proportional to growth.
const MAX_REWRITE_RATIO: u64 = 4;
const INDEX_FILE: &str = "index/";
const ARCHIVE_FILE: &str = "archive";

#[derive(Debug, Clone, Copy)]
pub struct FoldOptions {
    /// Fold only when at least this many machines qualify.
    pub min_machines: usize,
    /// How long a machine must have published nothing.
    pub idle: Duration,
}

impl Default for FoldOptions {
    fn default() -> Self {
        Self {
            min_machines: 16,
            idle: Duration::from_secs(60 * 60),
        }
    }
}

#[derive(Debug, Default, Serialize)]
pub struct FoldReport {
    /// Machines merged into the shared index by this run.
    pub folded: usize,
    pub uploaded_bytes: u64,
    pub writes: u64,
}

/// One published item of a folded machine.
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Archived {
    pub machine: String,
    pub name: String,
    pub digest: String,
    pub bytes: Vec<u8>,
}

fn pack(entries: &[Archived]) -> Result<Vec<u8>> {
    data::compress(&postcard::to_stdvec(entries)?)
}

pub(super) fn unpack(bytes: &[u8]) -> Result<Vec<Archived>> {
    postcard::from_bytes(&data::decompress(bytes)?).context("unreadable archive of folded machines")
}

/// Whether these records are exactly what this live head holds. The head was then folded, but the
/// depot could not delete it. Its records must not be merged a second time.
fn holds(origin: &Origin, head: &Head) -> bool {
    (&origin.machine, origin.generation, origin.committed_at_ms)
        == (&head.machine, head.generation, head.committed_at_ms)
}

/// `snapshot` is what the depot held a moment ago, if that is known. An outdated one is safe: the
/// depot refuses the result if another fold came first, and keeps any head that has changed.
pub fn fold(
    paths: &Paths,
    config: &UserConfig,
    options: FoldOptions,
    snapshot: Option<Snapshot>,
) -> Result<FoldReport> {
    let target = SyncTarget::resolve(&config.sync)?;
    let keyring = KeyRing::resolve(&config.sync)?;
    let client = DepotClient::new(&target);
    let raw_snapshot = snapshot.map_or_else(|| client.snapshot(), Ok)?;
    let previous_raw = raw_snapshot
        .heads
        .iter()
        .find(|head| head.machine == FOLDS)
        .cloned()
        .unwrap_or_default();
    if previous_raw.manifest.is_some() && keyring.encrypt_key().is_none() {
        bail!(
            "refusing to replace encrypted folds with plaintext: configure `[sync] \
             encryption_key` or {}",
            super::crypto::ENCRYPTION_KEY_ENV
        );
    }
    let previous = keyring.open_head(&previous_raw, None)?;
    client.register_ciphers(FOLDS, previous.ciphers.clone());

    let leftover = |head: &Head| {
        let mut origins = previous.head.folds.iter().flat_map(|fold| &fold.origins);
        origins.any(|origin| holds(origin, head))
    };
    // Folded records count until their machine publishes something else or is removed.
    let current = |origin: &Origin| {
        is_current(&raw_snapshot, origin)
            || raw_snapshot.heads.iter().any(|head| holds(origin, head))
    };
    let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let quiet_raw: Vec<&Head> = raw_snapshot
        .heads
        .iter()
        .filter(|head| {
            let bytes: u64 = head.blobs.values().map(|blob| blob.bytes).sum();
            let idle = now.saturating_sub(head.committed_at_ms) >= options.idle.as_millis() as u64;
            let has_content = !head.files.is_empty() || head.manifest.is_some();
            head.machine != FOLDS
                && head.machine != target.machine
                && idle
                && bytes <= MAX_MACHINE_BYTES
                && has_content
                && !leftover(head)
        })
        .collect();
    let mut quiet: Vec<OpenedHead> = Vec::with_capacity(quiet_raw.len());
    for raw in quiet_raw {
        let opened = keyring.open_head(raw, None)?;
        if !opened.head.files.is_empty() {
            client.register_ciphers(&opened.head.machine, opened.ciphers.clone());
            quiet.push(opened);
        }
    }
    let outdated = |fold: &Fold| !fold.origins.iter().all(current);

    let encrypt_folds = keyring.encrypt_key().is_some();
    let mut kept = previous.head.folds.clone();
    let mut report = FoldReport::default();
    let mut stored_blobs: BTreeMap<String, Blob> = BTreeMap::new();
    let mut blob_keys: BTreeMap<String, BlobKey> = BTreeMap::new();
    let generation = previous_raw.generation + 1;

    let schemas = quiet.iter().map(|opened| layout_key(&opened.head.meta));
    let schemas = schemas.chain(
        previous
            .head
            .folds
            .iter()
            .map(|fold| layout_key(&fold.meta)),
    );
    for schema in schemas.collect::<BTreeSet<_>>() {
        let mut sources: Vec<&Head> = quiet
            .iter()
            .map(|opened| &opened.head)
            .filter(|head| layout_key(&head.meta) == schema)
            .collect();
        if sources.len() < options.min_machines {
            sources.clear();
        }
        let new_bytes: u64 = sources
            .iter()
            .flat_map(|head| head.files.values())
            .map(|f| f.bytes)
            .sum();
        let (rewritten, rest): (Vec<Fold>, Vec<Fold>) = kept.into_iter().partition(|fold| {
            let bytes: u64 = fold.files.values().map(|file| file.bytes).sum();
            let small = !sources.is_empty() && bytes <= new_bytes * MAX_REWRITE_RATIO;
            let needs_reencrypt = encrypt_folds
                && previous.key_id.as_deref() != keyring.encrypt_key().map(|key| key.key_id());
            layout_key(&fold.meta) == schema && (small || outdated(fold) || needs_reencrypt)
        });
        kept = rest;
        if sources.is_empty() && rewritten.is_empty() {
            continue;
        }
        let scratch = tempfile::tempdir_in(super::directory_of(paths)?)?;
        let inputs = Inputs {
            client: &client,
            encrypt: encrypt_folds,
            generation,
            current: &current,
            sources,
            rewritten,
            previous: &previous.head,
        };
        if let Some((fold, packed)) =
            inputs.merge(&paths.root.join("sync/cache"), scratch.path())?
        {
            let (writes, bytes) = packed.upload(&client, FOLDS)?;
            report.writes += writes;
            report.uploaded_bytes += bytes;
            stored_blobs.extend(packed.blobs);
            blob_keys.extend(packed.blob_keys);
            kept.push(fold);
        }
        report.folded += inputs.sources.len();
    }
    if kept == previous.head.folds
        && (!encrypt_folds
            || previous.key_id.as_deref() == keyring.encrypt_key().map(|k| k.key_id()))
    {
        // A commit would have made the depot try again to delete these.
        if raw_snapshot.heads.iter().any(leftover) {
            client.clean_up(None)?;
        }
        return Ok(FoldReport::default());
    }
    for fold in &kept {
        for span in fold.files.values().chain(&fold.archive) {
            if let Some(blob) = previous_raw.blobs.get(&span.blob) {
                stored_blobs.insert(span.blob.clone(), blob.clone());
            }
            if let Some(key) = previous.blob_keys.get(&span.blob) {
                blob_keys.insert(span.blob.clone(), key.clone());
            }
        }
    }
    let plain_head = Head {
        machine: FOLDS.to_string(),
        generation,
        folds: kept,
        ..Head::default()
    };
    let wire_head = if encrypt_folds {
        keyring.seal_head(&plain_head, stored_blobs, blob_keys, None)?
    } else {
        Head {
            blobs: stored_blobs,
            ..plain_head
        }
    };
    if !client.commit(&wire_head)? {
        // Another machine folded at the same time. Its result stands, and what is left will be
        // folded next time.
        return Ok(FoldReport::default());
    }
    report.writes += 1;
    Ok(report)
}

struct Inputs<'a> {
    client: &'a DepotClient,
    encrypt: bool,
    /// Of the shared head that this will be part of.
    generation: u64,
    current: &'a dyn Fn(&Origin) -> bool,
    sources: Vec<&'a Head>,
    rewritten: Vec<Fold>,
    previous: &'a Head,
}

impl Inputs<'_> {
    fn merge(&self, cache: &Path, scratch: &Path) -> Result<Option<(Fold, Packed<'static>)>> {
        let current = self.current;
        let blobs = &self.previous.blobs;
        let mut layouts = layouts(
            self.sources.iter().copied(),
            &self.rewritten,
            blobs,
            current,
        )?;
        let archive = self.archive(cache)?;
        let mut files = Vec::new();
        let mut fold = Fold::default();
        if let Some((_, layout)) = layouts.pop_first() {
            let index = scratch.join("index");
            std::fs::create_dir(&index)?;
            (fold.meta, fold.origins) = self.merge_index(layout, &index)?;
            files = index_files(&fold.meta, &index)?;
        }
        // A machine without records still has to be covered, or its head would never go away.
        for source in &self.sources {
            if !fold
                .origins
                .iter()
                .any(|origin| origin.machine == source.machine)
            {
                fold.origins.push(view::origin_of(source));
            }
        }
        for origin in self.rewritten.iter().flat_map(|fold| &fold.origins) {
            let covered = fold
                .origins
                .iter()
                .any(|known| known.machine == origin.machine);
            if current(origin) && !covered {
                fold.origins.push(Origin {
                    docs: 0,
                    ..origin.clone()
                });
            }
        }
        if fold.origins.is_empty() {
            return Ok(None);
        }
        if !archive.is_empty() {
            let path = scratch.join(ARCHIVE_FILE);
            std::fs::write(&path, pack(&archive)?)?;
            let digest = archive
                .iter()
                .map(|entry| format!("{}/{}/{}\n", entry.machine, entry.name, entry.digest));
            files.push(NewFile {
                digest: Some(digest.collect()),
                ..NewFile::on_disk(ARCHIVE_FILE.into(), &path)?
            });
            // The list above only names the blob; it is too long to publish.
        }
        let packed = Packed::new(files, FOLDS, self.generation, self.encrypt, None)?;
        for (name, span) in &packed.spans {
            match name.strip_prefix(INDEX_FILE) {
                Some(file) => {
                    fold.files.insert(file.to_string(), span.clone());
                }
                None => {
                    fold.archive = Some(FileSpan {
                        digest: None,
                        ..span.clone()
                    })
                }
            }
        }
        Ok(Some((fold, packed)))
    }

    /// Download every segment, merge them, and work out whose records ended up where.
    fn merge_index(
        &self,
        layout: Layout,
        index: &Path,
    ) -> Result<(serde_json::Value, Vec<Origin>)> {
        let Layout { contents, owners } = layout;
        std::fs::write(index.join("meta.json"), contents.meta_json()?)?;
        for (name, bytes) in &contents.synthetic {
            std::fs::write(index.join(name), bytes)?;
        }
        crate::index::in_parallel(8, &contents.files, |(name, placed)| {
            let FileSpan {
                blob,
                offset,
                bytes,
                ..
            } = &placed.span;
            let contents = self
                .client
                .read(&placed.machine, blob, *offset..offset + bytes)?;
            std::fs::write(index.join(name), contents)?;
            Ok(())
        })?;
        let boundaries = owners
            .iter()
            .map(|(segment, runs)| (segment.clone(), runs.iter().map(|(end, _)| *end).collect()))
            .collect();
        let (meta, survivors) = crate::index::merge_all(index, &boundaries)?;
        let mut origins: Vec<Origin> = Vec::new();
        for (segment, counts) in survivors {
            for ((_, origin), docs) in owners[&segment].iter().zip(counts) {
                if docs == 0 {
                    continue;
                }
                match origins.last_mut() {
                    Some(last) if last.machine == origin.machine => last.docs += docs,
                    _ => origins.push(Origin {
                        docs,
                        ..origin.clone()
                    }),
                }
            }
        }
        let merged: u64 = meta["segments"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|segment| segment["max_doc"].as_u64())
            .sum();
        if merged != origins.iter().map(|origin| origin.docs).sum::<u64>() {
            bail!("merging lost track of whose records are whose");
        }
        Ok((meta, origins))
    }

    /// The published data of every machine in the new fold.
    fn archive(&self, cache: &Path) -> Result<Vec<Archived>> {
        let mut entries = Vec::new();
        let old: Vec<_> = self
            .rewritten
            .iter()
            .filter(|fold| fold.archive.is_some())
            .collect();
        let spans: Vec<_> = old
            .iter()
            .flat_map(|fold| &fold.archive)
            .map(|span| (FOLDS, span))
            .collect();
        for (fold, bytes) in old.iter().zip(cached_files(self.client, cache, &spans)?) {
            entries.extend(unpack(&bytes)?.into_iter().filter(|entry| {
                fold.origins
                    .iter()
                    .any(|origin| origin.machine == entry.machine && (self.current)(origin))
            }));
        }
        let wanted: Vec<_> = self
            .sources
            .iter()
            .flat_map(|head| {
                head.data
                    .iter()
                    .map(move |(name, span)| (&head.machine, name, span))
            })
            .collect();
        let read = Mutex::new(Vec::new());
        crate::index::in_parallel(16, &wanted, |(machine, name, span)| {
            let bytes =
                self.client
                    .read(machine, &span.blob, span.offset..span.offset + span.bytes)?;
            let entry = Archived {
                machine: machine.to_string(),
                name: name.to_string(),
                digest: span.digest.clone().unwrap_or_default(),
                bytes,
            };
            read.lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(entry);
            Ok(())
        })?;
        entries.extend(read.into_inner().unwrap_or_else(|error| error.into_inner()));
        entries.sort_by(|a, b| (&a.machine, &a.name).cmp(&(&b.machine, &b.name)));
        Ok(entries)
    }
}

fn index_files(meta: &serde_json::Value, index: &Path) -> Result<Vec<NewFile<'static>>> {
    let segments: BTreeSet<String> = meta["segments"]
        .as_array()
        .into_iter()
        .flatten()
        .map(view::segment_name)
        .collect();
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(index)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        // Merging leaves the files of its inputs behind.
        if name
            .split('.')
            .next()
            .is_some_and(|segment| segments.contains(segment))
        {
            found.insert(name, entry.metadata()?.len());
        }
    }
    let hot = crate::index::hot_ranges_in(index, &found.clone().into_iter().collect::<Vec<_>>())?;
    found
        .keys()
        .map(|name| {
            Ok(NewFile {
                hot: hot.get(name).cloned().unwrap_or_default(),
                group: Some("index".into()),
                ..NewFile::on_disk(format!("{INDEX_FILE}{name}"), &index.join(name))?
            })
        })
        .collect()
}
