//! Publish this machine's index: upload the segment files the depot lacks, then one head.

use super::data::{self, Freshness, Published};
use super::{DepotClient, SyncTarget, hex};
use crate::config::{Paths, UserConfig};
use crate::index::{PublishedFiles, SearchIndex};
use anyhow::{Context, Result, bail};
use memex_depot::{Blob, FileSpan, Head, PART_BYTES, part_count, part_len};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const PARALLEL_UPLOADS: usize = 4;
const COMMIT_ATTEMPTS: usize = 3;
/// Small files share a blob up to about this size.
const SHARED_BLOB_BYTES: u64 = 4 * PART_BYTES;
/// Session lists and the like are kept apart from index files of the same name.
const DATA: &str = "data/";

#[derive(Debug, Default, Serialize)]
pub struct PushReport {
    pub machine: String,
    pub generation: u64,
    pub segments: usize,
    pub uploaded_bytes: u64,
    pub total_bytes: u64,
    /// Objects written to the depot's storage: what an object store bills for.
    pub writes: u64,
}

type Read<'a> = Arc<dyn Fn(Range<u64>) -> Result<Vec<u8>> + Send + Sync + 'a>;

/// A file to upload.
pub(super) struct NewFile<'a> {
    pub name: String,
    pub bytes: u64,
    pub digest: Option<String>,
    pub hot: Vec<(u64, u64)>,
    /// Files of one group that are large together get a blob of their own.
    pub group: Option<String>,
    pub read: Read<'a>,
}

impl NewFile<'_> {
    pub fn on_disk(name: String, path: &Path) -> Result<NewFile<'static>> {
        let file = std::fs::File::open(path).with_context(|| format!("open {}", path.display()))?;
        let bytes = file.metadata()?.len();
        // Safety: the file is a private temporary that nothing writes to any more.
        let map = if bytes == 0 {
            None
        } else {
            Some(unsafe { memmap2::Mmap::map(&file)? })
        };
        Ok(NewFile {
            name,
            bytes,
            digest: None,
            hot: Vec::new(),
            group: None,
            read: Arc::new(move |range| {
                let bytes = map.as_deref().unwrap_or_default();
                Ok(bytes[range.start as usize..range.end as usize].to_vec())
            }),
        })
    }
}

/// Where new files go, and the blobs to upload for that.
#[derive(Default)]
pub(super) struct Packed<'a> {
    pub spans: BTreeMap<String, FileSpan>,
    pub blobs: BTreeMap<String, Blob>,
    uploads: BTreeMap<String, Vec<NewFile<'a>>>,
}

pub fn push(paths: &Paths, config: &UserConfig, freshness: Freshness) -> Result<PushReport> {
    let target = SyncTarget::resolve(&config.sync)?;
    super::check_redaction(config)?;
    let client = DepotClient::new(&target);
    let published = SearchIndex::published_files(&paths.index)?;
    let (mut writes, mut uploaded_bytes) = (0, 0);
    for attempt in 0..COMMIT_ATTEMPTS {
        let previous = client.head(&target.machine)?.unwrap_or_default();
        if attempt == 0 && previous.generation == 0 {
            suggest_recompression(paths);
        }
        let known = previous
            .data
            .iter()
            .map(|(name, span)| (name.clone(), span.digest.clone().unwrap_or_default()))
            .collect();
        let data = data::collect(paths, config, freshness, &previous.notes, &known)?;
        let scratch = tempfile::tempdir_in(super::directory_of(paths)?)?;
        let (head, packed) = plan(
            &target.machine,
            &previous,
            &published,
            &data,
            scratch.path(),
        )?;
        let changed = (&head.files, &head.meta, &head.data)
            != (&previous.files, &previous.meta, &previous.data)
            || previous.trusted != super::is_trusted(&target);
        if changed {
            let (parts, bytes) = packed.upload(&client, &target.machine)?;
            writes += parts;
            uploaded_bytes += bytes;
        }
        if !changed || client.commit(&head)? {
            return Ok(PushReport {
                machine: target.machine.clone(),
                generation: if changed {
                    head.generation
                } else {
                    previous.generation
                },
                segments: published.segments,
                total_bytes: head.blobs.values().map(|blob| blob.bytes).sum(),
                uploaded_bytes,
                writes: writes + u64::from(changed),
            });
        }
    }
    bail!(
        "the depot kept changing during the push; is another machine named '{}'?",
        target.machine
    )
}

/// Recompressing an index replaces its files, so doing it later uploads them all again.
fn suggest_recompression(paths: &Paths) {
    let outdated = SearchIndex::open_existing(&paths.index)
        .and_then(|index| Ok(!index.segments_to_recompress()?.is_empty()));
    if outdated.unwrap_or(false) {
        eprintln!(
            "sync: this first push uploads records stored in an older, larger format. To upload \
             less, stop it, run `memex index compact --recompress`, and push again. Doing that \
             later uploads the whole index again."
        );
    }
}

/// Keep every file the depot already has, and pack the rest.
fn plan<'a>(
    machine: &str,
    previous: &Head,
    published: &'a PublishedFiles,
    data: &'a Published,
    scratch: &Path,
) -> Result<(Head, Packed<'a>)> {
    // A segment file's name is unique to its contents. A deletion list's is not: two rebuilt
    // generations can delete different records under the same name.
    let mut digests = HashMap::new();
    for (name, bytes) in published
        .files
        .iter()
        .filter(|(name, _)| name.ends_with(".del"))
    {
        let contents = published.read(name, 0..*bytes)?;
        digests.insert(name.as_str(), hex(&Sha256::digest(contents)));
    }
    let mut kept: HashMap<String, &FileSpan> = HashMap::new();
    for (name, bytes) in &published.files {
        if let Some(span) = previous.files.get(name)
            && span.bytes == *bytes
            && span.digest.as_ref() == digests.get(name.as_str())
        {
            kept.insert(name.clone(), span);
        }
    }
    for item in &data.items {
        if let Some(span) = previous.data.get(&item.name)
            && span.digest.as_ref() == Some(&item.digest)
        {
            kept.insert(format!("{DATA}{}", item.name), span);
        }
    }
    // Send small files again rather than keep a blob that is mostly files nobody uses.
    let mut used: HashMap<&str, u64> = HashMap::new();
    for span in kept.values() {
        *used.entry(&span.blob).or_default() += span.bytes;
    }
    kept.retain(|_, span| {
        let bytes = previous
            .blobs
            .get(&span.blob)
            .map_or(u64::MAX, |blob| blob.bytes);
        bytes > SHARED_BLOB_BYTES || used[span.blob.as_str()] * 2 >= bytes
    });

    let mut new = Vec::new();
    for (name, bytes) in &published.files {
        if kept.contains_key(name) {
            continue;
        }
        let digest = digests.get(name.as_str()).cloned();
        new.push(NewFile {
            name: name.clone(),
            bytes: *bytes,
            hot: published.hot.get(name).cloned().unwrap_or_default(),
            group: digest
                .is_none()
                .then(|| name.split('.').next().unwrap_or(name).to_string()),
            digest,
            read: Arc::new(move |range| published.read(name, range)),
        });
    }
    for item in &data.items {
        let name = format!("{DATA}{}", item.name);
        if kept.contains_key(&name) {
            continue;
        }
        let path = scratch.join(item.name.replace('/', "-"));
        std::fs::write(&path, (item.produce)()?)?;
        new.push(NewFile {
            digest: Some(item.digest.clone()),
            ..NewFile::on_disk(name, &path)?
        });
    }

    let packed = Packed::new(new);
    let mut head = Head {
        machine: machine.to_string(),
        generation: previous.generation + 1,
        meta: published.meta.clone(),
        notes: data.notes.clone(),
        blobs: packed.blobs.clone(),
        ..Head::default()
    };
    let kept = kept.into_iter().map(|(name, span)| (name, span.clone()));
    for (name, span) in kept.chain(packed.spans.clone()) {
        if let Some(blob) = previous.blobs.get(&span.blob) {
            head.blobs
                .entry(span.blob.clone())
                .or_insert_with(|| blob.clone());
        }
        match name.strip_prefix(DATA) {
            Some(item) => head.data.insert(item.to_string(), span),
            None => head.files.insert(name, span),
        };
    }
    Ok((head, packed))
}

impl<'a> Packed<'a> {
    /// A blob per large group, and shared blobs for everything else.
    pub fn new(files: Vec<NewFile<'a>>) -> Self {
        let mut groups: BTreeMap<String, Vec<NewFile>> = BTreeMap::new();
        let mut small = Vec::new();
        for file in files {
            match &file.group {
                Some(group) => groups.entry(group.clone()).or_default().push(file),
                None => small.push(file),
            }
        }
        let mut blobs = Vec::new();
        for files in groups.into_values() {
            if files.iter().map(|file| file.bytes).sum::<u64>() >= PART_BYTES {
                blobs.push(files);
            } else {
                small.extend(files);
            }
        }
        let mut shared: Vec<NewFile> = Vec::new();
        let mut bytes = 0;
        for file in small {
            if bytes >= SHARED_BLOB_BYTES {
                blobs.push(std::mem::take(&mut shared));
                bytes = 0;
            }
            bytes += file.bytes;
            shared.push(file);
        }
        if !shared.is_empty() {
            blobs.push(shared);
        }
        let mut packed = Self::default();
        for files in blobs {
            packed.add(files);
        }
        packed
    }

    fn add(&mut self, files: Vec<NewFile<'a>>) {
        // Naming a blob by its contents lets an interrupted upload resume with no local state.
        let mut id = Sha256::new();
        for file in &files {
            id.update(format!("{}:{}:{:?}\n", file.name, file.bytes, file.digest));
        }
        let blob = hex(&id.finalize())[..32].to_string();
        let mut offset = 0;
        for file in &files {
            let span = FileSpan {
                blob: blob.clone(),
                offset,
                bytes: file.bytes,
                hot: file.hot.clone(),
                digest: file.digest.clone(),
            };
            self.spans.insert(file.name.clone(), span);
            offset += file.bytes;
        }
        self.blobs.insert(blob.clone(), Blob { bytes: offset });
        self.uploads.insert(blob, files);
    }

    /// Returns the parts and bytes actually sent.
    pub fn upload(&self, client: &DepotClient, machine: &str) -> Result<(u64, u64)> {
        let (mut parts, mut bytes) = (0, 0);
        for (blob, files) in &self.uploads {
            let sent = upload(client, machine, blob, files)?;
            parts += sent.0;
            bytes += sent.1;
        }
        Ok((parts, bytes))
    }
}

fn upload(
    client: &DepotClient,
    machine: &str,
    blob: &str,
    files: &[NewFile],
) -> Result<(u64, u64)> {
    let total: u64 = files.iter().map(|file| file.bytes).sum();
    let present: HashSet<_> = client.parts(machine, blob)?.into_iter().collect();
    let parts: Vec<u64> = (0..part_count(total))
        .filter(|part| !present.contains(&(*part, part_len(total, *part))))
        .collect();
    let sent = AtomicU64::new(0);
    crate::index::in_parallel(PARALLEL_UPLOADS, &parts, |part| {
        let start = part * PART_BYTES;
        let end = start + part_len(total, *part);
        let mut body = Vec::with_capacity((end - start) as usize);
        let mut at = 0;
        for file in files {
            let (from, to) = (start.max(at), end.min(at + file.bytes));
            if from < to {
                body.extend_from_slice(&(file.read)(from - at..to - at)?);
            }
            at += file.bytes;
        }
        client.put_part(machine, blob, *part, &body)?;
        sent.fetch_add(body.len() as u64, Ordering::Relaxed);
        Ok(())
    })?;
    Ok((parts.len() as u64, sent.into_inner()))
}
