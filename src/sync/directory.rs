//! A read-only Tantivy directory over blobs in a depot.
//!
//! Ranges every search reads ("hot") are kept on disk and memory-mapped. They never go stale,
//! because blobs are immutable. Everything else is fetched per query in pages.

use super::client::{DepotClient, PARALLEL_REQUESTS};
use anyhow::Result;
use memex_depot::{FileSpan, Head, PART_BYTES};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tantivy::HasLen;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, MmapDirectory, OwnedBytes, WatchCallback,
    WatchHandle, WritePtr,
};

const PAGE_BYTES: u64 = 64 * 1024;
/// Blobs up to this size are cached whole: one request instead of several.
const WHOLE_BLOB_BYTES: u64 = 1024 * 1024;
/// Longer than any request can take.
const IN_USE: Duration = Duration::from_secs(15 * 60);

type Page = (Arc<str>, u64);
type CachedSpan = (Range<u64>, Arc<dyn FileHandle>);

#[derive(Clone)]
pub(super) struct DepotDirectory(Arc<Shared>);

struct Shared {
    client: DepotClient,
    meta: Vec<u8>,
    files: HashMap<String, Location>,
    synthetic: HashMap<String, OwnedBytes>,
    /// Cached ranges of each blob, by blob key.
    hot: HashMap<Arc<str>, Vec<CachedSpan>>,
    pages: Mutex<HashMap<Page, Arc<[u8]>>>,
}

#[derive(Clone)]
struct Location {
    machine: Arc<str>,
    blob: Arc<str>,
    offset: u64,
    bytes: u64,
    blob_bytes: u64,
}

/// The files of one index, wherever they are stored.
#[derive(Default)]
pub(super) struct Contents {
    /// A `meta.json` to take the schema and settings from.
    pub meta: serde_json::Value,
    pub segments: Vec<serde_json::Value>,
    pub files: Vec<(String, Placed)>,
    /// Small files made up by the reader.
    pub synthetic: HashMap<String, Vec<u8>>,
}

pub(super) struct Placed {
    pub machine: Arc<str>,
    pub span: FileSpan,
    pub blob_bytes: u64,
}

impl Contents {
    pub fn meta_json(&self) -> Result<Vec<u8>> {
        let mut meta = self.meta.clone();
        meta["segments"] = self.segments.clone().into();
        Ok(serde_json::to_vec(&meta)?)
    }
}

impl DepotDirectory {
    pub fn open(client: DepotClient, cache: &Path, contents: Contents) -> Result<Self> {
        let meta = contents.meta_json()?;
        let mut files = HashMap::new();
        let mut wanted: BTreeSet<Wanted> = BTreeSet::new();
        for (name, placed) in contents.files {
            let Placed {
                machine,
                span,
                blob_bytes,
            } = placed;
            let blob: Arc<str> = span.blob.as_str().into();
            if blob_bytes <= WHOLE_BLOB_BYTES {
                wanted.insert((machine.clone(), blob.clone(), 0, blob_bytes));
            } else {
                for (start, end) in &span.hot {
                    let end = *end.min(&span.bytes);
                    if *start < end {
                        let at = span.offset;
                        wanted.insert((machine.clone(), blob.clone(), at + start, at + end));
                    }
                }
            }
            let location = Location {
                machine,
                blob,
                offset: span.offset,
                bytes: span.bytes,
                blob_bytes,
            };
            files.insert(name, location);
        }
        let mut hot: HashMap<Arc<str>, Vec<_>> = HashMap::new();
        for (blob, range, handle) in fill_cache(&client, cache, wanted)? {
            hot.entry(blob).or_default().push((range, handle));
        }
        Ok(Self(Arc::new(Shared {
            client,
            meta,
            files,
            synthetic: contents
                .synthetic
                .into_iter()
                .map(|(name, bytes)| (name, OwnedBytes::new(bytes)))
                .collect(),
            hot,
            pages: Mutex::default(),
        })))
    }
}

/// Keep whole files on disk, for data that is read in full. Returned in the order given.
pub(super) fn cached_files(
    client: &DepotClient,
    cache: &Path,
    spans: &[(&str, &FileSpan)],
) -> Result<Vec<OwnedBytes>> {
    let range = |machine: &str, span: &FileSpan| -> Wanted {
        let end = span.offset + span.bytes;
        (machine.into(), span.blob.as_str().into(), span.offset, end)
    };
    let wanted = spans
        .iter()
        .map(|(machine, span)| range(machine, span))
        .collect();
    let filled = fill_cache(client, cache, wanted)?;
    let handles: HashMap<_, _> = filled
        .iter()
        .map(|(blob, range, handle)| ((&**blob, range.start), handle))
        .collect();
    spans
        .iter()
        .map(|(_, span)| {
            let handle = handles[&(span.blob.as_str(), span.offset)];
            Ok(handle.read_bytes(0..handle.len())?)
        })
        .collect()
}

type Wanted = (Arc<str>, Arc<str>, u64, u64);
type CachedRange = (Arc<str>, Range<u64>, Arc<dyn FileHandle>);

pub(super) fn cache_name(blob: &str, start: u64, end: u64) -> String {
    format!("{blob}-{start}-{end}")
}

fn fill_cache(
    client: &DepotClient,
    cache: &Path,
    wanted: BTreeSet<Wanted>,
) -> Result<Vec<CachedRange>> {
    std::fs::create_dir_all(cache)?;
    let cached = |blob: &str, start: u64, end: u64| {
        std::fs::metadata(cache.join(cache_name(blob, start, end)))
            .is_ok_and(|file| file.len() == end - start)
    };
    // Large ranges are split so that they download in parallel too.
    let mut missing = Vec::new();
    let mut chunks = Vec::new();
    for (machine, blob, start, end) in &wanted {
        if cached(blob, *start, *end) {
            continue;
        }
        let file = tempfile::NamedTempFile::new_in(cache)?;
        file.as_file().set_len(end - start)?;
        let mut at = *start;
        while at < *end {
            let next = (*end).min((at / PART_BYTES + 1) * PART_BYTES);
            chunks.push((missing.len(), machine, blob, *start, at..next));
            at = next;
        }
        missing.push((file, cache_name(blob, *start, *end)));
    }
    crate::index::in_parallel(
        PARALLEL_REQUESTS,
        &chunks,
        |(file, machine, blob, start, range)| {
            let bytes = client.read(machine, blob, range.clone())?;
            write_at(missing[*file].0.as_file(), &bytes, range.start - start)?;
            Ok(())
        },
    )?;
    for (file, name) in missing {
        file.persist(cache.join(name))?;
    }
    let mapped = MmapDirectory::open(cache)?;
    wanted
        .into_iter()
        .map(|(_, blob, start, end)| {
            let name = PathBuf::from(cache_name(&blob, start, end));
            Ok((blob, start..end, mapped.get_file_handle(&name)?))
        })
        .collect()
}

#[cfg(unix)]
fn write_at(file: &std::fs::File, bytes: &[u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, bytes, offset)
}

#[cfg(windows)]
fn write_at(file: &std::fs::File, mut bytes: &[u8], mut offset: u64) -> io::Result<()> {
    while !bytes.is_empty() {
        let written = std::os::windows::fs::FileExt::seek_write(file, bytes, offset)?;
        bytes = &bytes[written..];
        offset += written as u64;
    }
    Ok(())
}

/// Drop cached ranges of blobs no machine publishes any more.
pub(super) fn prune_cache(cache: &Path, heads: &[Head]) {
    let live: HashSet<&str> = heads
        .iter()
        .flat_map(|head| head.blobs.keys().map(String::as_str))
        .collect();
    prune(cache, |name| {
        let mut fields = name.rsplitn(3, '-');
        fields.nth(2).is_some_and(|blob| live.contains(blob))
    });
}

/// Drop cached files that are not `live`, and downloads that were given up. Returns the size of
/// everything that is left.
///
/// Recent files stay either way: another process may be downloading them, or may know of a newer
/// snapshot and be about to open them.
pub(super) fn prune(cache: &Path, live: impl Fn(&str) -> bool) -> HashMap<String, u64> {
    let mut left = HashMap::new();
    for entry in std::fs::read_dir(cache).into_iter().flatten().flatten() {
        let Ok(file) = entry.metadata() else {
            continue;
        };
        let name = entry.file_name().to_string_lossy().into_owned();
        let age = file.modified().ok().and_then(|at| at.elapsed().ok());
        let recent = age.is_none_or(|age| age < IN_USE);
        if file.is_dir() {
            continue;
        }
        if live(&name) || recent || std::fs::remove_file(entry.path()).is_err() {
            left.insert(name, file.len());
        }
    }
    left
}

struct DepotFile {
    directory: DepotDirectory,
    location: Location,
}

impl std::fmt::Debug for DepotFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "DepotFile({}+{})",
            self.location.blob, self.location.offset
        )
    }
}

impl HasLen for DepotFile {
    fn len(&self) -> usize {
        self.location.bytes as usize
    }
}

impl FileHandle for DepotFile {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        if range.is_empty() {
            return Ok(OwnedBytes::empty());
        }
        if range.end as u64 > self.location.bytes {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let start = self.location.offset + range.start as u64;
        let end = self.location.offset + range.end as u64;
        let shared = &self.directory.0;
        for (cached, handle) in shared.hot.get(&self.location.blob).into_iter().flatten() {
            if cached.start <= start && end <= cached.end {
                let at = |position: u64| (position - cached.start) as usize;
                return handle.read_bytes(at(start)..at(end));
            }
        }
        shared.read_pages(&self.location, start, end)
    }
}

impl Shared {
    fn read_pages(&self, location: &Location, start: u64, end: u64) -> io::Result<OwnedBytes> {
        let numbers = start / PAGE_BYTES..(end - 1) / PAGE_BYTES + 1;
        let mut pages: HashMap<u64, Arc<[u8]>> = {
            let cache = self.pages.lock().unwrap_or_else(|error| error.into_inner());
            numbers
                .clone()
                .filter_map(|page| Some((page, cache.get(&(location.blob.clone(), page))?.clone())))
                .collect()
        };
        let missing: Vec<u64> = numbers.clone().filter(|n| !pages.contains_key(n)).collect();
        if let (Some(first), Some(last)) = (missing.first(), missing.last()) {
            // One request for the whole gap beats several smaller ones.
            let from = first * PAGE_BYTES;
            let to = ((last + 1) * PAGE_BYTES).min(location.blob_bytes);
            let bytes = self
                .client
                .read(&location.machine, &location.blob, from..to)
                .map_err(|error| io::Error::other(format!("{error:#}")))?;
            let mut cache = self.pages.lock().unwrap_or_else(|error| error.into_inner());
            for (page, chunk) in (*first..).zip(bytes.chunks(PAGE_BYTES as usize)) {
                let chunk: Arc<[u8]> = chunk.into();
                cache.insert((location.blob.clone(), page), chunk.clone());
                pages.insert(page, chunk);
            }
        }
        let mut out = Vec::with_capacity((end - start) as usize);
        for number in numbers {
            let page = &pages[&number];
            let base = number * PAGE_BYTES;
            let from = start.saturating_sub(base) as usize;
            let to = ((end - base) as usize).min(page.len());
            out.extend_from_slice(&page[from..to]);
        }
        Ok(OwnedBytes::new(out))
    }
}

impl std::fmt::Debug for DepotDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DepotDirectory({} files)", self.0.files.len())
    }
}

fn read_only() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "a depot index is read-only",
    )
}

impl Directory for DepotDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        if let Some(bytes) = path.to_str().and_then(|name| self.0.synthetic.get(name)) {
            return Ok(Arc::new(bytes.clone()));
        }
        let location = path
            .to_str()
            .and_then(|name| self.0.files.get(name))
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.into()))?;
        Ok(Arc::new(DepotFile {
            directory: self.clone(),
            location: location.clone(),
        }))
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(path == Path::new("meta.json")
            || path.to_str().is_some_and(|name| {
                self.0.files.contains_key(name) || self.0.synthetic.contains_key(name)
            }))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        if path == Path::new("meta.json") {
            Ok(self.0.meta.clone())
        } else {
            Err(OpenReadError::FileDoesNotExist(path.into()))
        }
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        Err(DeleteError::IoError {
            io_error: Arc::new(read_only()),
            filepath: path.into(),
        })
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        Err(OpenWriteError::IoError {
            io_error: Arc::new(read_only()),
            filepath: path.into(),
        })
    }

    fn atomic_write(&self, _: &Path, _: &[u8]) -> io::Result<()> {
        Err(read_only())
    }

    fn sync_directory(&self) -> io::Result<()> {
        Ok(())
    }

    fn watch(&self, _: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }

    fn acquire_lock(&self, _: &Lock) -> Result<DirectoryLock, LockError> {
        // Published files never change, so readers have nothing to lock out.
        Ok(DirectoryLock::from(Box::new(())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pruning_spares_what_another_process_may_be_about_to_use() {
        let cache = tempfile::tempdir().unwrap();
        let write = |name: &str, age: Duration| {
            let file = std::fs::File::create(cache.path().join(name)).unwrap();
            file.set_len(7).unwrap();
            let at = std::time::SystemTime::now() - age;
            file.set_modified(at).unwrap();
        };
        for name in ["live-0-7", "dead-0-7", ".tmpGivenUp"] {
            write(name, 2 * IN_USE);
        }
        for name in ["newer-0-7", ".tmpInProgress"] {
            write(name, Duration::ZERO);
        }
        std::fs::create_dir(cache.path().join("vectors")).unwrap();
        let left = prune(cache.path(), |name| name == "live-0-7");
        let expected = ["live-0-7", "newer-0-7", ".tmpInProgress"];
        assert_eq!(left, expected.map(|name| (name.to_string(), 7)).into());
        assert!(cache.path().join("vectors").is_dir());
    }
}
