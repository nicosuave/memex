//! A read-only Tantivy directory over blobs in a depot.
//!
//! A search fetches what it reads in [`Pages`]. Other questions first download the ranges that
//! opening an index and scoring any query read ("hot"), which are then memory-mapped. Neither
//! goes stale, because blobs are immutable.

use super::client::{DepotClient, GAP_BYTES, PARALLEL_REQUESTS};
use super::pages::{Pages, StoredBlob};
use crate::index::RemoteDirectory;
use anyhow::Result;
use memex_depot::{FileSpan, Head, PART_BYTES};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::task::Poll;
use std::time::Duration;
use tantivy::HasLen;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, MmapDirectory, OwnedBytes, WatchCallback,
    WatchHandle, WritePtr,
};

/// Blobs up to this size are cached whole: one request instead of several.
const WHOLE_BLOB_BYTES: u64 = 1024 * 1024;
/// Longer than any request can take.
const IN_USE: Duration = Duration::from_secs(15 * 60);

type CachedSpan = (Range<u64>, Arc<dyn FileHandle>);

#[derive(Clone)]
pub(super) struct DepotDirectory {
    shared: Arc<Shared>,
    /// Stands for the stored records of every segment, for a reader that only ranks.
    stub_store: Option<OwnedBytes>,
}

struct Shared {
    client: DepotClient,
    cache: PathBuf,
    meta: Vec<u8>,
    files: HashMap<String, Location>,
    synthetic: HashMap<String, OwnedBytes>,
    /// Ranges on disk of each blob, by blob key.
    hot: RwLock<HashMap<Arc<str>, Vec<CachedSpan>>>,
    pages: Arc<Pages>,
}

#[derive(Clone)]
struct Location {
    blob: Arc<StoredBlob>,
    offset: u64,
    bytes: u64,
    /// Published hot ranges, in the blob.
    hot: Vec<Range<u64>>,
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
    pub fn open(
        client: &DepotClient,
        cache: &Path,
        pages: Arc<Pages>,
        contents: Contents,
    ) -> Result<Self> {
        let meta = contents.meta_json()?;
        let mut files = HashMap::new();
        for (name, placed) in contents.files {
            let Placed {
                machine,
                span,
                blob_bytes,
            } = placed;
            let hot = span
                .hot
                .iter()
                .map(|(start, end)| span.offset + start..span.offset + (*end).min(span.bytes))
                .filter(|range| !range.is_empty());
            let location = Location {
                blob: Arc::new(StoredBlob {
                    machine,
                    name: span.blob.as_str().into(),
                    bytes: blob_bytes,
                }),
                offset: span.offset,
                bytes: span.bytes,
                hot: hot.collect(),
            };
            files.insert(name, location);
        }
        let directory = Self {
            shared: Arc::new(Shared {
                client: client.clone(),
                cache: cache.to_path_buf(),
                meta,
                files,
                synthetic: contents
                    .synthetic
                    .into_iter()
                    .map(|(name, bytes)| (name, OwnedBytes::new(bytes)))
                    .collect(),
                hot: RwLock::default(),
                pages,
            }),
            stub_store: None,
        };
        let on_disk = directory
            .hot_ranges()
            .into_iter()
            .filter(|(_, blob, start, end)| is_cached(cache, blob, *start, *end))
            .collect();
        directory.map_hot(on_disk)?;
        Ok(directory)
    }

    pub fn with_stub_store(&self, store: Vec<u8>) -> Self {
        Self {
            shared: self.shared.clone(),
            stub_store: Some(OwnedBytes::new(store)),
        }
    }

    fn hot_ranges(&self) -> BTreeSet<Wanted> {
        let mut wanted = BTreeSet::new();
        for location in self.shared.files.values() {
            let blob = &location.blob;
            let mut want = |start, end| {
                wanted.insert((blob.machine.clone(), blob.name.clone(), start, end));
            };
            if blob.bytes <= WHOLE_BLOB_BYTES {
                want(0, blob.bytes);
            } else {
                location.hot.iter().for_each(|hot| want(hot.start, hot.end));
            }
        }
        wanted
    }

    /// Download those of the ranges that are not on disk yet.
    fn map_hot(&self, wanted: BTreeSet<Wanted>) -> Result<()> {
        let mut hot: HashMap<Arc<str>, Vec<_>> = HashMap::new();
        for (blob, range, handle) in fill_cache(&self.shared.client, &self.shared.cache, wanted)? {
            hot.entry(blob).or_default().push((range, handle));
        }
        *self.shared.hot.write().unwrap_or_else(|e| e.into_inner()) = hot;
        Ok(())
    }
}

impl RemoteDirectory for DepotDirectory {
    fn start_awaited(&self) {
        self.shared.pages.start_awaited();
    }

    fn arrivals(&self) -> u64 {
        self.shared.pages.arrivals()
    }

    fn wait(&self, seen: u64) -> Result<()> {
        self.shared.pages.wait(seen)
    }

    fn fetch_hot(&self) -> Result<()> {
        self.map_hot(self.hot_ranges())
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

fn is_cached(cache: &Path, blob: &str, start: u64, end: u64) -> bool {
    std::fs::metadata(cache.join(cache_name(blob, start, end)))
        .is_ok_and(|file| file.len() == end - start)
}

struct Request<'a> {
    machine: &'a Arc<str>,
    blob: &'a Arc<str>,
    range: Range<u64>,
    /// Which file each piece of the range goes to, where in the blob that file starts, and the
    /// piece.
    pieces: Vec<(usize, u64, Range<u64>)>,
}

fn fill_cache(
    client: &DepotClient,
    cache: &Path,
    wanted: BTreeSet<Wanted>,
) -> Result<Vec<CachedRange>> {
    std::fs::create_dir_all(cache)?;
    // Large ranges are split so that they download in parallel too, and near ones share a request.
    let mut missing = Vec::new();
    let mut requests: Vec<Request> = Vec::new();
    for (machine, blob, start, end) in &wanted {
        if is_cached(cache, blob, *start, *end) {
            continue;
        }
        let file = tempfile::NamedTempFile::new_in(cache)?;
        file.as_file().set_len(end - start)?;
        let mut at = *start;
        while at < *end {
            let part = at / PART_BYTES;
            let next = (*end).min((part + 1) * PART_BYTES);
            let piece = (missing.len(), *start, at..next);
            match requests.last_mut() {
                Some(last)
                    if (last.machine, last.blob) == (machine, blob)
                        && last.range.start / PART_BYTES == part
                        && at <= last.range.end + GAP_BYTES =>
                {
                    last.range.end = last.range.end.max(next);
                    last.pieces.push(piece);
                }
                _ => requests.push(Request {
                    machine,
                    blob,
                    range: at..next,
                    pieces: vec![piece],
                }),
            }
            at = next;
        }
        missing.push((file, cache_name(blob, *start, *end)));
    }
    crate::index::in_parallel(PARALLEL_REQUESTS, &requests, |request| {
        let bytes = client.read(request.machine, request.blob, request.range.clone())?;
        for (file, start, piece) in &request.pieces {
            let at = |position: u64| (position - request.range.start) as usize;
            let piece_bytes = &bytes[at(piece.start)..at(piece.end)];
            write_at(missing[*file].0.as_file(), piece_bytes, piece.start - start)?;
        }
        Ok(())
    })?;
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
pub(super) fn read_at(file: &std::fs::File, bytes: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, bytes, offset)
}

#[cfg(windows)]
pub(super) fn read_at(
    file: &std::fs::File,
    mut bytes: &mut [u8],
    mut offset: u64,
) -> io::Result<()> {
    while !bytes.is_empty() {
        let read = std::os::windows::fs::FileExt::seek_read(file, bytes, offset)?;
        if read == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        bytes = &mut bytes[read..];
        offset += read as u64;
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn write_at(file: &std::fs::File, bytes: &[u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, bytes, offset)
}

#[cfg(windows)]
pub(super) fn write_at(file: &std::fs::File, mut bytes: &[u8], mut offset: u64) -> io::Result<()> {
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
    shared: Arc<Shared>,
    location: Location,
}

impl std::fmt::Debug for DepotFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "DepotFile({}+{})",
            self.location.blob.name, self.location.offset
        )
    }
}

impl HasLen for DepotFile {
    fn len(&self) -> usize {
        self.location.bytes as usize
    }
}

impl DepotFile {
    /// Where `range` is in the blob.
    fn in_blob(&self, range: &Range<usize>) -> io::Result<Range<u64>> {
        if range.end as u64 > self.location.bytes {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let offset = self.location.offset;
        Ok(offset + range.start as u64..offset + range.end as u64)
    }

    /// What to fetch when `wanted` is missing. Opening a field reads a hot range in steps.
    fn around(&self, wanted: &Range<u64>) -> Range<u64> {
        if self.location.blob.bytes <= WHOLE_BLOB_BYTES {
            return 0..self.location.blob.bytes;
        }
        let hot = self.location.hot.iter();
        // These are hot as a whole, but a query needs few of their fields.
        let whole = |hot: &&Range<u64>| hot.end - hot.start == self.location.bytes;
        hot.filter(|hot| !whole(hot))
            .find(|hot| hot.start <= wanted.start && wanted.end <= hot.end)
            .unwrap_or(wanted)
            .clone()
    }
}

impl Shared {
    fn read_hot(&self, location: &Location, wanted: &Range<u64>) -> Option<io::Result<OwnedBytes>> {
        if wanted.is_empty() {
            return Some(Ok(OwnedBytes::empty()));
        }
        let hot = self.hot.read().unwrap_or_else(|e| e.into_inner());
        let (cached, handle) = hot
            .get(&location.blob.name)?
            .iter()
            .find(|(cached, _)| cached.start <= wanted.start && wanted.end <= cached.end)?;
        let at = |position: u64| (position - cached.start) as usize;
        Some(handle.read_bytes(at(wanted.start)..at(wanted.end)))
    }
}

impl FileHandle for DepotFile {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        let wanted = self.in_blob(&range)?;
        if let Some(bytes) = self.shared.read_hot(&self.location, &wanted) {
            return bytes;
        }
        let around = self.around(&wanted);
        let pages = &self.shared.pages;
        pages.read(&self.location.blob, wanted, &around)
    }

    // Written out as `async_trait` declares it.
    fn read_bytes_async<'file, 'read>(
        &'file self,
        range: Range<usize>,
    ) -> Pin<Box<dyn Future<Output = io::Result<OwnedBytes>> + Send + 'read>>
    where
        'file: 'read,
        Self: 'read,
    {
        Box::pin(std::future::poll_fn(move |_| {
            let wanted = self.in_blob(&range)?;
            if let Some(bytes) = self.shared.read_hot(&self.location, &wanted) {
                return Poll::Ready(bytes);
            }
            let around = self.around(&wanted);
            let pages = &self.shared.pages;
            match pages.read_or_await(&self.location.blob, wanted, &around) {
                Some(bytes) => Poll::Ready(Ok(bytes)),
                None => Poll::Pending,
            }
        }))
    }
}

impl std::fmt::Debug for DepotDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DepotDirectory({} files)", self.shared.files.len())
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
        if let Some(bytes) = path
            .to_str()
            .and_then(|name| self.shared.synthetic.get(name))
        {
            return Ok(Arc::new(bytes.clone()));
        }
        if let Some(stub) = &self.stub_store
            && path.extension().is_some_and(|kind| kind == "store")
        {
            return Ok(Arc::new(stub.clone()));
        }
        let location = path
            .to_str()
            .and_then(|name| self.shared.files.get(name))
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.into()))?;
        Ok(Arc::new(DepotFile {
            shared: self.shared.clone(),
            location: location.clone(),
        }))
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(path == Path::new("meta.json")
            || path.to_str().is_some_and(|name| {
                self.shared.files.contains_key(name) || self.shared.synthetic.contains_key(name)
            }))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        if path == Path::new("meta.json") {
            Ok(self.shared.meta.clone())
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
