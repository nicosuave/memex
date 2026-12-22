//! The current generation's raw files, for copying the index elsewhere.

use super::*;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Mutex;

/// Ranges closer than this are fetched as one.
const HOT_GAP_BYTES: u64 = 16 * 1024;

pub struct PublishedFiles {
    /// Tantivy's `meta.json`.
    pub meta: serde_json::Value,
    pub segments: usize,
    /// File names and sizes, in name order.
    pub files: Vec<(String, u64)>,
    /// Ranges of each file that every search reads.
    pub hot: HotRanges,
    pub(super) index: Index,
    directory: Box<dyn Directory>,
    /// Keeps the generation from being cleaned up while its files are read.
    _lease: GenerationLease,
}

impl PublishedFiles {
    /// Read bytes exactly as stored, including Tantivy's own footer.
    pub fn read(&self, name: &str, range: Range<u64>) -> Result<Vec<u8>> {
        let file = self.directory.get_file_handle(Path::new(name))?;
        Ok(file
            .read_bytes(range.start as usize..range.end as usize)?
            .to_vec())
    }
}

impl SearchIndex {
    /// Only [`PublishedFiles::files`], which is cheap enough to ask for every few seconds.
    pub fn published_sizes(dir: &Path) -> Result<Vec<(String, u64)>> {
        let generation = resolve_current_generation(dir).context("no published index")?;
        let _lease = acquire_generation_lease(&generation)?;
        let root = storage::index_root(&generation);
        let index = Index::open(storage::open_directory(root, &generation)?)?;
        file_sizes(&index, &*storage::open_directory(root, &generation)?)
    }

    pub fn published_files(dir: &Path) -> Result<PublishedFiles> {
        loop {
            let Some(generation) = resolve_current_generation(dir) else {
                bail!(
                    "no published index in {}; run `memex index` first",
                    dir.display()
                );
            };
            match published_generation(&generation) {
                Ok(files) => return Ok(files),
                // A newer generation replaced this one before its lease was held.
                Err(_) if resolve_current_generation(dir).as_ref() != Some(&generation) => {}
                Err(error) => return Err(error),
            }
        }
    }
}

fn published_generation(generation: &Path) -> Result<PublishedFiles> {
    let lease = acquire_generation_lease(generation)?;
    if lease.file.is_none() {
        bail!("this index predates shared segments; run `memex index` to update it");
    }
    let root = storage::index_root(generation);
    let directory = storage::open_directory(root, generation)?;
    let index = Index::open(storage::open_directory(root, generation)?)?;
    let files = file_sizes(&index, &*directory)?;
    let meta = serde_json::from_slice(&directory.atomic_read(Path::new("meta.json"))?)?;
    let hot = hot_ranges(storage::open_directory(root, generation)?, &files)?;
    Ok(PublishedFiles {
        meta,
        segments: index.searchable_segment_metas()?.len(),
        files,
        hot,
        index,
        directory,
        _lease: lease,
    })
}

/// File names and sizes, in name order.
pub(super) fn file_sizes(index: &Index, directory: &dyn Directory) -> Result<Vec<(String, u64)>> {
    let mut files = Vec::new();
    for path in committed_files(index)? {
        let Some(name) = path.to_str() else { continue };
        // Tantivy also lists components a segment does not have.
        if metadata_name(name) || !directory.exists(&path)? {
            continue;
        }
        files.push((
            name.to_string(),
            directory.get_file_handle(&path)?.len() as u64,
        ));
    }
    files.sort();
    Ok(files)
}

fn metadata_name(name: &str) -> bool {
    name.starts_with('.') || name == "meta.json"
}

/// [`hot_ranges`] of an index stored in a plain directory.
pub(crate) fn hot_ranges_in(dir: &Path, files: &[(String, u64)]) -> Result<HotRanges> {
    hot_ranges(Box::new(MmapDirectory::open(dir)?), files)
}

pub(crate) type HotRanges = BTreeMap<String, Vec<(u64, u64)>>;

/// Opening an index and scoring any query reads the same columns, footers and dictionaries.
/// Find them by opening the index and watching.
fn hot_ranges(directory: Box<dyn Directory>, files: &[(String, u64)]) -> Result<HotRanges> {
    let watched = Watched {
        inner: directory.into(),
        reads: Arc::default(),
    };
    let index = Index::open(watched.clone())?;
    let searcher = index.reader()?.searcher();
    let schema = index.schema();
    for segment in searcher.segment_readers() {
        for (field, entry) in schema.fields() {
            if entry.is_indexed() {
                segment.inverted_index(field)?;
            }
        }
        segment.get_store_reader(0)?;
    }
    let mut reads = std::mem::take(&mut *watched.reads.lock().unwrap());
    for (name, bytes) in files {
        if [".fast", ".fieldnorm", ".del"]
            .iter()
            .any(|kind| name.ends_with(kind))
        {
            reads.insert(name.clone(), vec![(0, *bytes)]);
        }
    }
    for ranges in reads.values_mut() {
        ranges.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::new();
        for &(start, end) in ranges.iter() {
            match merged.last_mut() {
                Some(last) if start <= last.1 + HOT_GAP_BYTES => last.1 = last.1.max(end),
                _ => merged.push((start, end)),
            }
        }
        *ranges = merged;
    }
    Ok(reads)
}

type Reads = Arc<Mutex<BTreeMap<String, Vec<(u64, u64)>>>>;

/// A directory that remembers which ranges were read.
#[derive(Clone, Debug)]
struct Watched {
    inner: Arc<dyn Directory>,
    reads: Reads,
}

#[derive(Debug)]
struct WatchedFile {
    name: String,
    inner: Arc<dyn FileHandle>,
    reads: Reads,
}

impl tantivy::HasLen for WatchedFile {
    fn len(&self) -> usize {
        self.inner.len()
    }
}

impl FileHandle for WatchedFile {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<tantivy::directory::OwnedBytes> {
        if !range.is_empty() {
            let mut reads = self.reads.lock().unwrap();
            let ranges = reads.entry(self.name.clone()).or_default();
            ranges.push((range.start as u64, range.end as u64));
        }
        self.inner.read_bytes(range)
    }
}

impl Directory for Watched {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        Ok(Arc::new(WatchedFile {
            name: path.to_string_lossy().into_owned(),
            inner: self.inner.get_file_handle(path)?,
            reads: self.reads.clone(),
        }))
    }
    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.inner.exists(path)
    }
    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        self.inner.atomic_read(path)
    }
    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.inner.delete(path)
    }
    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        self.inner.open_write(path)
    }
    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        self.inner.atomic_write(path, data)
    }
    fn sync_directory(&self) -> io::Result<()> {
        self.inner.sync_directory()
    }
    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.inner.watch(callback)
    }
    fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
        self.inner.acquire_lock(lock)
    }
}
