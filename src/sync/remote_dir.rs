//! Read-only Tantivy `Directory` implementations over a published remote index:
//! - **Download mode**: downloads missing segment files (deduplicated by SHA-256) into the
//!   local cache and reads them with local latency.
//! - **Range mode**: loads the generation's zstd `HotcacheBundle` in 1 GET and serves misses
//!   via coalesced 64 KiB ranged GETs on the async Tokio runtime, with bounded in-memory LRU
//!   and on-disk page caches.

use super::SyncCachePaths;
use super::manifest::{IndexFileRef, PublishedIndex};
use super::store::{DEFAULT_RANGE_CONCURRENCY, RemoteStore};
use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::io::{self, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use tantivy::HasLen;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, OwnedBytes, WatchCallback, WatchHandle, WritePtr,
};

/// Whole files up to this size are embedded directly in the generation's hotcache bundle.
pub const HOTCACHE_WHOLE_FILE_MAX: u64 = 256 * 1024;
/// Tail bytes of larger files included in the hotcache bundle so Tantivy footers and
/// term-dictionary/store skip indexes load with zero extra round trips.
pub const HOTCACHE_TAIL_BYTES: u64 = 64 * 1024;
/// Page size for ranged GETs and page caching.
const PAGE_SIZE: u64 = 64 * 1024;
/// Largest single coalesced ranged GET (4 MiB).
const MAX_COALESCED_BYTES: u64 = 4 * 1024 * 1024;
/// Bounded in-memory LRU page cache per opened range directory (128 MiB).
const MEMORY_CACHE_LIMIT: usize = 128 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RemoteIndexMode {
    Auto,
    Download,
    Range,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct RemoteReadStats {
    pub requests: usize,
    pub bytes: u64,
    pub cache_hits: usize,
}

/// Single-GET zstd bundle of small index files and large-file footers.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct HotcacheBundle {
    pub whole_files: BTreeMap<String, Vec<u8>>,
    pub slices: BTreeMap<String, Vec<CachedSlice>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedSlice {
    pub offset: u64,
    pub bytes: Vec<u8>,
}

impl HotcacheBundle {
    pub fn encode(&self) -> Result<(Vec<u8>, u64)> {
        let raw = postcard::to_stdvec(self).context("encode hotcache bundle")?;
        let raw_len = raw.len() as u64;
        let compressed = zstd::encode_all(raw.as_slice(), 3).context("compress hotcache bundle")?;
        Ok((compressed, raw_len))
    }

    pub fn decode(compressed: &[u8]) -> Result<Self> {
        let raw = zstd::decode_all(compressed).context("decompress hotcache bundle")?;
        postcard::from_bytes(&raw).context("decode hotcache bundle")
    }

    fn lookup(&self, name: &str, range: &Range<u64>) -> Option<Vec<u8>> {
        if let Some(whole) = self.whole_files.get(name) {
            let start = range.start as usize;
            let end = range.end as usize;
            if end <= whole.len() {
                return Some(whole[start..end].to_vec());
            }
        }
        if let Some(slices) = self.slices.get(name) {
            for slice in slices {
                let slice_end = slice.offset + slice.bytes.len() as u64;
                if range.start >= slice.offset && range.end <= slice_end {
                    let start = (range.start - slice.offset) as usize;
                    let end = (range.end - slice.offset) as usize;
                    return Some(slice.bytes[start..end].to_vec());
                }
            }
        }
        None
    }
}

/// Open a published remote index in either download or range mode.
pub fn open_remote_directory(
    store: RemoteStore,
    published: &PublishedIndex,
    cache: &SyncCachePaths,
    mode: RemoteIndexMode,
    auto_download_max_bytes: u64,
) -> Result<(Box<dyn Directory>, RemoteIndexMode, Arc<RemoteCounters>)> {
    cache.ensure_dirs()?;
    let chosen = match mode {
        RemoteIndexMode::Auto => {
            if published.total_bytes <= auto_download_max_bytes {
                RemoteIndexMode::Download
            } else {
                RemoteIndexMode::Range
            }
        }
        explicit => explicit,
    };

    let counters = Arc::new(RemoteCounters::default());
    match chosen {
        RemoteIndexMode::Download => {
            let dir = CachedLocalDirectory::download(&store, published, cache, &counters)?;
            Ok((Box::new(dir), RemoteIndexMode::Download, counters))
        }
        RemoteIndexMode::Range | RemoteIndexMode::Auto => {
            let dir = RangeDirectory::open(store, published, cache.clone(), Arc::clone(&counters))?;
            Ok((Box::new(dir), RemoteIndexMode::Range, counters))
        }
    }
}

#[derive(Debug, Default)]
pub struct RemoteCounters {
    requests: AtomicUsize,
    bytes: AtomicU64,
    cache_hits: AtomicUsize,
}

impl RemoteCounters {
    pub fn snapshot(&self) -> RemoteReadStats {
        RemoteReadStats {
            requests: self.requests.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
        }
    }

    fn record_fetch(&self, bytes: usize) {
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn record_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
    }
}

/// Read-only Tantivy directory backed by content-addressed files cached on disk.
#[derive(Clone, Debug)]
struct CachedLocalDirectory {
    files: Arc<HashMap<String, PathBuf>>,
}

impl CachedLocalDirectory {
    fn download(
        store: &RemoteStore,
        published: &PublishedIndex,
        cache: &SyncCachePaths,
        counters: &RemoteCounters,
    ) -> Result<Self> {
        let mut files = HashMap::with_capacity(published.files.len());
        for (name, file_ref) in &published.files {
            validate_filename(name)?;
            let local_path = cache.files.join(&file_ref.sha256);
            if local_path
                .metadata()
                .map(|meta| meta.len() == file_ref.size)
                .unwrap_or(false)
            {
                counters.record_hit();
            } else {
                let bytes = store
                    .get(&file_ref.key)?
                    .ok_or_else(|| anyhow!("missing remote index object {}", file_ref.key))?;
                counters.record_fetch(bytes.len());
                if bytes.len() as u64 != file_ref.size {
                    bail!(
                        "remote index file {name} size mismatch: expected {}, got {}",
                        file_ref.size,
                        bytes.len()
                    );
                }
                let actual = super::sha256_hex(&bytes);
                if actual != file_ref.sha256 {
                    bail!(
                        "remote index file {name} sha256 mismatch: expected {}, got {actual}",
                        file_ref.sha256
                    );
                }
                write_atomic(&cache.files, &local_path, &bytes)?;
            }
            files.insert(name.clone(), local_path);
        }
        Ok(Self {
            files: Arc::new(files),
        })
    }

    fn resolve(&self, path: &Path) -> Result<&PathBuf, OpenReadError> {
        let name = path
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        self.files
            .get(name)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))
    }
}

#[derive(Debug)]
struct LocalCachedFile {
    path: PathBuf,
    len: usize,
}

impl HasLen for LocalCachedFile {
    fn len(&self) -> usize {
        self.len
    }
}

impl FileHandle for LocalCachedFile {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = fs::File::open(&self.path)?;
        file.seek(SeekFrom::Start(range.start as u64))?;
        let mut buf = vec![0u8; range.end - range.start];
        file.read_exact(&mut buf)?;
        Ok(OwnedBytes::new(buf))
    }
}

impl Directory for CachedLocalDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let local = self.resolve(path)?;
        let len = fs::metadata(local)
            .map_err(|error| OpenReadError::wrap_io_error(error, path.to_path_buf()))?
            .len() as usize;
        Ok(Arc::new(LocalCachedFile {
            path: local.clone(),
            len,
        }))
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        Err(DeleteError::IoError {
            io_error: Arc::new(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "remote index directory is read-only",
            )),
            filepath: path.to_path_buf(),
        })
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(self.resolve(path).is_ok())
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        Err(OpenWriteError::IoError {
            io_error: Arc::new(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "remote index directory is read-only",
            )),
            filepath: path.to_path_buf(),
        })
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let local = self.resolve(path)?;
        fs::read(local).map_err(|error| OpenReadError::wrap_io_error(error, path.to_path_buf()))
    }

    fn atomic_write(&self, _path: &Path, _data: &[u8]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "remote index directory is read-only",
        ))
    }

    fn sync_directory(&self) -> io::Result<()> {
        Ok(())
    }

    fn acquire_lock(&self, _lock: &Lock) -> Result<DirectoryLock, LockError> {
        Ok(DirectoryLock::from(Box::new(())))
    }

    fn watch(&self, _callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }
}

/// Read-only Tantivy directory over ranged GETs with hotcache + LRU memory + disk page cache.
#[derive(Clone)]
struct RangeDirectory {
    shared: Arc<RangeShared>,
}

impl std::fmt::Debug for RangeDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeDirectory")
            .field("files", &self.shared.files.len())
            .finish()
    }
}

struct RangeShared {
    store: RemoteStore,
    files: HashMap<String, IndexFileRef>,
    hotcache: HotcacheBundle,
    cache: SyncCachePaths,
    memory: Mutex<PageCache>,
    fetching: Mutex<HashSet<(String, u64)>>,
    fetched: Condvar,
    counters: Arc<RemoteCounters>,
}

impl RangeDirectory {
    fn open(
        store: RemoteStore,
        published: &PublishedIndex,
        cache: SyncCachePaths,
        counters: Arc<RemoteCounters>,
    ) -> Result<Self> {
        let mut files = HashMap::with_capacity(published.files.len());
        for (name, file_ref) in &published.files {
            validate_filename(name)?;
            files.insert(name.clone(), file_ref.clone());
        }

        let hotcache = match &published.hotcache {
            Some(hc) => {
                let local = cache.hotcache.join(format!("{}.zst", hc.sha256));
                let compressed = if let Ok(bytes) = fs::read(&local) {
                    counters.record_hit();
                    bytes
                } else {
                    let bytes = store
                        .get(&hc.key)?
                        .ok_or_else(|| anyhow!("missing remote hotcache {}", hc.key))?;
                    counters.record_fetch(bytes.len());
                    let _ = write_atomic(&cache.hotcache, &local, &bytes);
                    bytes.to_vec()
                };
                HotcacheBundle::decode(&compressed)?
            }
            None => HotcacheBundle::default(),
        };

        Ok(Self {
            shared: Arc::new(RangeShared {
                store,
                files,
                hotcache,
                cache,
                memory: Mutex::new(PageCache::new(MEMORY_CACHE_LIMIT)),
                fetching: Mutex::new(HashSet::new()),
                fetched: Condvar::new(),
                counters,
            }),
        })
    }
}

impl RangeShared {
    fn read_slice(
        &self,
        name: &str,
        file: &IndexFileRef,
        range: Range<u64>,
    ) -> io::Result<Vec<u8>> {
        if range.start >= range.end {
            return Ok(Vec::new());
        }
        if range.end > file.size {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("read {range:?} past end of {name} ({} bytes)", file.size),
            ));
        }

        if let Some(hit) = self.hotcache.lookup(name, &range) {
            self.counters.record_hit();
            return Ok(hit);
        }

        let first_page = range.start / PAGE_SIZE;
        let last_page = (range.end - 1) / PAGE_SIZE;
        let pages = self.load_pages(file, first_page..=last_page)?;

        let mut out = Vec::with_capacity((range.end - range.start) as usize);
        for (idx, page_bytes) in pages.into_iter().enumerate() {
            let page_index = first_page + idx as u64;
            let page_start = page_index * PAGE_SIZE;
            let from = range.start.saturating_sub(page_start) as usize;
            let to = ((range.end - page_start) as usize).min(page_bytes.len());
            out.extend_from_slice(&page_bytes[from..to]);
        }
        Ok(out)
    }

    fn load_pages(
        &self,
        file: &IndexFileRef,
        pages: std::ops::RangeInclusive<u64>,
    ) -> io::Result<Vec<Arc<Vec<u8>>>> {
        let page_ids: Vec<u64> = pages.collect();
        let mut resolved: Vec<Option<Arc<Vec<u8>>>> = page_ids
            .iter()
            .map(|&page| self.cached_page(&file.sha256, page))
            .collect();

        while resolved.iter().any(Option::is_none) {
            let mut claimed = Vec::new();
            let mut awaited = Vec::new();
            {
                let mut fetching = self.fetching.lock().expect("fetching lock");
                for (pos, slot) in resolved.iter_mut().enumerate() {
                    if slot.is_some() {
                        continue;
                    }
                    let key = (file.sha256.clone(), page_ids[pos]);
                    if fetching.contains(&key) {
                        awaited.push(pos);
                    } else if let Some(hit) = self.memory.lock().expect("page cache").get(&key) {
                        self.counters.record_hit();
                        *slot = Some(hit);
                    } else {
                        fetching.insert(key);
                        claimed.push(pos);
                    }
                }
            }

            if !claimed.is_empty() {
                let claim_guard = ClaimGuard {
                    shared: self,
                    keys: claimed
                        .iter()
                        .map(|&pos| (file.sha256.clone(), page_ids[pos]))
                        .collect(),
                };
                let claimed_pages: Vec<u64> = claimed.iter().map(|&pos| page_ids[pos]).collect();
                let fetched = self.fetch_page_runs(file, &claimed_pages);
                drop(claim_guard);
                let mut fetched_map = fetched?;
                for pos in claimed {
                    if let Some(bytes) = fetched_map.remove(&page_ids[pos]) {
                        resolved[pos] = Some(bytes);
                    }
                }
            }

            if !awaited.is_empty() {
                let mut fetching = self.fetching.lock().expect("fetching lock");
                while awaited
                    .iter()
                    .any(|&pos| fetching.contains(&(file.sha256.clone(), page_ids[pos])))
                {
                    fetching = self.fetched.wait(fetching).expect("fetching condvar");
                }
                drop(fetching);
                for pos in awaited {
                    resolved[pos] = self.cached_page(&file.sha256, page_ids[pos]);
                }
            }
        }

        Ok(resolved.into_iter().map(Option::unwrap).collect())
    }

    fn fetch_page_runs(
        &self,
        file: &IndexFileRef,
        pages: &[u64],
    ) -> io::Result<HashMap<u64, Arc<Vec<u8>>>> {
        let max_pages = (MAX_COALESCED_BYTES / PAGE_SIZE).max(1);
        let mut runs: Vec<Range<u64>> = Vec::new();
        for &page in pages {
            match runs.last_mut() {
                Some(run) if run.end == page && run.end - run.start < max_pages => run.end += 1,
                _ => runs.push(page..page + 1),
            }
        }

        let requests: Vec<(String, Range<u64>)> = runs
            .iter()
            .map(|run| {
                let start = run.start * PAGE_SIZE;
                let end = (run.end * PAGE_SIZE).min(file.size);
                (file.key.clone(), start..end)
            })
            .collect();

        let blobs = self
            .store
            .get_ranges_concurrent(requests, DEFAULT_RANGE_CONCURRENCY)
            .map_err(io::Error::other)?;

        let mut map = HashMap::with_capacity(pages.len());
        for (run, blob) in runs.into_iter().zip(blobs) {
            self.counters.record_fetch(blob.len());
            let mut offset = 0usize;
            for page in run {
                let page_start = page * PAGE_SIZE;
                let expected = PAGE_SIZE.min(file.size.saturating_sub(page_start)) as usize;
                let end = (offset + expected).min(blob.len());
                let slice = Arc::new(blob[offset..end].to_vec());
                self.remember_page(&file.sha256, page, Arc::clone(&slice));
                map.insert(page, slice);
                offset = end;
            }
        }
        Ok(map)
    }

    fn cached_page(&self, sha256: &str, page: u64) -> Option<Arc<Vec<u8>>> {
        let key = (sha256.to_string(), page);
        if let Some(hit) = self.memory.lock().expect("page cache").get(&key) {
            self.counters.record_hit();
            return Some(hit);
        }
        let disk_path = self.cache.pages.join(sha256).join(page.to_string());
        let bytes = fs::read(disk_path).ok()?;
        let arc = Arc::new(bytes);
        self.counters.record_hit();
        self.memory
            .lock()
            .expect("page cache")
            .insert(key, Arc::clone(&arc));
        Some(arc)
    }

    fn remember_page(&self, sha256: &str, page: u64, bytes: Arc<Vec<u8>>) {
        let dir = self.cache.pages.join(sha256);
        if fs::create_dir_all(&dir).is_ok() {
            let _ = write_atomic(&dir, &dir.join(page.to_string()), &bytes);
        }
        self.memory
            .lock()
            .expect("page cache")
            .insert((sha256.to_string(), page), bytes);
    }
}

struct ClaimGuard<'a> {
    shared: &'a RangeShared,
    keys: Vec<(String, u64)>,
}

impl Drop for ClaimGuard<'_> {
    fn drop(&mut self) {
        let mut fetching = self.shared.fetching.lock().expect("fetching lock");
        for key in &self.keys {
            fetching.remove(key);
        }
        self.shared.fetched.notify_all();
    }
}

struct PageCache {
    limit: usize,
    bytes: usize,
    entries: HashMap<(String, u64), Arc<Vec<u8>>>,
    order: VecDeque<(String, u64)>,
}

impl PageCache {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            bytes: 0,
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&mut self, key: &(String, u64)) -> Option<Arc<Vec<u8>>> {
        let value = self.entries.get(key).cloned()?;
        // True LRU: touch moves this key to the most-recently-used back of the queue.
        if let Some(pos) = self.order.iter().position(|k| k == key) {
            self.order.remove(pos);
        }
        self.order.push_back(key.clone());
        Some(value)
    }

    fn insert(&mut self, key: (String, u64), value: Arc<Vec<u8>>) {
        if self.entries.contains_key(&key) {
            return;
        }
        self.bytes += value.len();
        self.entries.insert(key.clone(), value);
        self.order.push_back(key);
        while self.bytes > self.limit {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(removed) = self.entries.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(removed.len());
            }
        }
    }
}

struct RangeFileHandle {
    shared: Arc<RangeShared>,
    name: String,
    file: IndexFileRef,
}

impl std::fmt::Debug for RangeFileHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeFileHandle")
            .field("name", &self.name)
            .field("size", &self.file.size)
            .finish()
    }
}

impl HasLen for RangeFileHandle {
    fn len(&self) -> usize {
        self.file.size as usize
    }
}

impl FileHandle for RangeFileHandle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        let bytes =
            self.shared
                .read_slice(&self.name, &self.file, range.start as u64..range.end as u64)?;
        Ok(OwnedBytes::new(bytes))
    }
}

impl Directory for RangeDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let name = path
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        let file = self
            .shared
            .files
            .get(name)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?
            .clone();
        Ok(Arc::new(RangeFileHandle {
            shared: Arc::clone(&self.shared),
            name: name.to_string(),
            file,
        }))
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        Err(DeleteError::IoError {
            io_error: Arc::new(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "remote index directory is read-only",
            )),
            filepath: path.to_path_buf(),
        })
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(path
            .file_name()
            .and_then(|value| value.to_str())
            .is_some_and(|name| self.shared.files.contains_key(name)))
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        Err(OpenWriteError::IoError {
            io_error: Arc::new(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "remote index directory is read-only",
            )),
            filepath: path.to_path_buf(),
        })
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let name = path
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        let file = self
            .shared
            .files
            .get(name)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        self.shared
            .read_slice(name, file, 0..file.size)
            .map_err(|error| OpenReadError::wrap_io_error(error, path.to_path_buf()))
    }

    fn atomic_write(&self, _path: &Path, _data: &[u8]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "remote index directory is read-only",
        ))
    }

    fn sync_directory(&self) -> io::Result<()> {
        Ok(())
    }

    fn acquire_lock(&self, _lock: &Lock) -> Result<DirectoryLock, LockError> {
        Ok(DirectoryLock::from(Box::new(())))
    }

    fn watch(&self, _callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }
}

fn validate_filename(name: &str) -> Result<()> {
    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\', '\0']) {
        bail!("invalid remote index filename {name:?}");
    }
    Ok(())
}

fn write_atomic(dir: &Path, target: &Path, bytes: &[u8]) -> Result<()> {
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    tmp.write_all(bytes)?;
    tmp.persist(target)
        .map_err(|error| error.error)
        .with_context(|| format!("persist {}", target.display()))?;
    Ok(())
}

/// Wrapping `Directory` used at publish time to record the exact byte slices Tantivy reads
/// while opening an index, its segment readers, term-dictionary indexes, store skip indexes,
/// fast fields, and fieldnorms. Those recorded slices are coalesced into [`HotcacheBundle`]
/// so remote range-mode opens require 1 GET instead of guessing footer offsets.
#[derive(Clone)]
pub struct RecordingDirectory {
    inner: Arc<dyn Directory>,
    recorded: Arc<Mutex<BTreeMap<String, Vec<Range<u64>>>>>,
}

impl std::fmt::Debug for RecordingDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingDirectory").finish()
    }
}

impl RecordingDirectory {
    pub fn new(inner: Arc<dyn Directory>) -> Self {
        Self {
            inner,
            recorded: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn record(&self, name: &str, range: Range<u64>) {
        if range.start >= range.end {
            return;
        }
        self.recorded
            .lock()
            .expect("recording lock")
            .entry(name.to_string())
            .or_default()
            .push(range);
    }

    /// Return coalesced recorded slices per filename (merging ranges within 4 KiB of each other).
    pub fn coalesced_ranges(&self) -> BTreeMap<String, Vec<Range<u64>>> {
        let map = self.recorded.lock().expect("recording lock");
        let mut out = BTreeMap::new();
        for (name, ranges) in map.iter() {
            let mut sorted = ranges.clone();
            sorted.sort_by_key(|r| (r.start, r.end));
            let mut merged: Vec<Range<u64>> = Vec::new();
            for r in sorted {
                match merged.last_mut() {
                    Some(last) if r.start <= last.end.saturating_add(4096) => {
                        last.end = last.end.max(r.end);
                    }
                    _ => merged.push(r),
                }
            }
            out.insert(name.clone(), merged);
        }
        out
    }
}

struct RecordingFileHandle {
    inner: Arc<dyn FileHandle>,
    name: String,
    recorder: RecordingDirectory,
}

impl std::fmt::Debug for RecordingFileHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingFileHandle")
            .field("name", &self.name)
            .finish()
    }
}

impl HasLen for RecordingFileHandle {
    fn len(&self) -> usize {
        self.inner.len()
    }
}

impl FileHandle for RecordingFileHandle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.recorder
            .record(&self.name, range.start as u64..range.end as u64);
        self.inner.read_bytes(range)
    }
}

impl Directory for RecordingDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let handle = self.inner.get_file_handle(path)?;
        let name = path
            .file_name()
            .and_then(|v| v.to_str())
            .unwrap_or_default()
            .to_string();
        Ok(Arc::new(RecordingFileHandle {
            inner: handle,
            name,
            recorder: self.clone(),
        }))
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.inner.delete(path)
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.inner.exists(path)
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        self.inner.open_write(path)
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let bytes = self.inner.atomic_read(path)?;
        if let Some(name) = path.file_name().and_then(|v| v.to_str()) {
            self.record(name, 0..bytes.len() as u64);
        }
        Ok(bytes)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        self.inner.atomic_write(path, data)
    }

    fn sync_directory(&self) -> io::Result<()> {
        self.inner.sync_directory()
    }

    fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
        self.inner.acquire_lock(lock)
    }

    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.inner.watch(callback)
    }
}
