//! Minimal object-store abstraction over `s3://bucket/prefix`, `file:///path`, and in-memory
//! stores, with built-in HTTP retries, timeouts, streaming multipart uploads, and true async
//! concurrent ranged GETs.

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use futures_util::StreamExt;
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::local::LocalFileSystem;
#[cfg(test)]
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::prefix::PrefixStore;
use object_store::{
    ClientOptions, GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutMode, PutOptions,
    PutPayload, RetryConfig, UpdateVersion,
};
use once_cell::sync::Lazy;
use std::collections::BTreeSet;
use std::future::Future;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use url::Url;

/// Threshold above which uploads stream via multipart upload instead of one request.
const MULTIPART_THRESHOLD: usize = 16 * 1024 * 1024;
/// Streaming part size for multipart uploads.
const MULTIPART_CHUNK: usize = 8 * 1024 * 1024;
/// Default concurrent ranged GETs driven on the async runtime.
pub const DEFAULT_RANGE_CONCURRENCY: usize = 32;

static RUNTIME: Lazy<tokio::runtime::Runtime> = Lazy::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .thread_name("memex-sync-io")
        .build()
        .expect("build memex-sync tokio runtime")
});

/// Run an async future from any thread (including inside an existing Tokio runtime).
pub(crate) fn block_on<F: Future>(future: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        Ok(_) => tokio::task::block_in_place(|| RUNTIME.block_on(future)),
        Err(_) => RUNTIME.block_on(future),
    }
}

/// Parsed remote repository URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteUrl {
    S3 { bucket: String, prefix: String },
    File(PathBuf),
}

impl RemoteUrl {
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            bail!("remote sync URL is empty");
        }
        // Allow bare filesystem paths for convenience on local/NAS setups.
        if !trimmed.contains("://") {
            let path = if let Some(rest) = trimmed.strip_prefix("~/") {
                crate::sources::common::home().join(rest)
            } else {
                PathBuf::from(trimmed)
            };
            return Ok(Self::File(path));
        }

        let parsed = Url::parse(trimmed).with_context(|| format!("parse sync URL {trimmed:?}"))?;
        match parsed.scheme() {
            "s3" => {
                let bucket = parsed
                    .host_str()
                    .filter(|host| !host.is_empty())
                    .ok_or_else(|| anyhow!("s3 URL {trimmed:?} is missing a bucket name"))?
                    .to_string();
                let prefix = parsed.path().trim_matches('/').to_string();
                Ok(Self::S3 { bucket, prefix })
            }
            "file" => {
                let path = parsed
                    .to_file_path()
                    .map_err(|()| anyhow!("invalid file:// URL {trimmed:?}"))?;
                Ok(Self::File(path))
            }
            scheme => bail!(
                "unsupported sync URL scheme {scheme:?} in {trimmed:?}; expected s3:// or file://"
            ),
        }
    }

    pub fn display_url(&self) -> String {
        match self {
            Self::S3 { bucket, prefix } if prefix.is_empty() => format!("s3://{bucket}"),
            Self::S3 { bucket, prefix } => format!("s3://{bucket}/{prefix}"),
            Self::File(path) => format!("file://{}", path.display()),
        }
    }
}

/// One object returned by a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub key: String,
    pub size: u64,
    pub last_modified_ms: i64,
}

/// One directory-style listing level.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listing {
    pub objects: Vec<ListedObject>,
    pub prefixes: Vec<String>,
}

/// Object payload together with its S3/R2 ETag/version for optimistic CAS updates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedObject {
    pub bytes: Bytes,
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

/// Outcome of a conditional compare-and-swap PUT (`If-Match` / `If-None-Match`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CasResult {
    Committed,
    PreconditionFailed,
}

/// Thin synchronous/async facade over `object_store::ObjectStore`.
#[derive(Clone)]
pub struct RemoteStore {
    inner: Arc<dyn ObjectStore>,
    local_root: Option<PathBuf>,
    label: String,
}

impl std::fmt::Debug for RemoteStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteStore")
            .field("label", &self.label)
            .finish()
    }
}

impl RemoteStore {
    /// Open an `s3://` or `file://` store from a URL string.
    pub fn open(url: &str) -> Result<Self> {
        let parsed = RemoteUrl::parse(url)?;
        Self::open_parsed(&parsed)
    }

    pub fn open_parsed(url: &RemoteUrl) -> Result<Self> {
        match url {
            RemoteUrl::File(root) => {
                std::fs::create_dir_all(root)
                    .with_context(|| format!("create local sync directory {}", root.display()))?;
                let fs = LocalFileSystem::new_with_prefix(root)
                    .with_context(|| format!("open local sync directory {}", root.display()))?;
                Ok(Self {
                    inner: Arc::new(fs),
                    local_root: Some(root.clone()),
                    label: url.display_url(),
                })
            }
            RemoteUrl::S3 { bucket, prefix } => {
                let client_options = ClientOptions::new()
                    .with_timeout(Duration::from_secs(60))
                    .with_connect_timeout(Duration::from_secs(10))
                    .with_allow_http(
                        std::env::var("AWS_ALLOW_HTTP")
                            .ok()
                            .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "TRUE")),
                    );
                let retry = RetryConfig {
                    max_retries: 4,
                    retry_timeout: Duration::from_secs(90),
                    ..RetryConfig::default()
                };
                let s3 = AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_client_options(client_options)
                    .with_retry(retry)
                    .with_conditional_put(S3ConditionalPut::ETagMatch)
                    .build()
                    .with_context(|| format!("configure S3 client for bucket {bucket}"))?;
                let store_prefix = StorePath::from(prefix.as_str());
                let inner: Arc<dyn ObjectStore> = if store_prefix.is_root() {
                    Arc::new(s3)
                } else {
                    Arc::new(PrefixStore::new(s3, store_prefix))
                };
                Ok(Self {
                    inner,
                    local_root: None,
                    label: url.display_url(),
                })
            }
        }
    }

    /// Ephemeral in-memory store for unit tests.
    #[cfg(test)]
    pub fn in_memory() -> Self {
        Self {
            inner: Arc::new(InMemory::new()),
            local_root: None,
            label: "memory://test".to_string(),
        }
    }

    pub fn label(&self) -> &str {
        &self.label
    }

    pub fn head_size(&self, key: &str) -> Result<Option<u64>> {
        let path = store_path(key)?;
        let store = Arc::clone(&self.inner);
        block_on(async move {
            match store.head(&path).await {
                Ok(meta) => Ok(Some(meta.size)),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(error) => Err(error).with_context(|| format!("head {key}")),
            }
        })
    }

    pub fn get(&self, key: &str) -> Result<Option<Bytes>> {
        let path = store_path(key)?;
        let store = Arc::clone(&self.inner);
        block_on(async move {
            match store.get(&path).await {
                Ok(result) => {
                    let bytes = result
                        .bytes()
                        .await
                        .with_context(|| format!("read body of {key}"))?;
                    Ok(Some(bytes))
                }
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(error) => Err(error).with_context(|| format!("get {key}")),
            }
        })
    }

    /// Fetch an object together with its ETag/version for conditional CAS updates.
    pub fn get_with_version(&self, key: &str) -> Result<Option<VersionedObject>> {
        if let Some(root) = &self.local_root {
            let file_path = local_cas_path(root, key)?;
            return match std::fs::read(&file_path) {
                Ok(raw) => {
                    let etag = super::sha256_hex(&raw);
                    Ok(Some(VersionedObject {
                        bytes: Bytes::from(raw),
                        e_tag: Some(etag),
                        version: None,
                    }))
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(err) => Err(err).with_context(|| format!("read {key}")),
            };
        }
        let path = store_path(key)?;
        let store = Arc::clone(&self.inner);
        block_on(async move {
            match store.get(&path).await {
                Ok(result) => {
                    let e_tag = result.meta.e_tag.clone();
                    let version = result.meta.version.clone();
                    let bytes = result
                        .bytes()
                        .await
                        .with_context(|| format!("read body of {key}"))?;
                    Ok(Some(VersionedObject {
                        bytes,
                        e_tag,
                        version,
                    }))
                }
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(error) => Err(error).with_context(|| format!("get_with_version {key}")),
            }
        })
    }

    /// Conditional compare-and-swap PUT:
    /// - `expected == None`: succeeds only if the object does not exist (`If-None-Match: *`).
    /// - `expected == Some(v)`: succeeds only if the object's ETag/version still matches (`If-Match`).
    pub fn put_cas(
        &self,
        key: &str,
        bytes: impl Into<Bytes>,
        expected: Option<&VersionedObject>,
    ) -> Result<CasResult> {
        let bytes = bytes.into();
        if let Some(root) = &self.local_root {
            return local_put_cas(root, key, &bytes, expected);
        }
        let path = store_path(key)?;
        let mode = match expected {
            None => PutMode::Create,
            Some(v) => PutMode::Update(UpdateVersion {
                e_tag: v.e_tag.clone(),
                version: v.version.clone(),
            }),
        };
        let store = Arc::clone(&self.inner);
        block_on(async move {
            match store
                .put_opts(&path, PutPayload::from(bytes), PutOptions::from(mode))
                .await
            {
                Ok(_) => Ok(CasResult::Committed),
                Err(
                    object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. },
                ) => Ok(CasResult::PreconditionFailed),
                Err(error) => Err(error).with_context(|| format!("put_cas {key}")),
            }
        })
    }

    pub fn get_range(&self, key: &str, range: Range<u64>) -> Result<Option<Bytes>> {
        if range.start >= range.end {
            return Ok(Some(Bytes::new()));
        }
        let path = store_path(key)?;
        let store = Arc::clone(&self.inner);
        let expected = range.end - range.start;
        block_on(async move {
            let options = GetOptions {
                range: Some(GetRange::Bounded(range.clone())),
                ..Default::default()
            };
            match store.get_opts(&path, options).await {
                Ok(result) => {
                    let bytes = result
                        .bytes()
                        .await
                        .with_context(|| format!("read range {range:?} of {key}"))?;
                    if bytes.len() as u64 != expected {
                        bail!(
                            "short/long ranged read on {key}: expected {expected} bytes, got {}",
                            bytes.len()
                        );
                    }
                    Ok(Some(bytes))
                }
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(error) => Err(error).with_context(|| format!("get_range {key} {range:?}")),
            }
        })
    }

    /// Fetch multiple `(key, range)` slices concurrently directly on the async Tokio runtime
    /// (bounded by `concurrency`), returning results in the exact input order.
    pub fn get_ranges_concurrent(
        &self,
        requests: Vec<(String, Range<u64>)>,
        concurrency: usize,
    ) -> Result<Vec<Bytes>> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let concurrency = concurrency.clamp(1, 64);
        let store = Arc::clone(&self.inner);
        block_on(async move {
            let mut results: Vec<Option<Bytes>> = vec![None; requests.len()];
            let mut stream = futures_util::stream::iter(requests.into_iter().enumerate())
                .map(|(idx, (key, range))| {
                    let store = Arc::clone(&store);
                    async move {
                        if range.start >= range.end {
                            return Ok((idx, Bytes::new()));
                        }
                        let path = store_path(&key)?;
                        let expected = range.end - range.start;
                        let options = GetOptions {
                            range: Some(GetRange::Bounded(range.clone())),
                            ..Default::default()
                        };
                        let response = store
                            .get_opts(&path, options)
                            .await
                            .with_context(|| format!("get_range {key} {range:?}"))?;
                        let bytes = response
                            .bytes()
                            .await
                            .with_context(|| format!("read range {range:?} of {key}"))?;
                        if bytes.len() as u64 != expected {
                            bail!(
                                "ranged read length mismatch on {key}: expected {expected}, got {}",
                                bytes.len()
                            );
                        }
                        Ok::<(usize, Bytes), anyhow::Error>((idx, bytes))
                    }
                })
                .buffer_unordered(concurrency);

            while let Some(item) = stream.next().await {
                let (idx, bytes) = item?;
                results[idx] = Some(bytes);
            }
            Ok(results.into_iter().map(Option::unwrap).collect())
        })
    }

    /// Fetch multiple keys concurrently directly on the async Tokio runtime, preserving order.
    pub fn get_many_concurrent(
        &self,
        keys: Vec<String>,
        concurrency: usize,
    ) -> Result<Vec<Option<Bytes>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let concurrency = concurrency.clamp(1, 64);
        let store = Arc::clone(&self.inner);
        block_on(async move {
            let mut results: Vec<Option<Bytes>> = vec![None; keys.len()];
            let mut stream = futures_util::stream::iter(keys.into_iter().enumerate())
                .map(|(idx, key)| {
                    let store = Arc::clone(&store);
                    async move {
                        let path = store_path(&key)?;
                        let found = match store.get(&path).await {
                            Ok(resp) => Some(
                                resp.bytes()
                                    .await
                                    .with_context(|| format!("read body of {key}"))?,
                            ),
                            Err(object_store::Error::NotFound { .. }) => None,
                            Err(error) => return Err(error).with_context(|| format!("get {key}")),
                        };
                        Ok::<(usize, Option<Bytes>), anyhow::Error>((idx, found))
                    }
                })
                .buffer_unordered(concurrency);

            while let Some(item) = stream.next().await {
                let (idx, bytes) = item?;
                results[idx] = bytes;
            }
            Ok(results)
        })
    }

    /// Check sizes of multiple keys concurrently on the async Tokio runtime, preserving order.
    pub fn head_many_concurrent(
        &self,
        keys: Vec<String>,
        concurrency: usize,
    ) -> Result<Vec<Option<u64>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let concurrency = concurrency.clamp(1, 64);
        let store = Arc::clone(&self.inner);
        block_on(async move {
            let mut results: Vec<Option<u64>> = vec![None; keys.len()];
            let mut stream = futures_util::stream::iter(keys.into_iter().enumerate())
                .map(|(idx, key)| {
                    let store = Arc::clone(&store);
                    async move {
                        let path = store_path(&key)?;
                        let size = match store.head(&path).await {
                            Ok(meta) => Some(meta.size),
                            Err(object_store::Error::NotFound { .. }) => None,
                            Err(error) => return Err(error).with_context(|| format!("head {key}")),
                        };
                        Ok::<(usize, Option<u64>), anyhow::Error>((idx, size))
                    }
                })
                .buffer_unordered(concurrency);

            while let Some(item) = stream.next().await {
                let (idx, size) = item?;
                results[idx] = size;
            }
            Ok(results)
        })
    }

    /// Upload multiple `(key, bytes)` payloads concurrently on the async Tokio runtime.
    pub fn put_many_concurrent(
        &self,
        items: Vec<(String, Bytes)>,
        concurrency: usize,
    ) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let concurrency = concurrency.clamp(1, 32);
        let store = Arc::clone(&self.inner);
        block_on(async move {
            let mut stream = futures_util::stream::iter(items)
                .map(|(key, bytes)| {
                    let store = Arc::clone(&store);
                    async move {
                        let path = store_path(&key)?;
                        store
                            .put(&path, bytes.into())
                            .await
                            .with_context(|| format!("put {key}"))?;
                        Ok::<(), anyhow::Error>(())
                    }
                })
                .buffer_unordered(concurrency);

            while let Some(item) = stream.next().await {
                item?;
            }
            Ok(())
        })
    }

    pub fn put(&self, key: &str, bytes: impl Into<Bytes>) -> Result<()> {
        let path = store_path(key)?;
        let bytes = bytes.into();
        let store = Arc::clone(&self.inner);
        block_on(async move {
            store
                .put(&path, bytes.into())
                .await
                .with_context(|| format!("put {key}"))?;
            Ok(())
        })
    }

    /// Stream chunks from a reader into `key`, automatically using multipart upload for large
    /// payloads so multi-GB index files never need to fit in memory.
    pub fn put_stream<F>(&self, key: &str, total_len: u64, mut read_chunk: F) -> Result<()>
    where
        F: FnMut(u64, usize) -> Result<Bytes>,
    {
        if total_len as usize <= MULTIPART_THRESHOLD {
            let data = if total_len == 0 {
                Bytes::new()
            } else {
                read_chunk(0, total_len as usize)?
            };
            return self.put(key, data);
        }

        let path = store_path(key)?;
        let store = Arc::clone(&self.inner);
        let mut upload = block_on(async {
            store
                .put_multipart(&path)
                .await
                .with_context(|| format!("start multipart upload {key}"))
        })?;

        let mut offset = 0u64;
        while offset < total_len {
            let len = ((total_len - offset) as usize).min(MULTIPART_CHUNK);
            let chunk = match read_chunk(offset, len) {
                Ok(chunk) => chunk,
                Err(error) => {
                    let _ = block_on(upload.abort());
                    return Err(error);
                }
            };
            if let Err(error) = block_on(upload.put_part(chunk.into())) {
                let _ = block_on(upload.abort());
                return Err(error).with_context(|| format!("upload part of {key} at {offset}"));
            }
            offset += len as u64;
        }
        block_on(upload.complete()).with_context(|| format!("complete multipart upload {key}"))?;
        Ok(())
    }

    /// Upload a local file directly, using multipart upload above [`MULTIPART_THRESHOLD`].
    pub fn put_file(&self, key: &str, path: &Path) -> Result<u64> {
        use std::io::Read;
        let mut file =
            std::fs::File::open(path).with_context(|| format!("open {}", path.display()))?;
        let len = file.metadata()?.len();
        self.put_stream(key, len, |_offset, chunk_len| {
            let mut buf = vec![0u8; chunk_len];
            file.read_exact(&mut buf)?;
            Ok(Bytes::from(buf))
        })?;
        Ok(len)
    }

    /// List one delimiter-separated level under `prefix` (like a directory listing).
    pub fn list_level(&self, prefix: &str) -> Result<Listing> {
        let trimmed = prefix.trim_matches('/');
        let path = if trimmed.is_empty() {
            None
        } else {
            Some(store_path(trimmed)?)
        };
        let store = Arc::clone(&self.inner);
        block_on(async move {
            match store.list_with_delimiter(path.as_ref()).await {
                Ok(result) => {
                    let mut objects: Vec<ListedObject> = result
                        .objects
                        .into_iter()
                        .map(|meta| ListedObject {
                            key: meta.location.to_string(),
                            size: meta.size,
                            last_modified_ms: meta.last_modified.timestamp_millis(),
                        })
                        .collect();
                    objects.sort_by(|a, b| a.key.cmp(&b.key));
                    let prefixes: BTreeSet<String> = result
                        .common_prefixes
                        .into_iter()
                        .map(|prefix| prefix.to_string())
                        .collect();
                    Ok(Listing {
                        objects,
                        prefixes: prefixes.into_iter().collect(),
                    })
                }
                Err(object_store::Error::NotFound { .. }) => Ok(Listing::default()),
                Err(error) => Err(error).with_context(|| format!("list {prefix}")),
            }
        })
    }

    /// List every object recursively under `prefix`.
    pub fn list_all(&self, prefix: &str) -> Result<Vec<ListedObject>> {
        let trimmed = prefix.trim_matches('/');
        let path = if trimmed.is_empty() {
            None
        } else {
            Some(store_path(trimmed)?)
        };
        let store = Arc::clone(&self.inner);
        block_on(async move {
            let mut stream = store.list(path.as_ref());
            let mut objects = Vec::new();
            while let Some(item) = stream.next().await {
                match item {
                    Ok(meta) => objects.push(ListedObject {
                        key: meta.location.to_string(),
                        size: meta.size,
                        last_modified_ms: meta.last_modified.timestamp_millis(),
                    }),
                    Err(object_store::Error::NotFound { .. }) => break,
                    Err(error) => return Err(error).with_context(|| format!("list_all {prefix}")),
                }
            }
            objects.sort_by(|a, b| a.key.cmp(&b.key));
            Ok(objects)
        })
    }

    pub fn delete(&self, key: &str) -> Result<()> {
        let path = store_path(key)?;
        let store = Arc::clone(&self.inner);
        block_on(async move {
            match store.delete(&path).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(error) => Err(error).with_context(|| format!("delete {key}")),
            }
        })
    }

    /// Delete every object under `prefix`, returning the count deleted.
    pub fn delete_prefix(&self, prefix: &str) -> Result<usize> {
        let objects = self.list_all(prefix)?;
        let count = objects.len();
        for object in objects {
            self.delete(&object.key)?;
        }
        Ok(count)
    }
}

fn store_path(key: &str) -> Result<StorePath> {
    StorePath::parse(key).with_context(|| format!("invalid object key {key:?}"))
}

fn local_cas_path(root: &Path, key: &str) -> Result<PathBuf> {
    let parsed = store_path(key)?;
    let mut path = root.to_path_buf();
    for part in parsed.parts() {
        path.push(part.as_ref());
    }
    Ok(path)
}

fn local_put_cas(
    root: &Path,
    key: &str,
    bytes: &[u8],
    expected: Option<&VersionedObject>,
) -> Result<CasResult> {
    use std::io::Write;
    let target = local_cas_path(root, key)?;
    let parent = target
        .parent()
        .ok_or_else(|| anyhow!("missing parent directory for {key}"))?;
    std::fs::create_dir_all(parent)?;
    let lock_path = parent.join(".cas.lock");
    let lock_file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .with_context(|| format!("open CAS lock {}", lock_path.display()))?;
    lock_file
        .lock()
        .with_context(|| format!("lock {}", lock_path.display()))?;

    let current_etag = match std::fs::read(&target) {
        Ok(raw) => Some(super::sha256_hex(&raw)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => return Err(err).with_context(|| format!("read {key} during CAS")),
    };

    match (expected, current_etag.as_deref()) {
        (None, Some(_)) => return Ok(CasResult::PreconditionFailed),
        (Some(exp), cur) if exp.e_tag.as_deref() != cur => {
            return Ok(CasResult::PreconditionFailed);
        }
        _ => {}
    }

    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(&target)
        .map_err(|e| anyhow!("persist CAS target {}: {}", target.display(), e.error))?;
    Ok(CasResult::Committed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_s3_and_file_urls() {
        assert_eq!(
            RemoteUrl::parse("s3://my-bucket/team~archive/memex/").unwrap(),
            RemoteUrl::S3 {
                bucket: "my-bucket".into(),
                prefix: "team~archive/memex".into()
            }
        );
        assert_eq!(
            RemoteUrl::parse("s3://my-bucket").unwrap(),
            RemoteUrl::S3 {
                bucket: "my-bucket".into(),
                prefix: String::new()
            }
        );
        assert!(RemoteUrl::parse("https://example.com/bucket").is_err());
    }

    #[test]
    fn round_trips_put_range_list_and_delete_on_local_store() {
        let dir = tempfile::tempdir().unwrap();
        let store = RemoteStore::open_parsed(&RemoteUrl::File(dir.path().to_path_buf())).unwrap();
        store
            .put("machines/m1/manifest.json", b"hello world".as_slice())
            .unwrap();
        assert_eq!(
            store.head_size("machines/m1/manifest.json").unwrap(),
            Some(11)
        );
        assert_eq!(
            store.get_range("machines/m1/manifest.json", 6..11).unwrap(),
            Some(Bytes::from_static(b"world"))
        );
        let batch = store
            .get_ranges_concurrent(
                vec![
                    ("machines/m1/manifest.json".into(), 0..5),
                    ("machines/m1/manifest.json".into(), 6..11),
                ],
                4,
            )
            .unwrap();
        assert_eq!(
            batch,
            vec![Bytes::from_static(b"hello"), Bytes::from_static(b"world")]
        );

        let level = store.list_level("machines").unwrap();
        assert_eq!(level.prefixes, vec!["machines/m1".to_string()]);
        assert_eq!(store.delete_prefix("machines/m1").unwrap(), 1);
        assert_eq!(store.head_size("machines/m1/manifest.json").unwrap(), None);
    }

    #[test]
    fn cas_enforces_create_and_etag_match_on_local_and_memory_stores() {
        let dir = tempfile::tempdir().unwrap();
        let stores = [
            RemoteStore::open_parsed(&RemoteUrl::File(dir.path().to_path_buf())).unwrap(),
            RemoteStore::in_memory(),
        ];
        for store in stores {
            assert_eq!(
                store
                    .put_cas("index/CURRENT.json", b"v1".as_slice(), None)
                    .unwrap(),
                CasResult::Committed
            );
            // Second create fails because key now exists.
            assert_eq!(
                store
                    .put_cas("index/CURRENT.json", b"v1b".as_slice(), None)
                    .unwrap(),
                CasResult::PreconditionFailed
            );
            let v1 = store
                .get_with_version("index/CURRENT.json")
                .unwrap()
                .unwrap();
            assert_eq!(v1.bytes.as_ref(), b"v1");
            // Update with matching ETag succeeds.
            assert_eq!(
                store
                    .put_cas("index/CURRENT.json", b"v2".as_slice(), Some(&v1))
                    .unwrap(),
                CasResult::Committed
            );
            // Stale ETag fails with PreconditionFailed.
            assert_eq!(
                store
                    .put_cas("index/CURRENT.json", b"v3".as_slice(), Some(&v1))
                    .unwrap(),
                CasResult::PreconditionFailed
            );
            let v2 = store
                .get_with_version("index/CURRENT.json")
                .unwrap()
                .unwrap();
            assert_eq!(v2.bytes.as_ref(), b"v2");
        }
    }
}
