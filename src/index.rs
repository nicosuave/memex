#[cfg(test)]
mod cleanup_tests;
mod compaction;
#[cfg(test)]
mod docstore_tests;
mod filtered;
mod passage;
mod proximity;
mod published;
pub(crate) mod reclaim_backoff;
mod remote;
mod storage;

pub(crate) use compaction::MIN_RECLAIM_BYTES;
pub(crate) use filtered::{PublishedSegment, RewrittenSegment, StoredTexts};
pub use published::PublishedFiles;
pub(crate) use published::{HotRanges, hot_ranges_in};
pub(crate) use remote::{RemoteDirectory, deletion_list, in_parallel, merge_all, stub_store};

use crate::state::SessionScope;
use crate::tokenizer;
use crate::types::{Record, RecordLinks, SourceFilter};
use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::ops::Bound;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};
use tantivy::SegmentId;
use tantivy::collector::{Collector, Count, SegmentCollector, TopDocs};
use tantivy::columnar::StrColumn;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, MmapDirectory, WatchCallback, WatchHandle, WritePtr,
};
use tantivy::index::IndexSettings;
use tantivy::merge_policy::NoMergePolicy;
use tantivy::query::{
    AllQuery, BooleanQuery, BoostQuery, ConstScoreQuery, EmptyQuery, Occur, Query, RangeQuery,
    TermQuery,
};
use tantivy::schema::Value;
use tantivy::schema::{
    FAST, Field, INDEXED, IndexRecordOption, STORED, STRING, Schema, SchemaBuilder,
    TextFieldIndexing, TextOptions,
};
use tantivy::store::{Compressor, StoreReader, ZstdCompressor};
use tantivy::{
    DocAddress, DocId, Index, IndexReader, IndexWriter, Order, ReloadPolicy, Score, Searcher,
    SegmentReader, TantivyDocument, Term,
};

pub(crate) mod context;

#[derive(Clone)]
pub struct IndexFields {
    /// Optional for reading generations built before transcript presentation metadata.
    pub reader_metadata: Option<Field>,
    /// Present in indexes created after canonical record lookup was introduced. Older indexes
    /// remain readable and use a scoped stored-record fallback until they are rebuilt.
    pub canonical_record_id: Option<Field>,
    pub doc_id: Field,
    pub ts: Field,
    pub project: Field,
    pub session_id: Field,
    pub turn_id: Field,
    pub role: Field,
    pub text: Field,
    pub source: Option<Field>,
    pub tool_name: Field,
    pub tool_input: Field,
    pub tool_output: Field,
    pub event_id: Field,
    pub parent_event_id: Field,
    pub logical_parent_event_id: Field,
    pub parent_session_id: Field,
    pub thread_source: Field,
    pub conversation_kind: Field,
    pub parent_tool_use_id: Field,
    pub source_tool_use_id: Field,
    pub source_tool_assistant_uuid: Field,
    pub source_path: Field,
}

#[derive(Clone)]
pub struct SearchIndex {
    pub index: Index,
    pub fields: IndexFields,
    snapshot_version: String,
    writable: bool,
    pending_generation: Option<Arc<PendingGeneration>>,
    _generation_lease: Option<Arc<GenerationLease>>,
    defer_merges: bool,
    bulk_rebuild: bool,
    shared_reader: Arc<OnceLock<IndexReader>>,
    /// Set if reads go over the network.
    remote: Option<Arc<remote::Remote>>,
}

const GENERATIONS_DIR: &str = "generations";
const CURRENT_FILE: &str = "CURRENT";
const GENERATION_LEASE_FILE: &str = ".lease";
/// A rebuild of at most this much source indexes on one thread.
const SMALL_INGEST_MAX_BYTES: u64 = 1024 * 1024;
/// Rebuild arena across tantivy's indexing threads; bigger arenas flush fewer, larger segments.
const REBUILD_MEMORY_BUDGET_BYTES: usize = 1 << 30;
/// New source bytes per indexing worker of a refresh. Every worker that receives a record
/// publishes its own segment, and one worker indexes this much as fast as tantivy's eight
/// (measured on local transcripts), so a refresh gets a further worker per this much input.
const INGEST_BYTES_PER_WRITER_THREAD: u64 = 8 * 1024 * 1024;
/// Arena shared by a refresh's indexing workers when there is more than one.
const INGEST_MEMORY_BUDGET_BYTES: usize = 256_000_000;
/// Uncompressed bytes per document-store block. Every record read decompresses a whole block.
const DOCSTORE_BLOCK_BYTES: usize = 16 * 1024;
/// Tantivy's own cap on indexing threads.
const MAX_INGEST_WRITER_THREADS: usize = 8;
const CONTINUOUS_MAX_SEGMENTS: usize = 4096;
/// Small-segment count above which a refresh that added records schedules background compaction.
pub const SEARCH_REFRESH_COMPACTION_SMALL_SEGMENTS: usize = 8;
/// Largest segments that background compaction always leaves alone.
pub const COMPACTION_RETAINED_SEGMENTS: usize = 3;
/// A segment holding at least this share of the corpus is never folded by background
/// compaction. Among the remaining segments, only similarly sized peers merge.
const COMPACTION_SMALL_SEGMENT_SHARE: f64 = 0.05;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GenerationGcReport {
    pub generations_removed: usize,
    pub abandoned_workdirs_removed: usize,
    pub legacy_files_removed: usize,
    pub shared_files_removed: usize,
    pub dry_run: bool,
}

#[derive(Debug)]
struct GenerationLease {
    file: Option<File>,
}

#[derive(Debug)]
struct PendingGeneration {
    index_root: PathBuf,
    staging_dir: PathBuf,
    generation_name: String,
    requires_initial_publication: bool,
    published: AtomicBool,
    _staging_lease: Arc<GenerationLease>,
    directory: storage::SharedDirectory,
    cleanup: StagingCleanup,
}

#[derive(Debug)]
struct StagingCleanup {
    staging_dir: PathBuf,
    final_dir: PathBuf,
    segment_owner: PathBuf,
    finalized: AtomicBool,
}

impl StagingCleanup {
    fn finalize(&self) -> Result<()> {
        storage::publish_staging_generation(&self.staging_dir, &self.final_dir)?;
        self.finalized.store(true, AtomicOrdering::Release);
        Ok(())
    }
}

impl Drop for StagingCleanup {
    fn drop(&mut self) {
        // A finalized generation may have handed this owner to later generations,
        // even if a publication step failed or GC removed its own final directory.
        if self.staging_dir.exists()
            && fs::remove_dir_all(&self.staging_dir).is_ok()
            && !*self.finalized.get_mut()
        {
            let _ = fs::remove_dir_all(&self.segment_owner);
        }
    }
}

#[derive(Debug)]
pub(crate) struct IndexCompatibilityError(String);

impl std::fmt::Display for IndexCompatibilityError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for IndexCompatibilityError {}

/// Tantivy normally takes a metadata lock every time it opens segment readers so its own
/// garbage collector cannot remove a segment concurrently. Published generations are immutable,
/// so Tantivy cannot remove their segments and the lock is unnecessary for sealed readers.
#[derive(Clone, Debug)]
struct SealedDirectory {
    directory: MmapDirectory,
    _generation_lease: Option<Arc<GenerationLease>>,
}

impl Directory for SealedDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        self.directory.get_file_handle(path)
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.directory.delete(path)
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.directory.exists(path)
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        self.directory.open_write(path)
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        self.directory.atomic_read(path)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        self.directory.atomic_write(path, data)
    }

    fn sync_directory(&self) -> io::Result<()> {
        self.directory.sync_directory()
    }

    fn acquire_lock(&self, _lock: &Lock) -> Result<DirectoryLock, LockError> {
        Ok(DirectoryLock::from(Box::new(())))
    }

    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.directory.watch(callback)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IndexRevision {
    pub(crate) opstamp: u64,
    pub(crate) segments: Vec<(String, Option<u64>)>,
}

#[derive(Debug, Clone)]
pub struct QueryOptions {
    pub query: String,
    pub project: Option<String>,
    /// Roles a record may carry to match; empty matches every role.
    pub roles: Vec<String>,
    pub tool: Option<String>,
    pub session_id: Option<String>,
    /// Exact session identities allowed by an external scope such as `--cwd`.
    /// `Some([])` intentionally matches no records.
    pub session_scope: Option<Vec<SessionScopeKey>>,
    pub source: Option<crate::types::SourceFilter>,
    pub since: Option<u64>,
    pub until: Option<u64>,
    pub limit: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampOrder {
    Newest,
    Oldest,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SessionScopeKey {
    pub source: crate::types::SourceKind,
    pub session_id: String,
    pub source_path: String,
}

pub(crate) type SessionScopeIdentity = (crate::types::SourceKind, String, String);

struct DocIdCollector;

struct DocIdSegmentCollector {
    doc_ids: Arc<dyn tantivy::columnar::ColumnValues<u64>>,
    matches: Vec<u64>,
}

impl Collector for DocIdCollector {
    type Fruit = HashSet<u64>;
    type Child = DocIdSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: u32,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(DocIdSegmentCollector {
            doc_ids: segment
                .fast_fields()
                .u64("doc_id")?
                // Preserve the missing-value behavior of the former ascending TopDocs collector.
                .first_or_default_col(u64::MAX),
            matches: Vec::new(),
        })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, segment_fruits: Vec<Vec<u64>>) -> tantivy::Result<Self::Fruit> {
        // Buffer only IDs so the final set can be sized once, without a count query
        // or growing and then rehashing a separate set for every segment.
        let count = segment_fruits.iter().map(Vec::len).sum();
        let mut matches = HashSet::with_capacity(count);
        for segment in segment_fruits {
            matches.extend(segment);
        }
        Ok(matches)
    }
}

impl SegmentCollector for DocIdSegmentCollector {
    type Fruit = Vec<u64>;

    fn collect(&mut self, doc: DocId, _score: Score) {
        self.matches.push(self.doc_ids.get_val(doc));
    }

    fn harvest(self) -> Self::Fruit {
        self.matches
    }
}

/// Filter exact session identities before TopDocs truncation without building
/// a Boolean query with thousands of session alternatives.
struct ScopedCollector<'a, C> {
    inner: C,
    scopes: &'a [SessionScopeKey],
}

struct ScopedSegmentCollector<C> {
    inner: C,
    columns: Option<(StrColumn, StrColumn, StrColumn)>,
    allowed: HashSet<(u64, u64, u64)>,
}

impl<C: Collector> Collector for ScopedCollector<'_, C> {
    type Fruit = C::Fruit;
    type Child = ScopedSegmentCollector<C::Child>;

    fn for_segment(&self, id: u32, segment: &SegmentReader) -> tantivy::Result<Self::Child> {
        let fast = segment.fast_fields();
        let columns = match (
            fast.str("source")?,
            fast.str("session_id")?,
            fast.str("source_path")?,
        ) {
            (Some(source), Some(session), Some(path)) => Some((source, session, path)),
            _ => None,
        };
        let mut allowed = HashSet::new();
        if let Some((source, session, path)) = &columns {
            for key in self.scopes {
                if let (Some(source), Some(session), Some(path)) = (
                    source.dictionary().term_ord(key.source.storage_label())?,
                    session.dictionary().term_ord(&key.session_id)?,
                    path.dictionary().term_ord(&key.source_path)?,
                ) {
                    allowed.insert((source, session, path));
                }
            }
        }
        Ok(ScopedSegmentCollector {
            inner: self.inner.for_segment(id, segment)?,
            columns,
            allowed,
        })
    }

    fn requires_scoring(&self) -> bool {
        self.inner.requires_scoring()
    }

    fn merge_fruits(
        &self,
        fruits: Vec<<C::Child as SegmentCollector>::Fruit>,
    ) -> tantivy::Result<Self::Fruit> {
        self.inner.merge_fruits(fruits)
    }
}

impl<C: SegmentCollector> SegmentCollector for ScopedSegmentCollector<C> {
    type Fruit = C::Fruit;

    fn collect(&mut self, doc: DocId, score: Score) {
        if let Some((source, session, path)) = &self.columns
            && let (Some(source), Some(session), Some(path)) = (
                source.ords().first(doc),
                session.ords().first(doc),
                path.ords().first(doc),
            )
            && self.allowed.contains(&(source, session, path))
        {
            self.inner.collect(doc, score);
        }
    }

    fn harvest(self) -> Self::Fruit {
        self.inner.harvest()
    }
}

struct SessionScopeCollector {
    fields: IndexFields,
    fast_session_identity: bool,
}

enum SessionScopeSegmentCollector {
    Fast {
        source: StrColumn,
        session_id: StrColumn,
        source_path: StrColumn,
        scope_ords: HashSet<(Option<u64>, Option<u64>, Option<u64>)>,
    },
    Stored {
        store: StoreReader,
        fields: IndexFields,
        scopes: HashSet<SessionScopeIdentity>,
        error: Option<tantivy::TantivyError>,
    },
}

impl Collector for SessionScopeCollector {
    type Fruit = std::result::Result<HashSet<SessionScopeIdentity>, tantivy::TantivyError>;
    type Child = SessionScopeSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: u32,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        if !self.fast_session_identity {
            return Ok(SessionScopeSegmentCollector::Stored {
                store: segment.get_store_reader(1)?,
                fields: self.fields.clone(),
                scopes: HashSet::new(),
                error: None,
            });
        }
        let fast_fields = segment.fast_fields();
        let source = self
            .fields
            .source
            .map(|_| fast_fields.str("source"))
            .transpose()?
            .flatten();
        let session_id = fast_fields.str("session_id")?;
        let source_path = fast_fields.str("source_path")?;
        if let (Some(source), Some(session_id), Some(source_path)) =
            (source, session_id, source_path)
        {
            Ok(SessionScopeSegmentCollector::Fast {
                source,
                session_id,
                source_path,
                scope_ords: HashSet::new(),
            })
        } else {
            Ok(SessionScopeSegmentCollector::Stored {
                store: segment.get_store_reader(1)?,
                fields: self.fields.clone(),
                scopes: HashSet::new(),
                error: None,
            })
        }
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<<Self::Child as SegmentCollector>::Fruit>,
    ) -> tantivy::Result<Self::Fruit> {
        let mut scopes = HashSet::new();
        for fruit in segment_fruits {
            scopes.extend(fruit?);
        }
        Ok(Ok(scopes))
    }
}

impl SegmentCollector for SessionScopeSegmentCollector {
    type Fruit = std::result::Result<HashSet<SessionScopeIdentity>, tantivy::TantivyError>;

    fn collect(&mut self, doc: DocId, _score: Score) {
        match self {
            Self::Fast {
                source,
                session_id,
                source_path,
                scope_ords,
            } => {
                scope_ords.insert((
                    source.ords().first(doc),
                    session_id.ords().first(doc),
                    source_path.ords().first(doc),
                ));
            }
            Self::Stored {
                store,
                fields,
                scopes,
                error,
            } if error.is_none() => {
                if let Err(found) = collect_stored_scope(store, fields, scopes, doc) {
                    *error = Some(found);
                }
            }
            Self::Stored { .. } => {}
        }
    }

    fn harvest(self) -> Self::Fruit {
        match self {
            Self::Fast {
                source,
                session_id,
                source_path,
                scope_ords,
            } => {
                let mut scopes = HashSet::with_capacity(scope_ords.len());
                for (source_ord, session_id_ord, source_path_ord) in scope_ords {
                    let source_path = fast_string(&source_path, source_path_ord)?;
                    let session_id = fast_string(&session_id, session_id_ord)?;
                    let source_label = fast_string(&source, source_ord)?;
                    let source = crate::types::SourceKind::from_label(&source_label)
                        .unwrap_or_else(|| crate::types::SourceKind::from_path(&source_path));
                    scopes.insert((source, session_id, source_path));
                }
                Ok(scopes)
            }
            Self::Stored { scopes, error, .. } => error.map_or(Ok(scopes), Err),
        }
    }
}

fn collect_stored_scope(
    store: &StoreReader,
    fields: &IndexFields,
    scopes: &mut HashSet<SessionScopeIdentity>,
    doc_id: DocId,
) -> tantivy::Result<()> {
    let doc = store.get::<TantivyDocument>(doc_id)?;
    let source_path = doc
        .get_first(fields.source_path)
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .to_string();
    let session_id = doc
        .get_first(fields.session_id)
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .to_string();
    let source = fields
        .source
        .and_then(|field| doc.get_first(field))
        .and_then(|value| value.as_str())
        .and_then(crate::types::SourceKind::from_label)
        .unwrap_or_else(|| crate::types::SourceKind::from_path(&source_path));
    scopes.insert((source, session_id, source_path));
    Ok(())
}

fn fast_string(column: &StrColumn, ord: Option<u64>) -> tantivy::Result<String> {
    let Some(ord) = ord else {
        return Ok(String::new());
    };
    let mut value = String::new();
    column.ord_to_str(ord, &mut value)?;
    Ok(value)
}

impl SearchIndex {
    pub fn exists(dir: &Path) -> bool {
        Self::has_published_generation(dir) || dir.join("meta.json").exists()
    }

    pub(crate) fn has_published_generation(dir: &Path) -> bool {
        resolve_current_generation(dir)
            .is_some_and(|generation| generation.join("meta.json").exists())
    }

    pub fn garbage_collect_generations_offline(
        dir: &Path,
        dry_run: bool,
    ) -> Result<GenerationGcReport> {
        let _store_guard = if dry_run {
            storage::lock_existing_store(dir)?
        } else {
            Some(storage::lock_store(dir)?)
        };
        let source = resolve_current_generation(dir).unwrap_or_else(|| dir.to_path_buf());
        if !source.join("meta.json").is_file() {
            bail!("no committed index exists at {}", dir.display());
        }

        let generations = dir.join(GENERATIONS_DIR);
        if !dry_run {
            fs::create_dir_all(&generations)?;
        }
        let entries = match fs::read_dir(&generations) {
            Ok(entries) => entries.collect::<io::Result<Vec<_>>>()?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        let old_generations = entries
            .iter()
            .filter(|entry| {
                entry.file_type().is_ok_and(|kind| kind.is_dir())
                    && !entry.file_name().to_string_lossy().starts_with('.')
            })
            .map(|entry| entry.path())
            .collect::<Vec<_>>();
        let abandoned_workdirs = entries
            .iter()
            .filter(|entry| {
                entry.file_type().is_ok_and(|kind| kind.is_dir())
                    && is_abandoned_generation_workdir(&entry.file_name())
            })
            .map(|entry| entry.path())
            .collect::<Vec<_>>();
        let legacy_files = fs::read_dir(dir)?
            .filter_map(|entry| entry.ok())
            .filter(|entry| {
                entry.file_type().is_ok_and(|kind| kind.is_file())
                    && entry.file_name() != CURRENT_FILE
            })
            .map(|entry| entry.path())
            .collect::<Vec<_>>();
        let mut report = GenerationGcReport {
            generations_removed: old_generations.len(),
            abandoned_workdirs_removed: abandoned_workdirs.len(),
            legacy_files_removed: legacy_files.len(),
            shared_files_removed: 0,
            dry_run,
        };
        if dry_run {
            let doomed = old_generations
                .iter()
                .chain(abandoned_workdirs.iter())
                .cloned()
                .collect::<Vec<_>>();
            report.shared_files_removed =
                storage::collect_unreachable_excluding(dir, true, &doomed)?;
            return Ok(report);
        }

        // New-format readers hold shared leases for their generation. Refuse before changing
        // CURRENT if any such reader is still active. Pre-lease readers are why this operation is
        // explicitly offline.
        let mut exclusive_leases = Vec::new();
        for generation in &old_generations {
            if generation.join(GENERATION_LEASE_FILE).try_exists()? {
                let lease = try_lock_generation_exclusive(generation)?.ok_or_else(|| {
                    anyhow!(
                        "index generation {} is still in use; close all Memex readers and retry",
                        generation.display()
                    )
                })?;
                exclusive_leases.push(lease);
            }
        }
        for workdir in &abandoned_workdirs {
            if workdir.join(GENERATION_LEASE_FILE).try_exists()? {
                let lease = try_lock_generation_exclusive(workdir)?.ok_or_else(|| {
                    anyhow!(
                        "index generation work directory {} is still in use; close all Memex \
                         readers and writers and retry",
                        workdir.display()
                    )
                })?;
                exclusive_leases.push(lease);
            }
        }

        let expected = validate_committed_generation(&source)?;
        let temp = tempfile::Builder::new()
            .prefix(".gc-")
            .tempdir_in(&generations)?;
        let generation_name = new_generation_name();
        create_generation_lease_file(temp.path())?;
        let shared =
            storage::SharedDirectory::stage(dir, temp.path(), Some(&source), &generation_name)?;
        rewrite_managed_files_to_committed_set(temp.path())?;
        create_generation_lease_file(temp.path())?;
        shared.prepare_publication(
            dir,
            &generation_name,
            &committed_generation_files(temp.path())?,
        )?;
        let actual = validate_committed_generation(temp.path())?;
        if actual != expected {
            bail!(
                "clean index validation changed document count from {expected} to {actual}; \
                 existing index was left untouched"
            );
        }

        let final_dir = generations.join(&generation_name);
        let staging = temp.keep();
        fs::rename(&staging, &final_dir)?;
        shared.seal_at(&final_dir)?;
        sync_directory(&generations)?;
        atomic_write_current(dir, &generation_name)?;

        for generation in old_generations {
            fs::remove_dir_all(&generation).with_context(|| {
                format!(
                    "remove unreachable index generation {}",
                    generation.display()
                )
            })?;
        }
        for workdir in abandoned_workdirs {
            fs::remove_dir_all(&workdir).with_context(|| {
                format!(
                    "remove abandoned index generation work directory {}",
                    workdir.display()
                )
            })?;
        }
        for file in legacy_files {
            fs::remove_file(&file)
                .with_context(|| format!("remove unreachable index file {}", file.display()))?;
        }
        drop(exclusive_leases);
        sync_directory(&generations)?;
        sync_directory(dir)?;
        report.shared_files_removed = storage::collect_unreachable(dir, false)?;
        Ok(report)
    }

    pub fn open_or_create(dir: &Path) -> Result<Self> {
        Self::open_published(dir, Self::open_or_create_legacy)
    }

    /// A query must never create an empty index or read stale flat files
    /// when a published generation pointer is unreadable.
    pub(crate) fn open_existing(dir: &Path) -> Result<Self> {
        Self::open_published(dir, |dir| {
            match fs::symlink_metadata(dir.join(CURRENT_FILE)) {
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
                Ok(_) => bail!("invalid or unreadable CURRENT in {}", dir.display()),
            }
            if !dir.join("meta.json").is_file() {
                bail!(
                    "no committed Memex index in {}; run memex index first",
                    dir.display()
                );
            }
            Self::open_legacy(dir, false)
        })
    }

    fn open_published(dir: &Path, legacy: fn(&Path) -> Result<Self>) -> Result<Self> {
        loop {
            let Some(generation) = resolve_current_generation(dir) else {
                return legacy(dir);
            };
            match open_sealed_generation(&generation) {
                Ok(index) => return Ok(index),
                Err(error) => {
                    if resolve_current_generation(dir).as_ref() == Some(&generation) {
                        return Err(error);
                    }
                }
            }
        }
    }

    /// Every incremental refresh (explicit `memex index`, the watch daemon, and read-triggered
    /// refreshes) appends without merging in the foreground. A detached `memex index compact`
    /// process folds the small segments once their count passes
    /// [`SEARCH_REFRESH_COMPACTION_SMALL_SEGMENTS`].
    pub fn open_or_create_for_continuous_ingest(dir: &Path) -> Result<Self> {
        let mut index = Self::open_or_create_for_ingest(dir)?;
        index.defer_merges = true;
        Ok(index)
    }

    /// A rebuild writes with no merges and a large arena and publishes its segments as
    /// written. The detached compaction folds only the ones under its small-segment share.
    pub fn open_or_create_for_rebuild(dir: &Path) -> Result<Self> {
        let mut index = Self::open_or_create_for_ingest(dir)?;
        index.defer_merges = true;
        index.bulk_rebuild = true;
        Ok(index)
    }

    pub fn segment_count(&self) -> Result<usize> {
        Ok(self.index.searchable_segment_metas()?.len())
    }

    pub fn open_or_create_for_ingest(dir: &Path) -> Result<Self> {
        crate::profiling::span!("lexical.stage");
        fs::create_dir_all(dir)?;
        let generations = dir.join(GENERATIONS_DIR);
        fs::create_dir_all(&generations)?;
        let generation_name = new_generation_name();
        let staging_dir = generations.join(format!(".{generation_name}.tmp"));

        let _store_guard = storage::lock_store(dir)?;
        let current = resolve_current_generation(dir);
        let source = current
            .as_deref()
            .or_else(|| dir.join("meta.json").is_file().then_some(dir));
        if source.is_some() {
            // Validate before adopting legacy hard links into the shared store.
            let existing = Self::open_or_create(dir)?;
            if existing.fields.reader_metadata.is_none() {
                return Err(stale_schema_error(dir));
            }
        }
        fs::create_dir(&staging_dir)?;
        let cleanup = StagingCleanup {
            staging_dir: staging_dir.clone(),
            final_dir: generations.join(&generation_name),
            segment_owner: dir.join("segments").join(&generation_name),
            finalized: AtomicBool::new(false),
        };
        #[cfg(target_os = "macos")]
        let durability = storage::StagingDurability::prepare(dir, &staging_dir)?;
        #[cfg(not(target_os = "macos"))]
        create_generation_lease_file(&staging_dir)?;
        let staging_lease = Arc::new(acquire_generation_lease(&staging_dir)?);
        let directory =
            storage::SharedDirectory::stage(dir, &staging_dir, source, &generation_name)?;
        #[cfg(target_os = "macos")]
        directory.set_durability(durability);
        directory.pin_generation(Arc::clone(&staging_lease));
        let pending = Arc::new(PendingGeneration {
            index_root: dir.to_path_buf(),
            staging_dir: staging_dir.clone(),
            generation_name,
            requires_initial_publication: current.is_none()
                || source.is_some_and(|path| !path.join(storage::FORMAT).exists()),
            published: AtomicBool::new(false),
            _staging_lease: staging_lease,
            directory: directory.clone(),
            cleanup,
        });
        let index = if staging_dir.join("meta.json").exists() {
            let existing = Index::open(directory.clone())?;
            // A staged generation is what future writes go into, so it must also gain
            // the optional reader_metadata field that published generations may lack.
            if schema_is_current(&existing.schema())
                && existing.schema().get_field("reader_metadata").is_ok()
            {
                check_term_dictionary_format(&existing, &load_fields(existing.schema())?, dir)?;
                existing
            } else {
                return Err(stale_schema_error(dir));
            }
        } else {
            Index::create(directory, build_schema()?, docstore_settings())?
        };
        tokenizer::register(&index);
        Ok(Self {
            fields: load_fields(index.schema())?,
            index,
            snapshot_version: snapshot_version_for_path(&staging_dir),
            writable: true,
            pending_generation: Some(pending),
            _generation_lease: None,
            defer_merges: false,
            bulk_rebuild: false,
            shared_reader: Arc::new(OnceLock::new()),
            remote: None,
        })
    }

    fn open_or_create_legacy(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let meta_path = dir.join("meta.json");
        if meta_path.exists() {
            Self::open_legacy(dir, true)
        } else {
            create_index_in_dir(dir)
        }
    }

    fn open_legacy(dir: &Path, writable: bool) -> Result<Self> {
        let index = Index::open_in_dir(dir)?;
        tokenizer::register(&index);
        if !schema_is_current(&index.schema()) {
            return Err(stale_schema_error(dir));
        }
        let fields = load_fields(index.schema())?;
        check_term_dictionary_format(&index, &fields, dir)?;
        Ok(Self {
            index,
            fields,
            snapshot_version: snapshot_version_for_path(dir),
            writable,
            pending_generation: None,
            _generation_lease: None,
            defer_merges: false,
            bulk_rebuild: false,
            shared_reader: Arc::new(OnceLock::new()),
            remote: None,
        })
    }

    /// Return a cheap identity for the last committed lexical index snapshot.
    pub(crate) fn revision(&self) -> Result<IndexRevision> {
        let metadata = self.index.load_metas()?;
        let mut segments = metadata
            .segments
            .iter()
            .map(|segment| (segment.id().uuid_string(), segment.delete_opstamp()))
            .collect::<Vec<_>>();
        segments.sort_unstable();
        Ok(IndexRevision {
            opstamp: metadata.opstamp,
            segments,
        })
    }

    pub(crate) fn is_writable(&self) -> bool {
        self.writable
    }

    pub fn writer(&self) -> Result<IndexWriter> {
        self.writer_for_ingest(None)
    }

    pub(crate) fn writer_for_ingest(&self, input_bytes: Option<u64>) -> Result<IndexWriter> {
        crate::profiling::span!("lexical.writer_open");
        if !self.writable
            || self
                .pending_generation
                .as_ref()
                .is_some_and(|pending| pending.published.load(AtomicOrdering::Acquire))
        {
            bail!("cannot create a writer for a sealed index generation");
        }
        let threads = if self.bulk_rebuild {
            input_bytes
                .is_some_and(|bytes| bytes <= SMALL_INGEST_MAX_BYTES)
                .then_some(1)
        } else {
            ingest_writer_threads(input_bytes)
        };
        let index = tokenizer::for_writer(&self.index);
        let writer = match threads {
            Some(1) => {
                crate::profiling::count!("lexical.single_thread_batches", 1);
                index.writer_with_num_threads(1, 64_000_000)?
            }
            Some(threads) => index.writer_with_num_threads(threads, INGEST_MEMORY_BUDGET_BYTES)?,
            None if self.bulk_rebuild => index.writer(REBUILD_MEMORY_BUDGET_BYTES)?,
            None => index.writer(INGEST_MEMORY_BUDGET_BYTES)?,
        };
        if self.defer_merges {
            writer.set_merge_policy(Box::new(NoMergePolicy));
        }
        Ok(writer)
    }

    /// One reader per instance. Sealed generations never change; writable instances reload
    /// the shared reader so committed segments become visible without reopening every file.
    pub fn reader(&self) -> Result<IndexReader> {
        if let Some(reader) = self.shared_reader.get() {
            if self.writable {
                crate::profiling::span!("lexical.reader_reload");
                reader.reload()?;
            }
            return Ok(reader.clone());
        }
        crate::profiling::span!("lexical.reader_open");
        if let Some(remote) = &self.remote {
            remote.fetch_hot()?;
        }
        let reader: IndexReader = self
            .index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;
        crate::profiling::count!("lexical.readers_opened", 1);
        let _ = self.shared_reader.set(reader.clone());
        Ok(reader)
    }

    /// Open an index whose files are read over the network. `ranking` is the same directory with
    /// [`stub_store`] for its stored records.
    pub(crate) fn open_remote<D: RemoteDirectory + Clone>(
        directory: D,
        ranking: Box<dyn Directory>,
        snapshot_version: String,
    ) -> Result<Self> {
        let index = Index::open(directory.clone())?;
        tokenizer::register(&index);
        if !schema_is_current(&index.schema()) {
            bail!("this index was written by an incompatible Memex version; update Memex");
        }
        let fields = load_fields(index.schema())?;
        let remote = remote::Remote::new(Arc::new(directory), &index, Index::open(ranking)?)?;
        Ok(SearchIndex {
            index,
            fields,
            snapshot_version,
            writable: false,
            pending_generation: None,
            _generation_lease: None,
            defer_merges: false,
            bulk_rebuild: false,
            shared_reader: Arc::new(OnceLock::new()),
            remote: Some(Arc::new(remote)),
        })
    }

    /// Open-time snapshot identity. It remains stable for this instance; writable callers must
    /// reopen after committing if they need the newly committed identity.
    pub fn snapshot_version(&self) -> &str {
        &self.snapshot_version
    }

    /// Continuous refreshes append a segment per commit and leave folding to the detached
    /// compaction; this bounds what they can accumulate when compaction never publishes.
    pub(crate) fn check_continuous_segment_limit(&self) -> Result<()> {
        let continuous = self.defer_merges && !self.bulk_rebuild;
        if !continuous || self.pending_generation.is_none() {
            return Ok(());
        }
        let segments = self.index.searchable_segment_metas()?;
        if segments.len() > CONTINUOUS_MAX_SEGMENTS {
            bail!(
                "refusing to continue indexing: {} continuous index segments exceed the safety \
                 limit of {CONTINUOUS_MAX_SEGMENTS}; run `memex index rebuild`",
                segments.len()
            );
        }
        Ok(())
    }

    pub(crate) fn publish_generation(&self) -> Result<()> {
        crate::profiling::span!("lexical.publish");
        let Some(pending) = &self.pending_generation else {
            return Ok(());
        };
        if pending.published.load(AtomicOrdering::Acquire) {
            return Ok(());
        }

        let _store_guard = storage::lock_store(&pending.index_root)?;
        let final_dir = &pending.cleanup.final_dir;
        if !final_dir.exists() {
            anyhow::ensure!(
                pending.staging_dir.exists(),
                "index generation {} has neither staging nor published data",
                pending.generation_name
            );
            let committed = committed_files(&self.index)?;
            pending.directory.prepare_publication(
                &pending.index_root,
                &pending.generation_name,
                &committed,
            )?;
            pending.directory.sync_for_publication()?;
            pending
                .cleanup
                .finalize()
                .with_context(|| format!("publish index generation {}", pending.generation_name))?;
        }
        #[cfg(windows)]
        pending
            .directory
            .pin_generation(Arc::new(acquire_generation_lease(final_dir)?));
        pending.directory.seal_at(final_dir)?;
        fsync_directory(&pending.index_root.join(GENERATIONS_DIR))?;
        atomic_write_current(&pending.index_root, &pending.generation_name)?;
        pending.published.store(true, AtomicOrdering::Release);
        // CURRENT already names the new generation, so publication has succeeded. Reporting a
        // cleanup failure as an error would make callers redo the ingest, leaving another
        // unreclaimable generation behind on every retry.
        clean_up_after_publication(&pending.index_root, &pending.generation_name);
        Ok(())
    }

    /// Delete generations that nothing holds a lease on any more. Publication does this too, but
    /// it cannot delete a generation that the publishing process itself still has open.
    pub(crate) fn remove_superseded_generations(dir: &Path) -> Result<()> {
        let _store_guard = storage::lock_store(dir)?;
        let current = resolve_current_generation(dir);
        if let Some(name) = current.as_deref().and_then(Path::file_name) {
            clean_up_after_publication(dir, &name.to_string_lossy());
        }
        Ok(())
    }

    pub(crate) fn publish_generation_if_uninitialized(&self) -> Result<()> {
        if self
            .pending_generation
            .as_ref()
            .is_some_and(|pending| pending.requires_initial_publication)
        {
            self.publish_generation()?;
        }
        Ok(())
    }

    pub fn delete_by_source_path(&self, writer: &mut IndexWriter, path: &str) {
        let term = Term::from_field_text(self.fields.source_path, path);
        writer.delete_term(term);
    }

    pub(crate) fn source_paths_with_records(
        &self,
        candidates: &HashSet<String>,
    ) -> Result<HashSet<String>> {
        crate::profiling::span!("lexical.source_presence");
        if candidates.is_empty() {
            return Ok(HashSet::new());
        }
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let mut present = HashSet::new();
        for path in candidates {
            let query = TermQuery::new(
                Term::from_field_text(self.fields.source_path, path),
                IndexRecordOption::Basic,
            );
            crate::profiling::count!("lexical.source_presence_queries", 1);
            if searcher.search(&query, &Count)? > 0 {
                present.insert(path.clone());
            }
        }
        Ok(present)
    }

    pub fn doc_ids_by_source_path(&self, path: &str) -> Result<Vec<u64>> {
        let mut doc_ids = self
            .doc_ids_by_sources(&[], [path])?
            .into_iter()
            .collect::<Vec<_>>();
        doc_ids.sort_unstable();
        Ok(doc_ids)
    }

    /// Document IDs of the committed records under `scopes` and `paths`. They come from the
    /// `doc_id` fast field, which every schema has carried, through one searcher: deletes
    /// issued on a writer meanwhile stay invisible to it until they are committed.
    pub(crate) fn doc_ids_by_sources<'a>(
        &self,
        scopes: &[SessionScope],
        paths: impl IntoIterator<Item = &'a str>,
    ) -> Result<HashSet<u64>> {
        crate::profiling::span!("lexical.source_ids");
        let searcher = self.reader()?.searcher();
        let mut doc_ids = HashSet::new();
        let path_queries = paths.into_iter().map(|path| {
            Box::new(TermQuery::new(
                Term::from_field_text(self.fields.source_path, path),
                IndexRecordOption::Basic,
            )) as Box<dyn Query>
        });
        let scope_queries = scopes
            .iter()
            .map(|scope| Box::new(source_scope_query(&self.fields, scope)) as Box<dyn Query>);
        for query in scope_queries.chain(path_queries) {
            doc_ids.extend(searcher.search(query.as_ref(), &DocIdCollector)?);
            crate::profiling::count!("lexical.source_id_queries", 1);
        }
        // The collector reads a record without a doc_id as u64::MAX; there is none to remove.
        doc_ids.remove(&u64::MAX);
        crate::profiling::count!("lexical.source_ids_found", doc_ids.len());
        Ok(doc_ids)
    }

    pub fn delete_by_source_scope(
        &self,
        writer: &mut IndexWriter,
        scope: &SessionScope,
    ) -> Result<()> {
        writer.delete_query(Box::new(source_scope_query(&self.fields, scope)))?;
        Ok(())
    }

    pub fn add_record(&self, writer: &mut IndexWriter, record: &Record) -> Result<()> {
        self.add_record_owned(writer, record.clone())
    }

    /// Moves the record's strings into the document instead of copying them; the ingest
    /// writer feeds hundreds of thousands of records through here per rebuild.
    pub fn add_record_owned(&self, writer: &mut IndexWriter, record: Record) -> Result<()> {
        let mut doc = TantivyDocument::default();
        if let Some(field) = self.fields.canonical_record_id {
            doc.add_text(field, crate::retrieval::canonical_record_id(&record));
        }
        doc.add_u64(self.fields.doc_id, record.doc_id);
        doc.add_u64(self.fields.ts, record.ts);
        doc.add_u64(self.fields.turn_id, record.turn_id as u64);
        if let Some(field) = self.fields.source {
            doc.add_text(field, record.source.storage_label());
        }
        doc.add_field_value(self.fields.project, record.project);
        doc.add_field_value(self.fields.session_id, record.session_id);
        doc.add_field_value(self.fields.role, record.role);
        doc.add_field_value(self.fields.text, record.text);
        if let Some(tool_name) = record.tool_name {
            doc.add_field_value(self.fields.tool_name, tool_name);
        }
        if let Some(tool_input) = record.tool_input {
            doc.add_field_value(self.fields.tool_input, tool_input);
        }
        if let Some(tool_output) = record.tool_output {
            doc.add_field_value(self.fields.tool_output, tool_output);
        }
        add_optional_text(&mut doc, self.fields.event_id, &record.links.event_id);
        add_optional_text(
            &mut doc,
            self.fields.parent_event_id,
            &record.links.parent_event_id,
        );
        add_optional_text(
            &mut doc,
            self.fields.logical_parent_event_id,
            &record.links.logical_parent_event_id,
        );
        add_optional_text(
            &mut doc,
            self.fields.parent_session_id,
            &record.links.parent_session_id,
        );
        add_optional_text(
            &mut doc,
            self.fields.thread_source,
            &record.links.thread_source,
        );
        add_optional_text(
            &mut doc,
            self.fields.conversation_kind,
            &record.links.conversation_kind,
        );
        add_optional_text(
            &mut doc,
            self.fields.parent_tool_use_id,
            &record.links.parent_tool_use_id,
        );
        add_optional_text(
            &mut doc,
            self.fields.source_tool_use_id,
            &record.links.source_tool_use_id,
        );
        add_optional_text(
            &mut doc,
            self.fields.source_tool_assistant_uuid,
            &record.links.source_tool_assistant_uuid,
        );
        if let Some(field) = self.fields.reader_metadata {
            doc.add_text(field, serde_json::to_string(&record.links)?);
        }
        doc.add_text(self.fields.source_path, &record.source_path);
        writer.add_document(doc)?;
        Ok(())
    }

    pub fn get_by_doc_id(&self, doc_id: u64) -> Result<Option<Record>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let term = Term::from_field_u64(self.fields.doc_id, doc_id);
        let query = TermQuery::new(term, IndexRecordOption::Basic);
        let top = searcher.search(&query, &TopDocs::with_limit(1))?;
        let Some((_, addr)) = top.first() else {
            return Ok(None);
        };
        let doc = searcher.doc::<TantivyDocument>(*addr)?;
        Ok(Some(record_from_doc(&self.fields, &doc)))
    }

    pub(crate) fn records_by_doc_id(&self, doc_id: u64) -> Result<Vec<Record>> {
        self.records_matching_query(Box::new(TermQuery::new(
            Term::from_field_u64(self.fields.doc_id, doc_id),
            IndexRecordOption::Basic,
        )))
    }

    /// [`Self::records_by_doc_id`], with where each record is stored.
    pub(crate) fn located_by_doc_id(&self, doc_id: u64) -> Result<Vec<(DocAddress, Record)>> {
        let query = TermQuery::new(
            Term::from_field_u64(self.fields.doc_id, doc_id),
            IndexRecordOption::Basic,
        );
        let searcher = self.reader()?.searcher();
        let found = searcher.search(&query, &tantivy::collector::DocSetCollector)?;
        found
            .into_iter()
            .map(|address| {
                let doc = searcher.doc::<TantivyDocument>(address)?;
                Ok((address, record_from_doc(&self.fields, &doc)))
            })
            .collect()
    }

    /// Segment names, in the order that [`DocAddress::segment_ord`] counts them.
    pub(crate) fn segment_names(&self) -> Result<Vec<String>> {
        let segments = self.index.searchable_segment_metas()?;
        let name = |segment: &tantivy::SegmentMeta| segment.id().uuid_string();
        Ok(segments.iter().map(name).collect())
    }

    pub(crate) fn records_by_event_id(&self, event_id: &str) -> Result<Vec<Record>> {
        self.records_matching_query(Box::new(TermQuery::new(
            Term::from_field_text(self.fields.event_id, event_id),
            IndexRecordOption::Basic,
        )))
    }

    /// Returns `None` when this index predates the canonical ID field. Callers can then use a
    /// scoped fallback; rebuilding the index enables direct canonical-ID lookup.
    pub(crate) fn records_by_canonical_id(&self, record_id: &str) -> Result<Option<Vec<Record>>> {
        let Some(field) = self.fields.canonical_record_id else {
            return Ok(None);
        };
        self.records_matching_query(Box::new(TermQuery::new(
            Term::from_field_text(field, record_id),
            IndexRecordOption::Basic,
        )))
        .map(Some)
    }

    /// Resolve up to two canonical-ID matches within one session scope. Current indexes use the
    /// canonical-ID term directly. Legacy indexes must inspect stored records, but the fallback is
    /// constrained to the supplied session/source/path scope and preserves session order.
    pub fn records_by_canonical_id_in_session_scope(
        &self,
        record_id: &str,
        session_id: &str,
        source_path: Option<&str>,
        source: Option<crate::types::SourceKind>,
    ) -> Result<Vec<Record>> {
        let reader = self.reader()?;
        records_by_canonical_id_in_session_scope(
            &reader.searcher(),
            &self.fields,
            record_id,
            session_id,
            source_path,
            source,
        )
    }

    pub(crate) fn records_by_context_scope(
        &self,
        session_id: Option<&str>,
        source: Option<crate::types::SourceKind>,
    ) -> Result<Vec<Record>> {
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
        if let Some(session_id) = session_id {
            clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.session_id, session_id),
                    IndexRecordOption::Basic,
                )),
            ));
        }
        if let Some(source) = source
            && let Some(query) = exact_source_query(&self.fields, source)
        {
            clauses.push((Occur::Must, query));
        }
        let query: Box<dyn Query> = if clauses.is_empty() {
            Box::new(AllQuery)
        } else {
            Box::new(BooleanQuery::new(clauses))
        };
        self.records_matching_query(query)
    }

    #[cfg(test)]
    pub(crate) fn records_by_session_path(
        &self,
        source: crate::types::SourceKind,
        session_id: &str,
        source_path: &str,
    ) -> Result<Vec<Record>> {
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![
            (
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.session_id, session_id),
                    IndexRecordOption::Basic,
                )),
            ),
            (
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.source_path, source_path),
                    IndexRecordOption::Basic,
                )),
            ),
        ];
        if let Some(query) = exact_source_query(&self.fields, source) {
            clauses.push((Occur::Must, query));
        }
        self.records_matching_query(Box::new(BooleanQuery::new(clauses)))
    }

    fn records_matching_query(&self, query: Box<dyn Query>) -> Result<Vec<Record>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let count = searcher.search(query.as_ref(), &Count)?;
        if count == 0 {
            return Ok(Vec::new());
        }
        let top_docs = searcher.search(query.as_ref(), &TopDocs::with_limit(count))?;
        top_docs
            .into_iter()
            .map(|(_, address)| {
                let doc = searcher.doc::<TantivyDocument>(address)?;
                Ok(record_from_doc(&self.fields, &doc))
            })
            .collect()
    }

    pub fn search(&self, options: &QueryOptions) -> Result<Vec<(f32, Record)>> {
        self.search_ranked(options, None)
    }

    pub(crate) fn search_ranked(
        &self,
        options: &QueryOptions,
        multi_query_origin: Option<crate::analytics::SessionKindFilter>,
    ) -> Result<Vec<(f32, Record)>> {
        let hits = self.search_located(options, multi_query_origin)?;
        Ok(hits
            .into_iter()
            .map(|(score, _, record)| (score, record))
            .collect())
    }

    /// [`Self::search_ranked`], with where each record is stored.
    pub(crate) fn search_located(
        &self,
        options: &QueryOptions,
        multi_query_origin: Option<crate::analytics::SessionKindFilter>,
    ) -> Result<Vec<(f32, DocAddress, Record)>> {
        crate::profiling::span!("lexical.search");
        if options.limit == 0 || options.session_scope.as_ref().is_some_and(Vec::is_empty) {
            return Ok(Vec::new());
        }
        let has_words = !options.query.trim().is_empty();
        let rank_passages = has_words
            && (options.roles.is_empty() || options.roles.iter().any(|role| role == "tool_result"));
        let searcher = match &self.remote {
            Some(remote) => {
                remote.prepare(
                    &self.remote_terms(options, multi_query_origin)?,
                    Some(self.fields.text),
                )?;
                let searcher = remote.searcher()?;
                let mut columns = Vec::new();
                if options.session_scope.is_some() {
                    columns.extend(["source", "session_id", "source_path"]);
                }
                if options.since.is_some() || options.until.is_some() {
                    columns.push("ts");
                }
                if multi_query_origin.is_some() {
                    columns.push("doc_id");
                }
                remote.start_columns(searcher.segment_readers(), &columns)?;
                searcher
            }
            None => self.reader()?.searcher(),
        };
        let schema = self.index.schema();
        let mut fast_identity = self.fields.source.is_some_and(|source| {
            [source, self.fields.session_id, self.fields.source_path]
                .into_iter()
                .all(|field| schema.get_field_entry(field).is_fast())
        });
        if fast_identity && options.session_scope.is_some() {
            for segment in searcher.segment_readers() {
                for field in ["source", "session_id", "source_path"] {
                    if segment.fast_fields().str(field)?.is_none() {
                        fast_identity = false;
                    }
                }
            }
        }
        let scope = options.session_scope.as_deref().filter(|_| fast_identity);
        let query_options = QueryOptions {
            session_scope: if scope.is_some() {
                None
            } else {
                options.session_scope.clone()
            },
            ..options.clone()
        };
        if let Some(origin) = multi_query_origin
            && let Some(wording) =
                proximity::analyze(&self.index, self.fields.text, &options.query)?
        {
            let (query, scorer) = wording.scoring(&self.fields, &query_options, origin);
            let collector = TopDocs::with_limit(options.limit).tweak_score(scorer);
            let hits = if let Some(scopes) = scope {
                searcher.search(
                    &query,
                    &ScopedCollector {
                        inner: collector,
                        scopes,
                    },
                )?
            } else {
                searcher.search(&query, &collector)?
            };
            let documents = self.fetch_documents(hits.iter().map(|(_, addr)| *addr))?;
            return hits
                .into_iter()
                .map(|((score, _), addr)| {
                    let doc = read_document(&searcher, &documents, addr)?;
                    Ok((score, addr, record_from_doc(&self.fields, &doc)))
                })
                .collect();
        }
        let queries =
            build_relevance_queries(&self.fields, &query_options, &self.index, &searcher)?;
        let retrieve = |query: &dyn Query, limit| {
            let collector = TopDocs::with_limit(limit).tweak_score(RelevanceScorerFactory);
            search_in(&searcher, query, scope, collector)
        };
        let passage_pool = if rank_passages {
            passage::CANDIDATES
        } else {
            0
        };
        let limit = options.limit.max(passage_pool);
        let ranked = match &self.remote {
            Some(remote) => remote.rank(
                &self.fields,
                &searcher,
                &queries,
                scope,
                limit,
                rank_passages,
            )?,
            None => None,
        };
        let (mut top_docs, mut fallback_docs, documents) = match ranked {
            Some(found) => (found.exact, found.fallback, found.documents),
            None => {
                let top_docs = match &queries.phrase {
                    Some(phrase) => retrieve(phrase.as_ref(), limit)?,
                    None => Vec::new(),
                };
                // Even when phrases fill the limit, read the strongest fallback to give
                // phrase scores the same promotion regardless of the requested limit.
                let wanted = (limit - top_docs.len()).max(1);
                let fallback_docs = retrieve(queries.fallback.as_ref(), wanted)?;
                (top_docs, fallback_docs, remote::Documents::new())
            }
        };
        let exact = top_docs.len();
        let remaining = limit - exact;
        let candidates = passage_pool.saturating_sub(exact).min(fallback_docs.len());
        if candidates > 0 {
            passage::rerank(
                &self.index,
                &self.fields,
                &searcher,
                &options.query,
                &mut fallback_docs[..candidates],
            )?;
        }
        if let Some((best_fallback, _)) = fallback_docs.first() {
            for (score, _) in &mut top_docs {
                score.0 = (score.0 + best_fallback.0).max(best_fallback.0.next_up());
            }
        }
        top_docs.extend(fallback_docs.into_iter().take(remaining));
        top_docs.truncate(options.limit);
        let documents = if documents.is_empty() {
            self.fetch_documents(top_docs.iter().map(|(_, addr)| *addr))?
        } else {
            documents
        };
        let mut results = Vec::with_capacity(top_docs.len());
        for (score, addr) in top_docs {
            let doc = read_document(&searcher, &documents, addr)?;
            results.push((score.0, addr, record_from_doc(&self.fields, &doc)));
        }
        Ok(results)
    }

    /// What to fetch for a search of a remote index: the terms, and whether their positions.
    fn remote_terms(
        &self,
        options: &QueryOptions,
        multi_query_origin: Option<crate::analytics::SessionKindFilter>,
    ) -> Result<std::collections::BTreeMap<Term, bool>> {
        // Scopes are compared with columns.
        let options = QueryOptions {
            session_scope: None,
            ..options.clone()
        };
        let query = build_query(&self.fields, &options, &self.index)?;
        let mut terms = remote::terms_of(query.as_ref());
        if multi_query_origin.is_some() {
            let kind = Term::from_field_text(self.fields.conversation_kind, "guardian_review");
            terms.insert(kind, false);
        } else if options.roles.is_empty() && !options.query.trim().is_empty() {
            let role = |role| Term::from_field_text(self.fields.role, role);
            let roles = ["user", "assistant", "tool_result"].map(role);
            terms.extend(roles.map(|role| (role, false)));
        }
        // How close words are decides here, see `proximity`, and in long queries as a phrase.
        let words = options.query.split_whitespace().count();
        let close = multi_query_origin.is_some() || words >= MIN_PHRASE_PRIORITY_TERMS;
        for (term, positions) in &mut terms {
            *positions |= close && term.field() == self.fields.text;
        }
        Ok(terms)
    }

    /// The records at `addresses`, if this index is remote.
    fn fetch_documents(
        &self,
        addresses: impl Iterator<Item = DocAddress>,
    ) -> Result<remote::Documents> {
        match &self.remote {
            Some(remote) => remote.documents(addresses, Vec::new()),
            None => Ok(remote::Documents::new()),
        }
    }

    /// If this index is remote, fetch what finding the matches of `query` reads.
    fn warm(&self, query: &dyn Query) -> Result<()> {
        match &self.remote {
            Some(remote) => remote.prepare(&remote::terms_of(query), None),
            None => Ok(()),
        }
    }

    /// Search matching records in timestamp order without changing the relevance-ordered search
    /// used by the CLI and TUI. `doc_id` makes equal timestamps deterministic across pages.
    pub fn search_by_timestamp(
        &self,
        options: &QueryOptions,
        order: TimestampOrder,
    ) -> Result<Vec<Record>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let query = build_query(&self.fields, options, &self.index)?;
        let addresses: Vec<tantivy::DocAddress> = match order {
            TimestampOrder::Newest => searcher
                .search(
                    &query,
                    &TopDocs::with_limit(options.limit.max(1))
                        .custom_score(TimestampDescendingScorerFactory),
                )?
                .into_iter()
                .map(|(_, address)| address)
                .collect(),
            TimestampOrder::Oldest => searcher
                .search(
                    &query,
                    &TopDocs::with_limit(options.limit.max(1))
                        .custom_score(TimestampAscendingScorerFactory),
                )?
                .into_iter()
                .map(|(_, address)| address)
                .collect(),
        };
        addresses
            .into_iter()
            .map(|address| {
                let doc = searcher.doc::<TantivyDocument>(address)?;
                Ok(record_from_doc(&self.fields, &doc))
            })
            .collect()
    }

    /// Collect every exact session identity matching a lexical query without retaining scores,
    /// document addresses, or full records. Current indexes read identity fast fields while
    /// older compatible indexes fall back to hydrating one stored document at a time.
    pub fn session_scopes_matching_query(
        &self,
        options: &QueryOptions,
    ) -> Result<HashSet<(crate::types::SourceKind, String, String)>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let query = build_query(&self.fields, options, &self.index)?;
        let schema = self.index.schema();
        let fast_session_identity = self.fields.source.is_some_and(|source| {
            [source, self.fields.session_id, self.fields.source_path]
                .into_iter()
                .all(|field| schema.get_field_entry(field).is_fast())
        });
        Ok(searcher.search(
            &query,
            &SessionScopeCollector {
                fields: self.fields.clone(),
                fast_session_identity,
            },
        )??)
    }

    /// Interactive exact counts must never hydrate legacy stored records.
    pub fn fast_session_scopes_matching_query(
        &self,
        options: &QueryOptions,
    ) -> Result<Option<HashSet<SessionScopeIdentity>>> {
        let schema = self.index.schema();
        if !self.fields.source.is_some_and(|source| {
            [source, self.fields.session_id, self.fields.source_path]
                .into_iter()
                .all(|field| schema.get_field_entry(field).is_fast())
        }) {
            return Ok(None);
        }
        let reader = self.reader()?;
        let searcher = reader.searcher();
        // A compatible schema alone is insufficient for mixed/older segments.
        for segment in searcher.segment_readers() {
            for field in ["source", "session_id", "source_path"] {
                if segment.fast_fields().str(field)?.is_none() {
                    return Ok(None);
                }
            }
        }
        let query = build_query(&self.fields, options, &self.index)?;
        Ok(Some(searcher.search(
            &query,
            &SessionScopeCollector {
                fields: self.fields.clone(),
                fast_session_identity: true,
            },
        )??))
    }

    /// The sessions with matching records, apart for each owner that `owner` names. `None` if
    /// that takes reading stored records and `read_records` does not allow it.
    pub(crate) fn session_scopes_by_owner<'a>(
        &self,
        options: &QueryOptions,
        owner: impl Fn(DocAddress) -> &'a str,
        read_records: bool,
    ) -> Result<Option<HashMap<&'a str, HashSet<SessionScopeIdentity>>>> {
        let searcher = self.reader()?.searcher();
        let query = build_query(&self.fields, options, &self.index)?;
        self.warm(query.as_ref())?;
        let collector = SessionScopeCollector {
            fields: self.fields.clone(),
            fast_session_identity: self.fields.source.is_some_and(|source| {
                let schema = self.index.schema();
                [source, self.fields.session_id, self.fields.source_path]
                    .into_iter()
                    .all(|field| schema.get_field_entry(field).is_fast())
            }),
        };
        let mut collected: HashMap<(u32, &str), SessionScopeSegmentCollector> = HashMap::new();
        for address in searcher.search(&query, &tantivy::collector::DocSetCollector)? {
            let segment = match collected.entry((address.segment_ord, owner(address))) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let reader = searcher.segment_reader(address.segment_ord);
                    let segment = collector.for_segment(address.segment_ord, reader)?;
                    if !read_records
                        && matches!(segment, SessionScopeSegmentCollector::Stored { .. })
                    {
                        return Ok(None);
                    }
                    entry.insert(segment)
                }
            };
            segment.collect(address.doc_id, 0.0);
        }
        let mut scopes: HashMap<&str, HashSet<SessionScopeIdentity>> = HashMap::new();
        for ((_, owner), segment) in collected {
            scopes.entry(owner).or_default().extend(segment.harvest()?);
        }
        Ok(Some(scopes))
    }

    pub fn session_scope_has_matching_conversation_kind(
        &self,
        options: &QueryOptions,
        scope: &SessionScopeKey,
        kind: &str,
    ) -> Result<bool> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let mut scoped_options = options.clone();
        scoped_options.session_scope = Some(vec![scope.clone()]);
        let query = BooleanQuery::new(vec![
            (
                Occur::Must,
                build_query(&self.fields, &scoped_options, &self.index)?,
            ),
            (
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.conversation_kind, kind),
                    IndexRecordOption::Basic,
                )),
            ),
        ]);
        Ok(!searcher.search(&query, &TopDocs::with_limit(1))?.is_empty())
    }

    pub(crate) fn doc_ids_matching_filters(&self, options: &QueryOptions) -> Result<HashSet<u64>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let mut filter_options = options.clone();
        filter_options.query.clear();
        let query = build_query(&self.fields, &filter_options, &self.index)?;

        // This query-scoped set trades memory proportional to the filtered lexical matches for
        // native filtered traversal without requesting or re-querying the entire vector corpus.
        Ok(searcher.search(query.as_ref(), &DocIdCollector)?)
    }

    /// Where the records that pass the filters are stored, without reading them.
    pub(crate) fn addresses_matching_filters(
        &self,
        options: &QueryOptions,
    ) -> Result<HashSet<DocAddress>> {
        let searcher = self.reader()?.searcher();
        let mut filters = options.clone();
        filters.query.clear();
        // A scope can name thousands of sessions. Looking each up is slow over the network, so
        // compare columns instead where every segment has them.
        let mut columns = true;
        for segment in searcher.segment_readers() {
            for field in ["source", "session_id", "source_path"] {
                columns &= segment.fast_fields().str(field)?.is_some();
            }
        }
        let scope = filters.session_scope.take_if(|_| columns);
        let query = build_query(&self.fields, &filters, &self.index)?;
        self.warm(query.as_ref())?;
        let inner = tantivy::collector::DocSetCollector;
        Ok(match scope.as_deref() {
            Some(scopes) => searcher.search(query.as_ref(), &ScopedCollector { inner, scopes })?,
            None => searcher.search(query.as_ref(), &inner)?,
        })
    }

    /// Those of `addresses` that are in a `wanted` session of whoever `owner` says they belong to.
    pub(crate) fn of_sessions<'a>(
        &self,
        addresses: HashSet<DocAddress>,
        owner: impl Fn(DocAddress) -> &'a str,
        wanted: impl Fn(&str, &SessionScopeKey) -> bool,
    ) -> Result<HashSet<DocAddress>> {
        let searcher = self.reader()?.searcher();
        let mut columns = Vec::new();
        for segment in searcher.segment_readers() {
            let fast = segment.fast_fields();
            let fields = ["source", "session_id", "source_path"].map(|field| fast.str(field));
            let [source, session, path] = fields;
            columns.push(match (source?, session?, path?) {
                (Some(source), Some(session), Some(path)) => Some((source, session, path)),
                _ => None,
            });
        }
        // Sessions have many records, so each is looked up once.
        let mut known = HashMap::new();
        let mut kept = HashSet::new();
        for address in addresses {
            let machine = owner(address);
            let Some((source, session, path)) = &columns[address.segment_ord as usize] else {
                let record = record_from_doc(&self.fields, &searcher.doc(address)?);
                let key = SessionScopeKey {
                    source: record.source,
                    session_id: record.session_id,
                    source_path: record.source_path,
                };
                if wanted(machine, &key) {
                    kept.insert(address);
                }
                continue;
            };
            let ords = [source, session, path].map(|column| column.ords().first(address.doc_id));
            let keep = match known.entry((address.segment_ord, machine, ords)) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) => {
                    let source_path = fast_string(path, ords[2])?;
                    let key = SessionScopeKey {
                        source: crate::types::SourceKind::from_label(&fast_string(
                            source, ords[0],
                        )?)
                        .unwrap_or_else(|| crate::types::SourceKind::from_path(&source_path)),
                        session_id: fast_string(session, ords[1])?,
                        source_path,
                    };
                    *entry.insert(wanted(machine, &key))
                }
            };
            if keep {
                kept.insert(address);
            }
        }
        Ok(kept)
    }

    pub fn records_by_session_id(&self, session_id: &str) -> Result<Vec<Record>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let term = Term::from_field_text(self.fields.session_id, session_id);
        let query = TermQuery::new(term, IndexRecordOption::Basic);
        // TopDocs rejects a zero limit, which an empty index would otherwise pass.
        let limit = (searcher.num_docs() as usize).max(1);
        let top_docs = searcher.search(&query, &TopDocs::with_limit(limit))?;
        let mut records = Vec::with_capacity(top_docs.len());
        for (_score, addr) in top_docs {
            let doc = searcher.doc::<TantivyDocument>(addr)?;
            records.push(record_from_doc(&self.fields, &doc));
        }
        Ok(records)
    }

    /// Every source path indexed under `session_id`, read from identity fast fields where the
    /// index has them.
    pub fn session_source_paths(&self, session_id: &str) -> Result<HashSet<String>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let schema = self.index.schema();
        let fast_session_identity = self.fields.source.is_some_and(|source| {
            [source, self.fields.session_id, self.fields.source_path]
                .into_iter()
                .all(|field| schema.get_field_entry(field).is_fast())
        });
        let query = session_query(&self.fields, session_id, None, None, None);
        let scopes = searcher.search(
            &query,
            &SessionScopeCollector {
                fields: self.fields.clone(),
                fast_session_identity,
            },
        )??;
        Ok(scopes
            .into_iter()
            .map(|(_, _, source_path)| source_path)
            .collect())
    }

    /// Resolve up to two exact identities for a session with bounded document hydration.
    /// Two records are sufficient for callers to reject ambiguous legacy deep links.
    pub fn matching_session_scopes(
        &self,
        session_id: &str,
        source_path: Option<&str>,
        source: Option<crate::types::SourceKind>,
    ) -> Result<Vec<(crate::types::SourceKind, String)>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let partial = session_query(&self.fields, session_id, source_path, source, None);
        let representative = searcher.search(&partial, &TopDocs::with_limit(1))?;
        let Some((_, representative_address)) = representative.first() else {
            return Ok(Vec::new());
        };
        let representative_doc = searcher.doc::<TantivyDocument>(*representative_address)?;
        let representative = record_from_doc(&self.fields, &representative_doc);
        let mut matches = vec![(representative.source, representative.source_path.clone())];

        let mut identity: Vec<(Occur, Box<dyn Query>)> = vec![(
            Occur::Must,
            Box::new(TermQuery::new(
                Term::from_field_text(self.fields.source_path, &representative.source_path),
                IndexRecordOption::Basic,
            )),
        )];
        if let Some(source_query) = exact_source_query(&self.fields, representative.source) {
            identity.push((Occur::Must, source_query));
        }
        let other_query = BooleanQuery::new(vec![
            (
                Occur::Must,
                Box::new(session_query(
                    &self.fields,
                    session_id,
                    source_path,
                    source,
                    None,
                )),
            ),
            (Occur::MustNot, Box::new(BooleanQuery::new(identity))),
        ]);
        if let Some((_, other_address)) = searcher
            .search(&other_query, &TopDocs::with_limit(1))?
            .first()
        {
            let other_doc = searcher.doc::<TantivyDocument>(*other_address)?;
            let other = record_from_doc(&self.fields, &other_doc);
            matches.push((other.source, other.source_path));
        }
        Ok(matches)
    }

    pub fn records_by_session_id_page(
        &self,
        session_id: &str,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<Record>, usize)> {
        self.records_by_session_path_page(session_id, None, offset, limit)
    }

    /// Find a canonical record in an exact session scope and return a page centered on it.
    /// Current indexes hydrate only the matching anchor and returned page. Legacy indexes scan
    /// stored records within the supplied scope to reconstruct canonical IDs before paging.
    pub fn records_by_session_path_around(
        &self,
        session_id: &str,
        source_path: Option<&str>,
        record_id: &str,
        limit: usize,
    ) -> Result<Option<(Vec<Record>, usize, usize)>> {
        self.records_by_session_scope_around(session_id, source_path, None, record_id, limit)
    }

    pub fn records_by_session_scope_around(
        &self,
        session_id: &str,
        source_path: Option<&str>,
        source: Option<crate::types::SourceKind>,
        record_id: &str,
        limit: usize,
    ) -> Result<Option<(Vec<Record>, usize, usize)>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let anchors = records_by_canonical_id_in_session_scope(
            &searcher,
            &self.fields,
            record_id,
            session_id,
            source_path,
            source,
        )?;
        let Some(anchor) = anchors.into_iter().next() else {
            return Ok(None);
        };

        let predecessors = BooleanQuery::new(vec![
            (
                Occur::Should,
                Box::new(RangeQuery::new_u64_bounds(
                    "turn_id".to_string(),
                    Bound::Unbounded,
                    Bound::Excluded(u64::from(anchor.turn_id)),
                )) as Box<dyn Query>,
            ),
            (
                Occur::Should,
                Box::new(BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        Box::new(TermQuery::new(
                            Term::from_field_u64(self.fields.turn_id, u64::from(anchor.turn_id)),
                            IndexRecordOption::Basic,
                        )) as Box<dyn Query>,
                    ),
                    (
                        Occur::Must,
                        Box::new(RangeQuery::new_u64_bounds(
                            "ts".to_string(),
                            Bound::Unbounded,
                            Bound::Excluded(anchor.ts),
                        )) as Box<dyn Query>,
                    ),
                ])) as Box<dyn Query>,
            ),
            (
                Occur::Should,
                Box::new(BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        Box::new(TermQuery::new(
                            Term::from_field_u64(self.fields.turn_id, u64::from(anchor.turn_id)),
                            IndexRecordOption::Basic,
                        )) as Box<dyn Query>,
                    ),
                    (
                        Occur::Must,
                        Box::new(TermQuery::new(
                            Term::from_field_u64(self.fields.ts, anchor.ts),
                            IndexRecordOption::Basic,
                        )) as Box<dyn Query>,
                    ),
                    (
                        Occur::Must,
                        Box::new(RangeQuery::new_u64_bounds(
                            "doc_id".to_string(),
                            Bound::Unbounded,
                            Bound::Excluded(anchor.doc_id),
                        )) as Box<dyn Query>,
                    ),
                ])) as Box<dyn Query>,
            ),
        ]);
        let before_query = session_query(
            &self.fields,
            session_id,
            source_path,
            source,
            Some(Box::new(predecessors)),
        );
        let anchor_offset = searcher.search(&before_query, &Count)?;
        let whole_session_query =
            session_query(&self.fields, session_id, source_path, source, None);
        let total = searcher.search(&whole_session_query, &Count)?;
        let limit = limit.max(1).min(total);
        let mut before_count = anchor_offset.min(limit / 2);
        let after_available = total - anchor_offset;
        let after_count = after_available.min(limit - before_count);
        before_count = anchor_offset.min(limit - after_count);
        let offset = anchor_offset - before_count;

        let mut addresses = searcher
            .search(
                &before_query,
                &TopDocs::with_limit(before_count.max(1))
                    .custom_score(SessionReverseOrderScorerFactory),
            )?
            .into_iter()
            .take(before_count)
            .map(|(_, address)| address)
            .collect::<Vec<_>>();

        let successors = BooleanQuery::new(vec![
            (
                Occur::Should,
                Box::new(RangeQuery::new_u64_bounds(
                    "turn_id".to_string(),
                    Bound::Excluded(u64::from(anchor.turn_id)),
                    Bound::Unbounded,
                )) as Box<dyn Query>,
            ),
            (
                Occur::Should,
                Box::new(BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        Box::new(TermQuery::new(
                            Term::from_field_u64(self.fields.turn_id, u64::from(anchor.turn_id)),
                            IndexRecordOption::Basic,
                        )) as Box<dyn Query>,
                    ),
                    (
                        Occur::Must,
                        Box::new(RangeQuery::new_u64_bounds(
                            "ts".to_string(),
                            Bound::Excluded(anchor.ts),
                            Bound::Unbounded,
                        )) as Box<dyn Query>,
                    ),
                ])) as Box<dyn Query>,
            ),
            (
                Occur::Should,
                Box::new(BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        Box::new(TermQuery::new(
                            Term::from_field_u64(self.fields.turn_id, u64::from(anchor.turn_id)),
                            IndexRecordOption::Basic,
                        )) as Box<dyn Query>,
                    ),
                    (
                        Occur::Must,
                        Box::new(TermQuery::new(
                            Term::from_field_u64(self.fields.ts, anchor.ts),
                            IndexRecordOption::Basic,
                        )) as Box<dyn Query>,
                    ),
                    (
                        Occur::Must,
                        Box::new(RangeQuery::new_u64_bounds(
                            "doc_id".to_string(),
                            Bound::Included(anchor.doc_id),
                            Bound::Unbounded,
                        )) as Box<dyn Query>,
                    ),
                ])) as Box<dyn Query>,
            ),
        ]);
        let after_query = session_query(
            &self.fields,
            session_id,
            source_path,
            source,
            Some(Box::new(successors)),
        );
        addresses.extend(
            searcher
                .search(
                    &after_query,
                    &TopDocs::with_limit(after_count.max(1))
                        .custom_score(SessionOrderScorerFactory),
                )?
                .into_iter()
                .take(after_count)
                .map(|(_, address)| address),
        );
        let mut records = addresses
            .into_iter()
            .map(|address| {
                let doc = searcher.doc::<TantivyDocument>(address)?;
                Ok(record_from_doc(&self.fields, &doc))
            })
            .collect::<Result<Vec<_>>>()?;
        records.sort_by(|a, b| {
            a.turn_id
                .cmp(&b.turn_id)
                .then_with(|| a.ts.cmp(&b.ts))
                .then_with(|| a.doc_id.cmp(&b.doc_id))
        });
        Ok(Some((records, total, offset)))
    }

    /// Read one globally ordered session page without materializing record content outside the
    /// requested offset and limit. `source_path` is an exact indexed filter when supplied.
    pub fn records_by_session_path_page(
        &self,
        session_id: &str,
        source_path: Option<&str>,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<Record>, usize)> {
        self.records_by_session_scope_page(session_id, source_path, None, offset, limit)
    }

    pub fn records_by_session_scope_page(
        &self,
        session_id: &str,
        source_path: Option<&str>,
        source: Option<crate::types::SourceKind>,
        offset: usize,
        limit: usize,
    ) -> Result<(Vec<Record>, usize)> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let query = session_query(&self.fields, session_id, source_path, source, None);
        let total = searcher.search(&query, &Count)?;
        if offset >= total {
            return Ok((Vec::new(), total));
        }
        let page_limit = limit.max(1).min(total - offset);
        let remaining_after = total - offset - page_limit;
        let addresses = if offset <= remaining_after {
            searcher
                .search(
                    &query,
                    &TopDocs::with_limit(page_limit)
                        .and_offset(offset)
                        .custom_score(SessionOrderScorerFactory),
                )?
                .into_iter()
                .map(|(_, address)| address)
                .collect::<Vec<_>>()
        } else {
            searcher
                .search(
                    &query,
                    &TopDocs::with_limit(page_limit)
                        .and_offset(remaining_after)
                        .custom_score(SessionReverseOrderScorerFactory),
                )?
                .into_iter()
                .map(|(_, address)| address)
                .collect::<Vec<_>>()
        };
        let mut records = Vec::with_capacity(addresses.len());
        for addr in addresses {
            let doc = searcher.doc::<TantivyDocument>(addr)?;
            records.push(record_from_doc(&self.fields, &doc));
        }
        records.sort_by(|a, b| {
            a.turn_id
                .cmp(&b.turn_id)
                .then_with(|| a.ts.cmp(&b.ts))
                .then_with(|| a.doc_id.cmp(&b.doc_id))
        });
        Ok((records, total))
    }

    /// Return timestamp bounds for the complete exact session scope without hydrating content.
    pub fn session_time_bounds(
        &self,
        session_id: &str,
        source_path: Option<&str>,
    ) -> Result<Option<(u64, u64)>> {
        self.session_scope_time_bounds(session_id, source_path, None)
    }

    pub fn session_scope_time_bounds(
        &self,
        session_id: &str,
        source_path: Option<&str>,
        source: Option<crate::types::SourceKind>,
    ) -> Result<Option<(u64, u64)>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let query = session_query(&self.fields, session_id, source_path, source, None);
        let oldest: Vec<(u64, tantivy::DocAddress)> = searcher.search(
            &query,
            &TopDocs::with_limit(1).order_by_fast_field::<u64>("ts", Order::Asc),
        )?;
        let newest: Vec<(u64, tantivy::DocAddress)> = searcher.search(
            &query,
            &TopDocs::with_limit(1).order_by_fast_field::<u64>("ts", Order::Desc),
        )?;
        Ok(oldest
            .first()
            .zip(newest.first())
            .map(|((oldest, _), (newest, _))| (*oldest, *newest)))
    }

    pub fn recent_records(&self, limit: usize) -> Result<Vec<Record>> {
        self.recent_records_filtered(limit, None, None)
    }

    pub fn recent_records_for_source(
        &self,
        limit: usize,
        source: Option<SourceFilter>,
    ) -> Result<Vec<Record>> {
        self.recent_records_filtered(limit, source, None)
    }

    pub fn recent_records_filtered(
        &self,
        limit: usize,
        source: Option<SourceFilter>,
        project: Option<&str>,
    ) -> Result<Vec<Record>> {
        self.recent_records_filtered_since(limit, source, project, None)
    }

    pub fn recent_records_filtered_since(
        &self,
        limit: usize,
        source: Option<SourceFilter>,
        project: Option<&str>,
        since: Option<u64>,
    ) -> Result<Vec<Record>> {
        let reader = self.reader()?;
        let searcher = reader.searcher();
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
        if let Some(source) = source
            && let Some(field) = self.fields.source
        {
            let terms = source
                .storage_labels()
                .iter()
                .map(|label| {
                    (
                        Occur::Should,
                        Box::new(TermQuery::new(
                            Term::from_field_text(field, label),
                            IndexRecordOption::Basic,
                        )) as Box<dyn Query>,
                    )
                })
                .collect();
            clauses.push((Occur::Must, Box::new(BooleanQuery::new(terms))));
        }
        if let Some(project) = project {
            clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields.project, project),
                    IndexRecordOption::Basic,
                )),
            ));
        }
        if let Some(since) = since {
            clauses.push((
                Occur::Must,
                Box::new(RangeQuery::new_u64_bounds(
                    "ts".to_string(),
                    Bound::Included(since),
                    Bound::Unbounded,
                )),
            ));
        }
        let query: Box<dyn Query> = if clauses.is_empty() {
            Box::new(AllQuery)
        } else {
            Box::new(BooleanQuery::new(clauses))
        };
        let collector =
            TopDocs::with_limit(limit.max(1)).order_by_fast_field::<u64>("ts", Order::Desc);
        let top_docs: Vec<(u64, tantivy::DocAddress)> =
            searcher.search(query.as_ref(), &collector)?;
        let mut records = Vec::with_capacity(top_docs.len());
        for (_ts, addr) in top_docs {
            let doc = searcher.doc::<TantivyDocument>(addr)?;
            records.push(record_from_doc(&self.fields, &doc));
        }
        Ok(records)
    }

    /// Live documents of the committed generation. meta.json records each segment's document
    /// and delete counts, so counting opens no segment reader.
    pub fn doc_count(&self) -> Result<usize> {
        Ok(self
            .index
            .searchable_segment_metas()?
            .iter()
            .map(|segment| segment.num_docs() as usize)
            .sum())
    }

    pub fn for_each_record<F>(&self, mut f: F) -> Result<()>
    where
        F: FnMut(Record) -> Result<()>,
    {
        crate::profiling::span!("lexical.walk_records");
        let reader = self.reader()?;
        let searcher = reader.searcher();
        for segment_reader in searcher.segment_readers() {
            let store = segment_reader.get_store_reader(0)?;
            for doc in store.iter::<TantivyDocument>(segment_reader.alive_bitset()) {
                let doc = doc?;
                let record = record_from_doc(&self.fields, &doc);
                crate::profiling::count!("lexical.records_walked", 1);
                f(record)?;
            }
        }
        Ok(())
    }
}

fn source_scope_query(fields: &IndexFields, scope: &SessionScope) -> BooleanQuery {
    BooleanQuery::new(vec![
        (
            Occur::Must,
            Box::new(TermQuery::new(
                Term::from_field_text(fields.source_path, &scope.source_path),
                IndexRecordOption::Basic,
            )),
        ),
        (
            Occur::Must,
            Box::new(TermQuery::new(
                Term::from_field_text(fields.session_id, &scope.session_id),
                IndexRecordOption::Basic,
            )),
        ),
    ])
}

fn exact_source_query(
    fields: &IndexFields,
    source: crate::types::SourceKind,
) -> Option<Box<dyn Query>> {
    let field = fields.source?;
    let labels: &[&str] = match source {
        // Historical Codex projections used these labels. `record_from_doc` maps all three to
        // one source identity, so exact context lookup must preserve the same compatibility.
        crate::types::SourceKind::Codex => &["codex", "codex-session", "codex-history"],
        _ => &[source.storage_label()],
    };
    let queries = labels
        .iter()
        .map(|label| {
            (
                Occur::Should,
                Box::new(TermQuery::new(
                    Term::from_field_text(field, label),
                    IndexRecordOption::Basic,
                )) as Box<dyn Query>,
            )
        })
        .collect();
    Some(Box::new(BooleanQuery::new(queries)))
}

fn records_by_canonical_id_in_session_scope(
    searcher: &tantivy::Searcher,
    fields: &IndexFields,
    record_id: &str,
    session_id: &str,
    source_path: Option<&str>,
    source: Option<crate::types::SourceKind>,
) -> Result<Vec<Record>> {
    let scope = if let Some(canonical_record_id) = fields.canonical_record_id {
        session_query(
            fields,
            session_id,
            source_path,
            source,
            Some(Box::new(TermQuery::new(
                Term::from_field_text(canonical_record_id, record_id),
                IndexRecordOption::Basic,
            ))),
        )
    } else {
        session_query(fields, session_id, source_path, source, None)
    };
    let limit = if fields.canonical_record_id.is_some() {
        2
    } else {
        searcher.search(&scope, &Count)?
    };
    if limit == 0 {
        return Ok(Vec::new());
    }
    let addresses = searcher.search(
        &scope,
        &TopDocs::with_limit(limit).custom_score(SessionOrderScorerFactory),
    )?;
    let mut matches = Vec::new();
    for (_, address) in addresses {
        let doc = searcher.doc::<TantivyDocument>(address)?;
        let record = record_from_doc(fields, &doc);
        if crate::retrieval::canonical_record_id(&record) == record_id {
            matches.push(record);
            if matches.len() == 2 {
                break;
            }
        }
    }
    matches.sort_by(|a, b| {
        a.turn_id
            .cmp(&b.turn_id)
            .then_with(|| a.ts.cmp(&b.ts))
            .then_with(|| a.doc_id.cmp(&b.doc_id))
    });
    Ok(matches)
}

fn session_query(
    fields: &IndexFields,
    session_id: &str,
    source_path: Option<&str>,
    source: Option<crate::types::SourceKind>,
    extra: Option<Box<dyn Query>>,
) -> BooleanQuery {
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![(
        Occur::Must,
        Box::new(TermQuery::new(
            Term::from_field_text(fields.session_id, session_id),
            IndexRecordOption::Basic,
        )),
    )];
    if let Some(source_path) = source_path {
        clauses.push((
            Occur::Must,
            Box::new(TermQuery::new(
                Term::from_field_text(fields.source_path, source_path),
                IndexRecordOption::Basic,
            )),
        ));
    }
    if let Some(source) = source
        && let Some(query) = exact_source_query(fields, source)
    {
        clauses.push((Occur::Must, query));
    }
    if let Some(extra) = extra {
        clauses.push((Occur::Must, extra));
    }
    BooleanQuery::new(clauses)
}

type SessionOrder = std::cmp::Reverse<(u64, u64, u64)>;
type SessionReverseOrder = (u64, u64, u64);
type TimestampAscending = std::cmp::Reverse<(u64, u64)>;
type TimestampDescending = (u64, u64);

// Break lexical ties before truncation, independent of segment/insertion order.
type RelevanceOrder = (f32, u64, std::cmp::Reverse<u64>);
struct RelevanceScorerFactory;
impl tantivy::collector::ScoreTweaker<RelevanceOrder> for RelevanceScorerFactory {
    type Child = TimestampScorer;
    fn segment_tweaker(&self, reader: &tantivy::SegmentReader) -> tantivy::Result<Self::Child> {
        TimestampScorer::for_segment(reader)
    }
}
impl tantivy::collector::ScoreSegmentTweaker<RelevanceOrder> for TimestampScorer {
    fn score(&mut self, doc: tantivy::DocId, score: f32) -> RelevanceOrder {
        (
            score,
            self.timestamps.get_val(doc),
            std::cmp::Reverse(self.doc_ids.get_val(doc)),
        )
    }
}

struct SessionOrderScorerFactory;
struct SessionReverseOrderScorerFactory;
struct TimestampAscendingScorerFactory;
struct TimestampDescendingScorerFactory;

struct SessionOrderScorer {
    turn_ids: Arc<dyn tantivy::columnar::ColumnValues<u64>>,
    timestamps: Arc<dyn tantivy::columnar::ColumnValues<u64>>,
    doc_ids: Arc<dyn tantivy::columnar::ColumnValues<u64>>,
}

struct TimestampScorer {
    timestamps: Arc<dyn tantivy::columnar::ColumnValues<u64>>,
    doc_ids: Arc<dyn tantivy::columnar::ColumnValues<u64>>,
}

impl TimestampScorer {
    fn for_segment(segment_reader: &tantivy::SegmentReader) -> tantivy::Result<Self> {
        Ok(Self {
            timestamps: segment_reader
                .fast_fields()
                .u64("ts")?
                .first_or_default_col(0),
            doc_ids: segment_reader
                .fast_fields()
                .u64("doc_id")?
                .first_or_default_col(0),
        })
    }
}

impl tantivy::collector::CustomScorer<TimestampAscending> for TimestampAscendingScorerFactory {
    type Child = TimestampScorer;

    fn segment_scorer(
        &self,
        segment_reader: &tantivy::SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        TimestampScorer::for_segment(segment_reader)
    }
}

impl tantivy::collector::CustomScorer<TimestampDescending> for TimestampDescendingScorerFactory {
    type Child = TimestampScorer;

    fn segment_scorer(
        &self,
        segment_reader: &tantivy::SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        TimestampScorer::for_segment(segment_reader)
    }
}

impl tantivy::collector::CustomSegmentScorer<TimestampAscending> for TimestampScorer {
    fn score(&mut self, doc: tantivy::DocId) -> TimestampAscending {
        std::cmp::Reverse((self.timestamps.get_val(doc), self.doc_ids.get_val(doc)))
    }
}

impl tantivy::collector::CustomSegmentScorer<TimestampDescending> for TimestampScorer {
    fn score(&mut self, doc: tantivy::DocId) -> TimestampDescending {
        (self.timestamps.get_val(doc), self.doc_ids.get_val(doc))
    }
}

impl tantivy::collector::CustomScorer<SessionOrder> for SessionOrderScorerFactory {
    type Child = SessionOrderScorer;

    fn segment_scorer(
        &self,
        segment_reader: &tantivy::SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(SessionOrderScorer {
            turn_ids: segment_reader
                .fast_fields()
                .u64("turn_id")?
                .first_or_default_col(0),
            timestamps: segment_reader
                .fast_fields()
                .u64("ts")?
                .first_or_default_col(0),
            doc_ids: segment_reader
                .fast_fields()
                .u64("doc_id")?
                .first_or_default_col(0),
        })
    }
}

impl tantivy::collector::CustomScorer<SessionReverseOrder> for SessionReverseOrderScorerFactory {
    type Child = SessionOrderScorer;

    fn segment_scorer(
        &self,
        segment_reader: &tantivy::SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(SessionOrderScorer {
            turn_ids: segment_reader
                .fast_fields()
                .u64("turn_id")?
                .first_or_default_col(0),
            timestamps: segment_reader
                .fast_fields()
                .u64("ts")?
                .first_or_default_col(0),
            doc_ids: segment_reader
                .fast_fields()
                .u64("doc_id")?
                .first_or_default_col(0),
        })
    }
}

impl tantivy::collector::CustomSegmentScorer<SessionOrder> for SessionOrderScorer {
    fn score(&mut self, doc: tantivy::DocId) -> SessionOrder {
        std::cmp::Reverse((
            self.turn_ids.get_val(doc),
            self.timestamps.get_val(doc),
            self.doc_ids.get_val(doc),
        ))
    }
}

impl tantivy::collector::CustomSegmentScorer<SessionReverseOrder> for SessionOrderScorer {
    fn score(&mut self, doc: tantivy::DocId) -> SessionReverseOrder {
        (
            self.turn_ids.get_val(doc),
            self.timestamps.get_val(doc),
            self.doc_ids.get_val(doc),
        )
    }
}

fn stale_schema_error(dir: &Path) -> anyhow::Error {
    IndexCompatibilityError(format!(
        "index schema at {} is stale; see docs/vector-migration.md for vector-preserving migration, or explicitly run `memex index rebuild` to discard and rebuild it",
        dir.display()
    )).into()
}

/// Term dictionaries are SSTables; an index written with tantivy's FST dictionaries fails
/// only when a segment is first searched, from a worker thread, with an opaque message.
/// Probing one segment's dictionary at open time turns that into a rebuild instruction.
fn check_term_dictionary_format(index: &Index, fields: &IndexFields, dir: &Path) -> Result<()> {
    let Some(segment) = index.searchable_segment_metas()?.into_iter().next() else {
        return Ok(());
    };
    let reader = tantivy::SegmentReader::open(&index.segment(segment))?;
    match reader.inverted_index(fields.text) {
        Ok(_) => Ok(()),
        Err(error) if error.to_string().contains("dictionary type") => Err(IndexCompatibilityError(format!(
            "index at {} uses term dictionaries this build cannot read; run `memex index rebuild`",
            dir.display()
        )).into()),
        Err(error) => Err(error.into()),
    }
}

/// Indexing workers for a refresh of `input_bytes` new source bytes: one per
/// [`INGEST_BYTES_PER_WRITER_THREAD`], or `None` for tantivy's default writer once that many
/// reach its worker count. An unknown volume keeps the default writer too: legacy OpenCode
/// session files do not reflect the size of the message and part files they read.
fn ingest_writer_threads(input_bytes: Option<u64>) -> Option<usize> {
    let default_threads = std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(MAX_INGEST_WRITER_THREADS);
    let threads = input_bytes?.div_ceil(INGEST_BYTES_PER_WRITER_THREAD).max(1);
    usize::try_from(threads)
        .ok()
        .filter(|threads| *threads < default_threads.max(2))
}

/// Settings of a new index. An existing index keeps the ones in its metadata until
/// `memex index compact --recompress`, because older binaries cannot open these.
fn docstore_settings() -> IndexSettings {
    IndexSettings {
        docstore_compression: Compressor::Zstd(ZstdCompressor::default()),
        docstore_blocksize: DOCSTORE_BLOCK_BYTES,
        ..Default::default()
    }
}

fn create_index_in_dir(dir: &Path) -> Result<SearchIndex> {
    let schema = build_schema()?;
    let index = Index::builder()
        .schema(schema.clone())
        .settings(docstore_settings())
        .create_in_dir(dir)?;
    tokenizer::register(&index);
    let fields = load_fields(schema)?;
    Ok(SearchIndex {
        index,
        fields,
        snapshot_version: snapshot_version_for_path(dir),
        writable: true,
        pending_generation: None,
        _generation_lease: None,
        defer_merges: false,
        bulk_rebuild: false,
        shared_reader: Arc::new(OnceLock::new()),
        remote: None,
    })
}

fn open_sealed_generation(dir: &Path) -> Result<SearchIndex> {
    let mut lease = acquire_generation_lease(dir)?;
    let legacy = lease.file.is_none();
    if legacy {
        // Pre-lease generations have immutable metadata. Lock it before
        // rechecking CURRENT so lazy readers survive the format upgrade.
        let meta = dir.join("meta.json");
        lease = lock_generation_file(&meta, File::open(&meta)?)?;
        anyhow::ensure!(
            resolve_current_generation(storage::index_root(dir)).as_deref() == Some(dir),
            "unleased index generation is no longer current: {}",
            dir.display()
        );
    }
    let generation_lease = Arc::new(lease);
    let directory: Box<dyn Directory> = if let Some(shared) =
        storage::SharedDirectory::open(storage::index_root(dir), dir, true)?
    {
        anyhow::ensure!(
            !legacy,
            "missing lease for shared index generation {}",
            dir.display()
        );
        shared.pin_generation(Arc::clone(&generation_lease));
        Box::new(shared)
    } else {
        Box::new(SealedDirectory {
            directory: MmapDirectory::open(dir)?,
            _generation_lease: Some(Arc::clone(&generation_lease)),
        })
    };
    let index = Index::open(directory)?;
    tokenizer::register(&index);
    if !schema_is_current(&index.schema()) {
        return Err(stale_schema_error(dir));
    }
    let fields = load_fields(index.schema())?;
    check_term_dictionary_format(&index, &fields, dir)?;
    Ok(SearchIndex {
        index,
        fields,
        snapshot_version: snapshot_version_for_path(dir),
        writable: false,
        pending_generation: None,
        _generation_lease: Some(generation_lease),
        defer_merges: false,
        bulk_rebuild: false,
        shared_reader: Arc::new(OnceLock::new()),
        remote: None,
    })
}

fn resolve_current_generation(index_root: &Path) -> Option<PathBuf> {
    let name = fs::read_to_string(index_root.join(CURRENT_FILE)).ok()?;
    let name = name.trim();
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\\') {
        return None;
    }
    Some(index_root.join(GENERATIONS_DIR).join(name))
}

fn snapshot_version_for_path(path: &Path) -> String {
    if path
        .parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .is_some_and(|name| name == GENERATIONS_DIR)
    {
        return path
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.is_empty())
            .unwrap_or("unknown")
            .trim_start_matches('.')
            .trim_end_matches(".tmp")
            .to_string();
    }
    let metadata = fs::read(path.join("meta.json")).unwrap_or_default();
    let mut hasher = Sha256::new();
    hasher.update(&metadata);
    format!("legacy-{:x}", hasher.finalize())
}

fn new_generation_name() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    format!("{nanos:032x}-{:08x}", std::process::id())
}

fn is_abandoned_generation_workdir(name: &std::ffi::OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    if name.starts_with(".gc-") {
        return true;
    }
    let Some(generation) = name
        .strip_prefix('.')
        .and_then(|name| name.strip_suffix(".tmp"))
    else {
        return false;
    };
    let Some((timestamp, pid)) = generation.split_once('-') else {
        return false;
    };
    timestamp.len() == 32
        && pid.len() == 8
        && timestamp.bytes().all(|byte| byte.is_ascii_hexdigit())
        && pid.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[cfg(test)]
fn clone_generation(source: &Path, destination: &Path) -> Result<()> {
    fs::create_dir_all(destination)?;
    let directory = storage::open_directory(storage::index_root(source), source)?;
    for name in committed_generation_files(source)? {
        if directory.exists(&name)? {
            fs::write(destination.join(&name), directory.atomic_read(&name)?)?;
        }
    }
    Ok(())
}

fn committed_generation_files(source: &Path) -> Result<HashSet<PathBuf>> {
    let index = Index::open(storage::open_directory(
        storage::index_root(source),
        source,
    )?)?;
    committed_files(&index)
}

fn committed_files(index: &Index) -> Result<HashSet<PathBuf>> {
    let mut files: HashSet<PathBuf> = index
        .searchable_segment_metas()?
        .into_iter()
        .flat_map(|segment| segment.list_files())
        .collect();
    files.insert(PathBuf::from("meta.json"));
    files.insert(PathBuf::from(".managed.json"));
    Ok(files)
}

fn rewrite_managed_files_to_committed_set(generation: &Path) -> Result<()> {
    let directory = storage::open_directory(storage::index_root(generation), generation)?;
    let mut managed = HashSet::new();
    for path in committed_generation_files(generation)? {
        if directory.exists(&path)?
            && path
                .file_name()
                .is_none_or(|name| !name.to_string_lossy().starts_with('.'))
        {
            managed.insert(path);
        }
    }
    let mut encoded = serde_json::to_vec(&managed)?;
    encoded.push(b'\n');
    fs::write(generation.join(".managed.json"), encoded)?;
    Ok(())
}

fn validate_committed_generation(generation: &Path) -> Result<u64> {
    let index = Index::open(storage::open_directory(
        storage::index_root(generation),
        generation,
    )?)
    .with_context(|| format!("validate committed generation {}", generation.display()))?;
    let damaged = index.validate_checksum()?;
    if !damaged.is_empty() {
        bail!(
            "index generation {} has {} damaged files",
            generation.display(),
            damaged.len()
        );
    }
    let reader = index.reader()?;
    Ok(reader.searcher().num_docs())
}

fn create_generation_lease_file(generation: &Path) -> Result<()> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(generation.join(GENERATION_LEASE_FILE))?;
    fsync_file(&file)?;
    Ok(())
}

fn acquire_generation_lease(generation: &Path) -> Result<GenerationLease> {
    let path = generation.join(GENERATION_LEASE_FILE);
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(GenerationLease { file: None });
        }
        Err(error) => return Err(error.into()),
    };
    lock_generation_file(&path, file)
}

fn lock_generation_file(path: &Path, file: File) -> Result<GenerationLease> {
    file.lock_shared()?;
    // A pruner can win the exclusive lock between open and lock_shared,
    // then unlink the lease before failing partway through remove_dir_all.
    anyhow::ensure!(
        path.try_exists()?,
        "generation lease disappeared: {}",
        path.display()
    );
    Ok(GenerationLease { file: Some(file) })
}

/// Call with the store locked.
fn clean_up_after_publication(index_root: &Path, current: &str) {
    let cleanup = prune_superseded_generations(index_root, current)
        .and_then(|()| prune_legacy_index_files(index_root))
        .and_then(|()| storage::collect_unreachable(index_root, false).map(drop));
    if let Err(error) = cleanup {
        eprintln!("warning: index cleanup failed; run `memex index gc`: {error:#}");
    }
}

fn prune_superseded_generations(index_root: &Path, current: &str) -> Result<()> {
    prune_superseded_generations_with_sync(index_root, current, fsync_directory)
}

fn prune_superseded_generations_with_sync(
    index_root: &Path,
    current: &str,
    synchronize: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<()> {
    crate::profiling::span!("lexical.cleanup.generations");
    crate::profiling::count!("lexical.cleanup.generations.calls", 1);
    let generations = index_root.join(GENERATIONS_DIR);
    let mut removal_attempted = false;
    for entry in fs::read_dir(&generations)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let name_text = name.to_string_lossy();
        if name_text == current {
            continue;
        }
        if is_abandoned_generation_workdir(&name) {
            // Only automatically remove workdirs created by lease-aware versions. An older
            // Memex process can retain a live writable staging index after releasing its ingest
            // lease, so an unleased workdir is not proof that the owner is dead. Explicit offline
            // GC may remove those after the user confirms all readers and writers are stopped.
            let lease_path = entry.path().join(GENERATION_LEASE_FILE);
            if !lease_path.is_file() || name_text.starts_with(".gc-") {
                continue;
            }
            let Some(_lease) = try_lock_generation_exclusive(&entry.path())? else {
                continue;
            };
            removal_attempted = true;
            fs::remove_dir_all(entry.path()).with_context(|| {
                format!(
                    "remove abandoned index generation work directory {}",
                    entry.path().display()
                )
            })?;
            continue;
        }
        if name_text.starts_with('.') {
            continue;
        }

        let lease_path = entry.path().join(GENERATION_LEASE_FILE);
        let lock_path = if lease_path.try_exists()? {
            Some(lease_path)
        } else {
            let meta = entry.path().join("meta.json");
            meta.try_exists()?.then_some(meta)
        };
        let _lease = if let Some(lock_path) = lock_path {
            let Some(lease) = try_lock_exclusive(&lock_path)? else {
                continue;
            };
            Some(lease)
        } else {
            // Neither a lease nor metadata survived a partial removal.
            None
        };
        removal_attempted = true;
        if let Err(error) = fs::remove_dir_all(entry.path())
            && error.kind() != io::ErrorKind::PermissionDenied
        {
            return Err(error).with_context(|| {
                format!(
                    "prune superseded index generation {}",
                    entry.path().display()
                )
            });
        }
    }
    if removal_attempted {
        crate::profiling::count!("lexical.cleanup.generations.sync_requests", 1);
        synchronize(&generations)?;
    } else {
        crate::profiling::count!("lexical.cleanup.generations.sync_skips", 1);
    }
    Ok(())
}

fn prune_legacy_index_files(index_root: &Path) -> Result<()> {
    prune_legacy_index_files_with_sync(index_root, fsync_directory)
}

fn prune_legacy_index_files_with_sync(
    index_root: &Path,
    synchronize: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<()> {
    crate::profiling::span!("lexical.cleanup.legacy");
    crate::profiling::count!("lexical.cleanup.legacy.calls", 1);
    let mut removal_attempted = false;
    for entry in fs::read_dir(index_root)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() || entry.file_name() == CURRENT_FILE {
            continue;
        }
        removal_attempted = true;
        if let Err(error) = fs::remove_file(entry.path())
            && error.kind() != io::ErrorKind::PermissionDenied
        {
            return Err(error)
                .with_context(|| format!("prune legacy index file {}", entry.path().display()));
        }
    }
    if removal_attempted {
        crate::profiling::count!("lexical.cleanup.legacy.sync_requests", 1);
        synchronize(index_root)?;
    } else {
        crate::profiling::count!("lexical.cleanup.legacy.sync_skips", 1);
    }
    Ok(())
}

fn try_lock_generation_exclusive(generation: &Path) -> Result<Option<File>> {
    try_lock_exclusive(&generation.join(GENERATION_LEASE_FILE))
}

fn try_lock_exclusive(path: &Path) -> Result<Option<File>> {
    use std::fs::TryLockError;

    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

fn atomic_write_current(index_root: &Path, generation_name: &str) -> Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(index_root)?;
    temp.write_all(format!("{generation_name}\n").as_bytes())?;
    fsync_file(temp.as_file())?;
    temp.persist(index_root.join(CURRENT_FILE))?;
    // The one drive-cache flush of publication: everything written before it lands with it.
    sync_directory(index_root)?;
    Ok(())
}

#[cfg(unix)]
fn sync_directory(dir: &Path) -> io::Result<()> {
    use std::fs::File;
    File::open(dir)?.sync_all()
}

/// Orders writes without a drive-cache flush; the next full sync makes them durable.
#[cfg(unix)]
fn fsync_directory(dir: &Path) -> io::Result<()> {
    fsync_file(&File::open(dir)?)
}

#[cfg(unix)]
fn fsync_file(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    if unsafe { libc::fsync(file.as_raw_fd()) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(unix))]
fn fsync_directory(dir: &Path) -> io::Result<()> {
    sync_directory(dir)
}

#[cfg(not(unix))]
fn fsync_file(file: &File) -> io::Result<()> {
    file.sync_all()
}

#[cfg(not(unix))]
fn sync_directory(_dir: &Path) -> io::Result<()> {
    Ok(())
}

fn build_schema() -> Result<Schema> {
    build_schema_with_canonical_record_id(true)
}

pub(crate) fn build_schema_with_canonical_record_id(
    include_canonical_record_id: bool,
) -> Result<Schema> {
    build_schema_with_options(include_canonical_record_id, true)
}

fn build_schema_with_options(
    include_canonical_record_id: bool,
    fast_session_identity: bool,
) -> Result<Schema> {
    let mut builder = SchemaBuilder::default();
    let session_identity_options = if fast_session_identity {
        STRING | STORED | FAST
    } else {
        STRING | STORED
    };

    if include_canonical_record_id {
        builder.add_text_field("canonical_record_id", STRING | STORED);
    }
    builder.add_u64_field("doc_id", INDEXED | STORED | FAST);
    builder.add_u64_field("ts", INDEXED | STORED | FAST);
    builder.add_text_field("project", STRING | STORED | FAST);
    builder.add_text_field("session_id", session_identity_options.clone());
    builder.add_u64_field("turn_id", INDEXED | STORED | FAST);
    builder.add_text_field("role", STRING | STORED | FAST);
    builder.add_text_field("source", session_identity_options.clone());

    // Keep the built-in name for old depot readers. The empty, unindexed marker
    // below distinguishes folded generations from old en_stem indexes, including
    // when sync groups segments by schema for merging.
    let text_indexing = TextFieldIndexing::default()
        .set_tokenizer("en_stem")
        .set_index_option(IndexRecordOption::WithFreqsAndPositions);
    let text_options = TextOptions::default()
        .set_indexing_options(text_indexing)
        .set_stored();
    builder.add_text_field("text", text_options);

    builder.add_text_field("tool_name", STRING | STORED | FAST);
    // Queries only parse against `text`, which already carries a tool result's content;
    // indexing these too roughly doubled each segment's vocabulary. Existing indexes keep
    // their on-disk schema until `memex index rebuild`.
    builder.add_text_field("tool_input", STORED);
    builder.add_text_field("tool_output", STORED);
    builder.add_text_field("event_id", STRING | STORED);
    builder.add_text_field("parent_event_id", STRING | STORED);
    builder.add_text_field("logical_parent_event_id", STRING | STORED);
    builder.add_text_field("parent_session_id", STRING | STORED);
    builder.add_text_field("thread_source", STRING | STORED);
    builder.add_text_field("conversation_kind", STRING | STORED | FAST);
    builder.add_text_field("parent_tool_use_id", STRING | STORED);
    builder.add_text_field("source_tool_use_id", STRING | STORED);
    builder.add_text_field("source_tool_assistant_uuid", STRING | STORED);
    builder.add_text_field("reader_metadata", STORED);
    builder.add_text_field("source_path", session_identity_options);
    builder.add_text_field(tokenizer::FOLDED_STEM, TextOptions::default());

    Ok(builder.build())
}

fn schema_is_current(schema: &Schema) -> bool {
    [
        "doc_id",
        "ts",
        "project",
        "session_id",
        "turn_id",
        "role",
        "source",
        "text",
        "tool_name",
        "tool_input",
        "tool_output",
        "event_id",
        "parent_event_id",
        "logical_parent_event_id",
        "parent_session_id",
        "thread_source",
        "conversation_kind",
        "parent_tool_use_id",
        "source_tool_use_id",
        "source_tool_assistant_uuid",
        "source_path",
    ]
    .into_iter()
    .all(|field| schema.get_field(field).is_ok())
}

fn load_fields(schema: Schema) -> Result<IndexFields> {
    let get = |name: &str| {
        schema
            .get_field(name)
            .map_err(|_| anyhow!(format!("missing field {name}")))
    };
    Ok(IndexFields {
        reader_metadata: schema.get_field("reader_metadata").ok(),
        canonical_record_id: schema.get_field("canonical_record_id").ok(),
        doc_id: get("doc_id")?,
        ts: get("ts")?,
        project: get("project")?,
        session_id: get("session_id")?,
        turn_id: get("turn_id")?,
        role: get("role")?,
        text: get("text")?,
        source: schema.get_field("source").ok(),
        tool_name: get("tool_name")?,
        tool_input: get("tool_input")?,
        tool_output: get("tool_output")?,
        event_id: get("event_id")?,
        parent_event_id: get("parent_event_id")?,
        logical_parent_event_id: get("logical_parent_event_id")?,
        parent_session_id: get("parent_session_id")?,
        thread_source: get("thread_source")?,
        conversation_kind: get("conversation_kind")?,
        parent_tool_use_id: get("parent_tool_use_id")?,
        source_tool_use_id: get("source_tool_use_id")?,
        source_tool_assistant_uuid: get("source_tool_assistant_uuid")?,
        source_path: get("source_path")?,
    })
}

/// A relevance fallback and optional disjoint phrase query. Long phrases receive
/// priority; other matches retain the conversational and full-query BM25 bonuses.
struct RelevanceQueries {
    fallback: Box<dyn Query>,
    phrase: Option<Box<dyn Query>>,
}

/// A query word is common when more than this share of indexed records contain it...
const COMMON_WORD_RECORD_SHARE: f64 = 0.005;
/// ...and at least this many do, so every word stays informative in a small index.
const COMMON_WORD_MIN_RECORDS: f64 = 100.0;

/// The query words that say what the search is about: those that are not common.
///
/// "did we ever figure out what quillmark is" is about `quillmark`; the other words occur in a large
/// share of all records and match by accident. A word that tokenizes into several terms
/// (`fuse_ranked_queries`) is judged by its rarest term.
fn informative_words<'a>(
    words: &[&'a str],
    fields: &IndexFields,
    index: &Index,
    searcher: &Searcher,
) -> Result<Vec<&'a str>> {
    let mut tokenizer = index.tokenizer_for_field(fields.text)?;
    // Document frequencies count deleted records until their segment is merged, so the total
    // has to count them too.
    let indexed: u64 = searcher
        .segment_readers()
        .iter()
        .map(|segment| u64::from(segment.max_doc()))
        .sum();
    let common_above = (indexed as f64 * COMMON_WORD_RECORD_SHARE).max(COMMON_WORD_MIN_RECORDS);
    let mut informative = Vec::new();
    for word in words {
        let mut rarest: Option<u64> = None;
        let mut tokens = tokenizer.token_stream(word);
        while let Some(token) = tokens.next() {
            let records = searcher.doc_freq(&Term::from_field_text(fields.text, &token.text))?;
            rarest = Some(rarest.map_or(records, |fewest| fewest.min(records)));
        }
        if rarest.is_some_and(|records| records as f64 <= common_above) {
            informative.push(*word);
        }
    }
    Ok(informative)
}

/// Query syntax matching each word literally, whatever characters it contains.
fn quoted_words(words: &[&str]) -> String {
    words
        .iter()
        .map(|word| format!("\"{}\"", word.replace('\\', "\\\\").replace('"', "\\\"")))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Two or three words are commonly topic keywords, where an answer using
/// different phrasing can be better than a verbatim echo of the question.
/// Reserve strict phrase priority for longer remembered passages.
const MIN_PHRASE_PRIORITY_TERMS: usize = 4;

fn build_relevance_queries(
    fields: &IndexFields,
    options: &QueryOptions,
    index: &Index,
    searcher: &Searcher,
) -> Result<RelevanceQueries> {
    use tantivy::query_grammar::{Delimiter, UserInputAst, UserInputLeaf};
    let base = build_query(fields, options, index)?;
    if options.query.trim().is_empty() || !options.roles.is_empty() || options.tool.is_some() {
        return Ok(RelevanceQueries {
            fallback: base,
            phrase: None,
        });
    }
    let conversation_roles = BooleanQuery::new(
        ["user", "assistant"]
            .into_iter()
            .map(|role| {
                (
                    Occur::Should,
                    Box::new(TermQuery::new(
                        Term::from_field_text(fields.role, role),
                        IndexRecordOption::Basic,
                    )) as Box<dyn Query>,
                )
            })
            .collect(),
    );
    let role_filter: Box<dyn Query> = Box::new(ConstScoreQuery::new(
        Box::new(UnscoredQuery(Arc::new(conversation_roles))),
        0.0,
    ));
    // Weight conversational text above tool echoes without imposing a hard tier.
    // Strong tool evidence remains eligible to outrank weak conversation matches. Role terms
    // contribute no score, so rare roles cannot dominate the text's relevance.
    let conversation_match = BooleanQuery::new(vec![
        (Occur::Must, base.box_clone()),
        (Occur::Must, role_filter.box_clone()),
    ]);
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![
        (Occur::Must, base),
        (
            Occur::Should,
            Box::new(BoostQuery::new(Box::new(conversation_match), 1.5)),
        ),
    ];
    let Ok(UserInputAst::Clause(children)) = tantivy::query_grammar::parse_query(&options.query)
    else {
        return Ok(RelevanceQueries {
            fallback: Box::new(BooleanQuery::new(clauses)),
            phrase: None,
        });
    };
    let plain_terms = children.len() > 1
        && children.iter().all(|(occur, child)| {
            if occur.is_some() {
                return false;
            }
            let UserInputAst::Leaf(leaf) = child else {
                return false;
            };
            let UserInputLeaf::Literal(literal) = leaf.as_ref() else {
                return false;
            };
            literal.field_name.is_none()
                && literal.delimiter == Delimiter::None
                && literal.slop == 0
                && !literal.prefix
        });
    if !plain_terms {
        return Ok(RelevanceQueries {
            fallback: Box::new(BooleanQuery::new(clauses)),
            phrase: None,
        });
    }
    let words: Vec<&str> = children
        .iter()
        .map(|(_, child)| {
            let UserInputAst::Leaf(leaf) = child else {
                unreachable!()
            };
            let UserInputLeaf::Literal(literal) = leaf.as_ref() else {
                unreachable!()
            };
            literal.phrase.as_str()
        })
        .collect();
    let mut parser = tantivy::query::QueryParser::for_index(index, vec![fields.text]);
    parser.set_conjunction_by_default();
    // Covering the query means covering what it is about. Requiring its common words too
    // rewarded records that happen to contain "did", "we" and "the" over records about the
    // subject. A query made only of common words keeps every word.
    let informative = informative_words(&words, fields, index, searcher)?;
    let covered = if informative.is_empty() || informative.len() == words.len() {
        parser.parse_query(&options.query)?
    } else {
        parser.parse_query(&quoted_words(&informative))?
    };
    let all_terms: Box<dyn Query> = Box::new(BooleanQuery::new(vec![
        (Occur::Must, covered),
        (Occur::Must, role_filter.box_clone()),
    ]));
    clauses.push((Occur::Should, Box::new(BoostQuery::new(all_terms, 2.0))));
    if children.len() < MIN_PHRASE_PRIORITY_TERMS {
        return Ok(RelevanceQueries {
            fallback: Box::new(BooleanQuery::new(clauses)),
            phrase: None,
        });
    }
    let phrase_text = words.join(" ");
    let phrase: Box<dyn Query> = Box::new(BooleanQuery::new(vec![
        (
            Occur::Must,
            parser.parse_query(&format!(
                "\"{}\"",
                phrase_text.replace('\\', "\\\\").replace('"', "\\\"")
            ))?,
        ),
        (Occur::Must, role_filter),
    ]));
    let relevance: Box<dyn Query> = Box::new(BooleanQuery::new(clauses));
    // Retrieve disjoint tiers before applying the candidate limit. A finite BM25
    // boost cannot keep a phrase in a long prompt ahead of short partial matches.
    // Tool echoes remain in the fallback tier rather than displacing conversation.
    let fallback = BooleanQuery::new(vec![
        (Occur::Must, relevance.box_clone()),
        (Occur::MustNot, phrase.box_clone()),
    ]);
    let exact = BooleanQuery::new(vec![
        (Occur::Must, relevance),
        (Occur::Must, Box::new(ConstScoreQuery::new(phrase, 0.0))),
    ]);
    Ok(RelevanceQueries {
        fallback: Box::new(fallback),
        phrase: Some(Box::new(exact)),
    })
}

/// Search among the records of some sessions, or all of them.
fn search_in<C: Collector>(
    searcher: &Searcher,
    query: &dyn Query,
    scope: Option<&[SessionScopeKey]>,
    collector: C,
) -> tantivy::Result<C::Fruit> {
    match scope {
        Some(scopes) => searcher.search(
            query,
            &ScopedCollector {
                inner: collector,
                scopes,
            },
        ),
        None => searcher.search(query, &collector),
    }
}

fn read_document(
    searcher: &Searcher,
    fetched: &remote::Documents,
    address: DocAddress,
) -> Result<TantivyDocument> {
    match fetched.get(&address) {
        Some(document) => Ok(document.clone()),
        None => Ok(searcher.doc(address)?),
    }
}

/// Tantivy's constant-score wrapper still builds BM25 weights for its children.
/// Disable that work for metadata filters, especially large session-scope unions.
#[derive(Debug, Clone)]
struct UnscoredQuery(Arc<dyn Query>);

impl Query for UnscoredQuery {
    fn weight(
        &self,
        scoring: tantivy::query::EnableScoring<'_>,
    ) -> tantivy::Result<Box<dyn tantivy::query::Weight>> {
        let disabled = match scoring {
            tantivy::query::EnableScoring::Enabled { searcher, .. } => {
                tantivy::query::EnableScoring::disabled_from_searcher(searcher)
            }
            disabled => disabled,
        };
        self.0.weight(disabled)
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        self.0.query_terms(visitor);
    }
}

/// Parse free text as query syntax, or as literal words when it is not valid syntax.
/// Pasted URLs, `TODO:` notes, `std::fs` paths, and stray quotes would otherwise read
/// as unknown fields or unbalanced phrases and fail the whole search.
pub(crate) fn parse_text_query(
    parser: &tantivy::query::QueryParser,
    text: &str,
) -> Result<Box<dyn Query>> {
    if let Ok(query) = parser.parse_query(text) {
        return Ok(query);
    }
    let literals = text
        .split_whitespace()
        .map(|word| word.replace(['"', '\\'], ""))
        .filter(|word| !word.is_empty())
        .map(|word| format!("\"{word}\""))
        .collect::<Vec<_>>()
        .join(" ");
    Ok(parser.parse_query(&literals)?)
}

fn build_query(
    fields: &IndexFields,
    options: &QueryOptions,
    index: &Index,
) -> Result<Box<dyn Query>> {
    let text_query: Box<dyn Query> = if options.query.trim().is_empty() {
        Box::new(AllQuery)
    } else {
        let parser = tantivy::query::QueryParser::for_index(index, vec![fields.text]);
        parse_text_query(&parser, &options.query)?
    };
    Ok(Box::new(filtered_text_query(fields, options, text_query)))
}

fn filtered_text_query(
    fields: &IndexFields,
    options: &QueryOptions,
    text_query: Box<dyn Query>,
) -> BooleanQuery {
    let mut clauses = vec![(Occur::Must, text_query)];

    if let Some(project) = &options.project {
        let term = Term::from_field_text(fields.project, project);
        clauses.push((
            Occur::Must,
            Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
        ));
    }

    if !options.roles.is_empty() {
        let role_terms = options
            .roles
            .iter()
            .map(|role| {
                (
                    Occur::Should,
                    Box::new(TermQuery::new(
                        Term::from_field_text(fields.role, role),
                        IndexRecordOption::Basic,
                    )) as Box<dyn Query>,
                )
            })
            .collect::<Vec<_>>();
        clauses.push((Occur::Must, Box::new(BooleanQuery::new(role_terms))));
    }

    if let Some(tool) = &options.tool {
        let term = Term::from_field_text(fields.tool_name, tool);
        clauses.push((
            Occur::Must,
            Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
        ));
    }

    if let Some(source) = options.source
        && let Some(field) = fields.source
    {
        let source_terms = source
            .storage_labels()
            .iter()
            .map(|label| {
                (
                    Occur::Should,
                    Box::new(TermQuery::new(
                        Term::from_field_text(field, label),
                        IndexRecordOption::Basic,
                    )) as Box<dyn Query>,
                )
            })
            .collect::<Vec<_>>();
        clauses.push((Occur::Must, Box::new(BooleanQuery::new(source_terms))));
    }

    if let Some(session_id) = &options.session_id {
        let term = Term::from_field_text(fields.session_id, session_id);
        clauses.push((
            Occur::Must,
            Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
        ));
    }

    if let Some(scope) = &options.session_scope {
        if scope.is_empty() {
            clauses.push((Occur::Must, Box::new(EmptyQuery)));
        } else {
            // Factor out source postings: intersecting the same large source
            // list once per session makes repository scopes unnecessarily costly.
            let mut by_source = std::collections::BTreeMap::<_, Vec<_>>::new();
            for key in scope {
                by_source
                    .entry(key.source.storage_label())
                    .or_default()
                    .push(key);
            }
            let alternatives = by_source
                .into_iter()
                .map(|(source, keys)| {
                    let sessions = keys
                        .into_iter()
                        .map(|key| {
                            let identity: Vec<(Occur, Box<dyn Query>)> = vec![
                                (
                                    Occur::Must,
                                    Box::new(TermQuery::new(
                                        Term::from_field_text(fields.session_id, &key.session_id),
                                        IndexRecordOption::Basic,
                                    )),
                                ),
                                (
                                    Occur::Must,
                                    Box::new(TermQuery::new(
                                        Term::from_field_text(fields.source_path, &key.source_path),
                                        IndexRecordOption::Basic,
                                    )),
                                ),
                            ];
                            (
                                Occur::Should,
                                Box::new(BooleanQuery::new(identity)) as Box<dyn Query>,
                            )
                        })
                        .collect();
                    let mut group: Vec<(Occur, Box<dyn Query>)> =
                        vec![(Occur::Must, Box::new(BooleanQuery::new(sessions)))];
                    if let Some(field) = fields.source {
                        group.push((
                            Occur::Must,
                            Box::new(TermQuery::new(
                                Term::from_field_text(field, source),
                                IndexRecordOption::Basic,
                            )),
                        ));
                    }
                    (
                        Occur::Should,
                        Box::new(BooleanQuery::new(group)) as Box<dyn Query>,
                    )
                })
                .collect();
            clauses.push((Occur::Must, Box::new(BooleanQuery::new(alternatives))));
        }
    }

    if options.since.is_some() || options.until.is_some() {
        let start = options.since.unwrap_or(0);
        let end = options.until.unwrap_or(u64::MAX);
        let range = RangeQuery::new_u64_bounds(
            "ts".to_string(),
            Bound::Included(start),
            Bound::Included(end),
        );
        clauses.push((Occur::Must, Box::new(range)));
    }

    // Only the parsed query contributes relevance. Metadata scopes must not
    // reward rare session IDs or change scores when an equivalent project
    // filter is expressed as a set of session identities.
    for (_, filter) in clauses.iter_mut().skip(1) {
        *filter = Box::new(ConstScoreQuery::new(
            Box::new(UnscoredQuery(Arc::from(filter.box_clone()))),
            0.0,
        ));
    }
    BooleanQuery::new(clauses)
}

pub(crate) fn record_from_doc(fields: &IndexFields, doc: &TantivyDocument) -> Record {
    let get_str = |field: Field| -> Option<String> {
        doc.get_first(field)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    };

    let get_u64 =
        |field: Field| -> u64 { doc.get_first(field).and_then(|v| v.as_u64()).unwrap_or(0) };

    let source_path = get_str(fields.source_path).unwrap_or_default();
    let source = fields
        .source
        .and_then(get_str)
        .and_then(|label| crate::types::SourceKind::from_label(&label))
        .unwrap_or_else(|| crate::types::SourceKind::from_path(&source_path));
    Record {
        source,
        doc_id: get_u64(fields.doc_id),
        ts: get_u64(fields.ts),
        project: get_str(fields.project).unwrap_or_default(),
        session_id: get_str(fields.session_id).unwrap_or_default(),
        turn_id: get_u64(fields.turn_id) as u32,
        role: get_str(fields.role).unwrap_or_default(),
        text: get_str(fields.text).unwrap_or_default(),
        tool_name: get_str(fields.tool_name),
        tool_input: get_str(fields.tool_input),
        tool_output: get_str(fields.tool_output),
        links: RecordLinks {
            event_id: get_str(fields.event_id),
            parent_event_id: get_str(fields.parent_event_id),
            logical_parent_event_id: get_str(fields.logical_parent_event_id),
            parent_session_id: get_str(fields.parent_session_id),
            thread_source: get_str(fields.thread_source),
            conversation_kind: get_str(fields.conversation_kind),
            parent_tool_use_id: get_str(fields.parent_tool_use_id),
            source_tool_use_id: get_str(fields.source_tool_use_id),
            source_tool_assistant_uuid: get_str(fields.source_tool_assistant_uuid),
            ..fields
                .reader_metadata
                .and_then(get_str)
                .and_then(|json| serde_json::from_str(&json).ok())
                .unwrap_or_default()
        },
        source_path,
    }
}

fn add_optional_text(doc: &mut TantivyDocument, field: Field, value: &Option<String>) {
    if let Some(value) = value {
        doc.add_text(field, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_payload_fields_are_stored_without_indexing() {
        let schema = build_schema().unwrap();
        for name in ["tool_input", "tool_output"] {
            let field = schema.get_field(name).unwrap();
            let entry = schema.get_field_entry(field);
            assert!(entry.is_stored(), "{name} must remain retrievable");
            assert!(
                !entry.is_indexed(),
                "{name} must not duplicate the text vocabulary"
            );
        }
    }
    use tantivy::schema::TEXT;

    fn test_record(doc_id: u64, text: &str) -> Record {
        Record {
            source: crate::types::SourceKind::Codex,
            doc_id,
            ts: doc_id,
            project: "memex".to_string(),
            session_id: "session".to_string(),
            turn_id: doc_id as u32,
            role: "user".to_string(),
            text: text.to_string(),
            tool_name: None,
            tool_input: None,
            tool_output: None,
            links: RecordLinks::default(),
            source_path: "session.jsonl".to_string(),
        }
    }

    #[test]
    fn small_ingest_produces_one_segment() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create_for_continuous_ingest(temp.path()).unwrap();
        let mut writer = index.writer_for_ingest(Some(1024)).unwrap();
        for id in 0..32 {
            index
                .add_record(&mut writer, &test_record(id, "small update"))
                .unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        assert_eq!(index.index.searchable_segment_metas().unwrap().len(), 1);
        assert_eq!(index.doc_count().unwrap(), 32);
    }

    /// Every indexing worker that receives a record publishes its own segment, so a refresh of
    /// a few megabytes and a few hundred records must be indexed by one worker.
    #[test]
    fn a_few_megabytes_of_new_input_index_into_one_segment() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create_for_continuous_ingest(temp.path()).unwrap();
        let mut writer = index.writer_for_ingest(Some(4 * 1024 * 1024)).unwrap();
        for id in 0..300 {
            let text = format!("record {id} ").repeat(1500);
            index
                .add_record(&mut writer, &test_record(id, &text))
                .unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        assert_eq!(index.segment_count().unwrap(), 1);
        assert_eq!(index.doc_count().unwrap(), 300);
        // Past one worker's share, a refresh still indexes in parallel.
        assert_ne!(
            ingest_writer_threads(Some(4 * INGEST_BYTES_PER_WRITER_THREAD)),
            Some(1)
        );
    }

    #[test]
    fn doc_count_from_segment_metas_matches_a_searcher() {
        let searched = |index: &SearchIndex| index.reader().unwrap().searcher().num_docs() as usize;
        let temp = tempfile::tempdir().unwrap();
        let staging = SearchIndex::open_or_create_for_continuous_ingest(temp.path()).unwrap();
        let mut writer = staging.writer_for_ingest(Some(1024)).unwrap();
        for id in 0..10 {
            let mut record = test_record(id, "counted");
            record.source_path = format!("{}.jsonl", id % 3);
            staging.add_record(&mut writer, &record).unwrap();
            if id % 4 == 3 {
                writer.commit().unwrap();
            }
        }
        writer.commit().unwrap();
        staging.delete_by_source_path(&mut writer, "1.jsonl");
        // Neither count sees a delete before it is committed.
        assert_eq!(staging.doc_count().unwrap(), 10);
        assert_eq!(searched(&staging), 10);
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        assert!(staging.segment_count().unwrap() > 1);
        assert_eq!(staging.doc_count().unwrap(), 7);
        assert_eq!(staging.doc_count().unwrap(), searched(&staging));

        staging.publish_generation().unwrap();
        let sealed = SearchIndex::open_or_create(temp.path()).unwrap();
        assert!(!sealed.is_writable());
        assert_eq!(sealed.doc_count().unwrap(), 7);
        assert_eq!(sealed.doc_count().unwrap(), searched(&sealed));
    }

    /// The stored-document lookup that `doc_ids_by_sources` replaced.
    fn stored_doc_ids(index: &SearchIndex, query: &dyn Query) -> HashSet<u64> {
        let searcher = index.reader().unwrap().searcher();
        let limit = (searcher.num_docs() as usize).max(1);
        searcher
            .search(query, &TopDocs::with_limit(limit))
            .unwrap()
            .into_iter()
            .filter_map(|(_, address)| {
                searcher
                    .doc::<TantivyDocument>(address)
                    .unwrap()
                    .get_first(index.fields.doc_id)
                    .and_then(|value| value.as_u64())
            })
            .collect()
    }

    #[test]
    fn source_doc_ids_from_the_fast_field_match_the_stored_documents() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create_for_continuous_ingest(temp.path()).unwrap();
        let mut writer = index.writer_for_ingest(Some(1024)).unwrap();
        let mut doc_id = 0;
        for _segment in 0..3 {
            for path in ["a.jsonl", "b.jsonl", "c.jsonl"] {
                for session in ["s1", "s2"] {
                    let mut record = test_record(doc_id, "text");
                    record.source_path = path.to_string();
                    record.session_id = session.to_string();
                    index.add_record(&mut writer, &record).unwrap();
                    doc_id += 1;
                }
            }
            writer.commit().unwrap();
        }
        let scope = |path: &str, session: &str| SessionScope {
            source_path: path.to_string(),
            session_id: session.to_string(),
        };
        // A committed delete leaves tombstones in every segment.
        index
            .delete_by_source_scope(&mut writer, &scope("b.jsonl", "s2"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        assert_eq!(index.segment_count().unwrap(), 3);

        let paths = ["a.jsonl", "b.jsonl", "c.jsonl", "missing.jsonl"];
        let scopes = [
            scope("a.jsonl", "s1"),
            scope("b.jsonl", "s2"),
            scope("c.jsonl", "s2"),
            scope("c.jsonl", "missing"),
        ];
        let path_query = |path: &str| {
            TermQuery::new(
                Term::from_field_text(index.fields.source_path, path),
                IndexRecordOption::Basic,
            )
        };
        let mut everything = HashSet::new();
        for path in paths {
            let expected = stored_doc_ids(&index, &path_query(path));
            assert_eq!(
                index.doc_ids_by_sources(&[], [path]).unwrap(),
                expected,
                "{path}"
            );
            let mut sorted = expected.iter().copied().collect::<Vec<_>>();
            sorted.sort_unstable();
            assert_eq!(index.doc_ids_by_source_path(path).unwrap(), sorted);
            everything.extend(expected);
        }
        for scope in &scopes {
            let expected = stored_doc_ids(&index, &source_scope_query(&index.fields, scope));
            assert_eq!(
                index
                    .doc_ids_by_sources(std::slice::from_ref(scope), std::iter::empty())
                    .unwrap(),
                expected,
                "{scope:?}"
            );
            everything.extend(expected);
        }
        assert!(
            index
                .doc_ids_by_source_path("missing.jsonl")
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            index.doc_ids_by_sources(&scopes, paths).unwrap(),
            everything
        );
        assert_eq!(everything.len(), 15);
    }

    #[test]
    fn continuous_ingest_never_merges_and_the_shared_reader_sees_each_commit() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create_for_continuous_ingest(temp.path()).unwrap();
        let mut writer = index.writer_for_ingest(Some(1024)).unwrap();
        for id in 0..6 {
            index
                .add_record(&mut writer, &test_record(id, "deferred"))
                .unwrap();
            writer.commit().unwrap();
            assert_eq!(index.doc_count().unwrap(), id as usize + 1);
        }
        writer.wait_merging_threads().unwrap();
        assert_eq!(index.segment_count().unwrap(), 6);
    }

    #[test]
    fn compaction_folds_small_segments_and_keeps_the_largest() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create_for_continuous_ingest(temp.path()).unwrap();
        let mut writer = index.writer_for_ingest(Some(1024)).unwrap();
        for id in 0..40 {
            index
                .add_record(&mut writer, &test_record(id, "big"))
                .unwrap();
        }
        writer.commit().unwrap();
        for id in 40..46 {
            index
                .add_record(&mut writer, &test_record(id, "small"))
                .unwrap();
            writer.commit().unwrap();
        }
        writer.wait_merging_threads().unwrap();
        assert_eq!(index.segment_count().unwrap(), 7);
        assert_eq!(index.compact_small_segments(1).unwrap(), 6);
        assert_eq!(index.segment_count().unwrap(), 2);
        assert_eq!(index.doc_count().unwrap(), 46);
        assert_eq!(index.compact_small_segments(1).unwrap(), 0);
    }

    fn seed_compaction(dir: &Path) -> SearchIndex {
        let index = SearchIndex::open_or_create_for_continuous_ingest(dir).unwrap();
        let mut writer = index.writer_for_ingest(Some(1024)).unwrap();
        for id in 1..=318 {
            index
                .add_record(&mut writer, &test_record(id, "seed"))
                .unwrap();
            if id % 100 == 0 || (id > 300 && id % 2 == 0) {
                writer.commit().unwrap();
            }
        }
        writer.wait_merging_threads().unwrap();
        index.publish_generation().unwrap();
        SearchIndex::open_existing(dir).unwrap()
    }

    #[test]
    fn compaction_leaves_a_byte_heavy_peer_in_place_even_with_the_same_doc_count() {
        let tmp = tempfile::tempdir().unwrap();
        let seed = seed_compaction(tmp.path());
        let ids = seed.index.searchable_segment_ids().unwrap();
        let append = SearchIndex::open_or_create_for_continuous_ingest(tmp.path()).unwrap();
        let mut writer = append.writer_for_ingest(Some(1024)).unwrap();
        for id in 319..=320 {
            let mut record = test_record(id, "seed");
            record.tool_output = Some((0..8192).map(|i| format!("{i:08x}")).collect());
            append.add_record(&mut writer, &record).unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let heavy = append
            .index
            .searchable_segment_ids()
            .unwrap()
            .into_iter()
            .find(|s| !ids.contains(s))
            .unwrap();
        append.publish_generation().unwrap();
        let base = SearchIndex::open_existing(tmp.path()).unwrap();
        assert!(
            base.needs_compaction(&reclaim_backoff::ReclaimBackoff::default().rule(0))
                .unwrap()
        );
        let merge = SearchIndex::open_or_create_for_ingest(tmp.path()).unwrap();
        assert_eq!(
            merge
                .compact_small_segments(COMPACTION_RETAINED_SEGMENTS)
                .unwrap(),
            9
        );
        assert!(merge.publish_compaction(&base).unwrap());
        let current = SearchIndex::open_existing(tmp.path()).unwrap();
        assert!(
            current
                .index
                .searchable_segment_ids()
                .unwrap()
                .contains(&heavy)
        );
        assert_eq!(current.doc_count().unwrap(), 320);
        assert!(
            !current
                .needs_compaction(&reclaim_backoff::ReclaimBackoff::default().rule(0))
                .unwrap()
        );
    }

    #[test]
    fn compaction_preserves_concurrent_appends_and_unrelated_deletes_after_gc() {
        let tmp = tempfile::tempdir().unwrap();
        {
            let base = seed_compaction(tmp.path());
            let merge = SearchIndex::open_or_create_for_ingest(tmp.path()).unwrap();
            assert_eq!(
                merge
                    .compact_small_segments(COMPACTION_RETAINED_SEGMENTS)
                    .unwrap(),
                9
            );
            let merged = merge
                .index
                .searchable_segment_metas()
                .unwrap()
                .into_iter()
                .find(|s| s.num_docs() == 18)
                .unwrap()
                .id();
            let append = SearchIndex::open_or_create_for_continuous_ingest(tmp.path()).unwrap();
            let mut writer = append.writer_for_ingest(Some(1024)).unwrap();
            writer.delete_term(Term::from_field_u64(append.fields.doc_id, 1));
            append
                .add_record(&mut writer, &test_record(319, "concurrent"))
                .unwrap();
            writer.commit().unwrap();
            writer.wait_merging_threads().unwrap();
            append.publish_generation().unwrap();
            let latest = append.index.load_metas().unwrap();
            assert!(merge.publish_compaction(&base).unwrap());
            let current = SearchIndex::open_existing(tmp.path()).unwrap();
            assert_eq!(current.index.load_metas().unwrap().opstamp, latest.opstamp);
            assert!(
                current
                    .index
                    .searchable_segment_ids()
                    .unwrap()
                    .contains(&merged)
            );
            assert_eq!(current.segment_count().unwrap(), 5);
        }
        SearchIndex::garbage_collect_generations_offline(tmp.path(), false).unwrap();
        let current = SearchIndex::open_existing(tmp.path()).unwrap();
        assert_eq!(current.doc_count().unwrap(), 318);
        assert!(current.get_by_doc_id(1).unwrap().is_none());
        for id in [2, 301, 318, 319] {
            assert_eq!(current.get_by_doc_id(id).unwrap().unwrap().doc_id, id);
        }
        let next = SearchIndex::open_or_create_for_continuous_ingest(tmp.path()).unwrap();
        let mut writer = next.writer_for_ingest(Some(1024)).unwrap();
        writer.delete_term(Term::from_field_u64(next.fields.doc_id, 301));
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        next.publish_generation().unwrap();
        let latest = SearchIndex::open_existing(tmp.path()).unwrap();
        assert!(latest.get_by_doc_id(301).unwrap().is_none());
        assert_eq!(latest.doc_count().unwrap(), 317);
    }

    #[test]
    fn compaction_rejects_deletions_from_merged_segments() {
        let tmp = tempfile::tempdir().unwrap();
        let base = seed_compaction(tmp.path());
        let merge = SearchIndex::open_or_create_for_ingest(tmp.path()).unwrap();
        assert_eq!(
            merge
                .compact_small_segments(COMPACTION_RETAINED_SEGMENTS)
                .unwrap(),
            9
        );
        let update = SearchIndex::open_or_create_for_continuous_ingest(tmp.path()).unwrap();
        let mut writer = update.writer_for_ingest(Some(1024)).unwrap();
        writer.delete_term(Term::from_field_u64(update.fields.doc_id, 301));
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        update.publish_generation().unwrap();
        assert!(!merge.publish_compaction(&base).unwrap());
        let current = SearchIndex::open_existing(tmp.path()).unwrap();
        assert_eq!(current.snapshot_version(), update.snapshot_version());
        assert!(current.get_by_doc_id(301).unwrap().is_none());
        assert_eq!(current.doc_count().unwrap(), 317);
    }

    #[test]
    fn compaction_includes_one_document_below_five_percent() {
        for total in [20, 21, 39, 40] {
            let temp = tempfile::tempdir().unwrap();
            let index = SearchIndex::open_or_create_for_continuous_ingest(temp.path()).unwrap();
            let mut writer = index.writer_for_ingest(Some(1024)).unwrap();
            for id in 0..total - 1 {
                index
                    .add_record(&mut writer, &test_record(id, "large"))
                    .unwrap();
            }
            writer.commit().unwrap();
            index
                .add_record(&mut writer, &test_record(total, "small"))
                .unwrap();
            writer.commit().unwrap();
            writer.wait_merging_threads().unwrap();
            assert_eq!(
                index.small_segment_count(1).unwrap(),
                usize::from(total > 20)
            );
        }
    }

    #[test]
    fn failed_shared_file_publication_keeps_the_previous_current_generation() {
        let temp = tempfile::tempdir().unwrap();
        let first = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
        let mut writer = first.writer().unwrap();
        first
            .add_record(&mut writer, &test_record(1, "original"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        first.publish_generation().unwrap();
        let current = fs::read(temp.path().join(CURRENT_FILE)).unwrap();
        let update = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
        let mut writer = update.writer().unwrap();
        update
            .add_record(&mut writer, &test_record(2, "replacement"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let staging = &update.pending_generation.as_ref().unwrap().staging_dir;
        let file = fs::read_dir(staging)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "store")
            })
            .unwrap();
        fs::remove_file(file).unwrap();
        assert!(update.publish_generation().is_err());
        assert_eq!(fs::read(temp.path().join(CURRENT_FILE)).unwrap(), current);
        assert_eq!(
            SearchIndex::open_or_create(temp.path())
                .unwrap()
                .doc_count()
                .unwrap(),
            1
        );
    }

    #[cfg(unix)]
    #[test]
    fn index_reader_keeps_its_generation_lease_after_search_index_is_dropped() {
        let temp = tempfile::tempdir().unwrap();
        let first = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
        let mut writer = first.writer().unwrap();
        first
            .add_record(&mut writer, &test_record(1, "old snapshot"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        first.publish_generation().unwrap();
        drop(first);
        let snapshot = SearchIndex::open_or_create(temp.path()).unwrap();
        let reader = snapshot.reader().unwrap();
        drop(snapshot);
        let update = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
        let mut writer = update.writer().unwrap();
        update
            .add_record(&mut writer, &test_record(2, "new snapshot"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        update.publish_generation().unwrap();
        drop(update);
        reader.reload().unwrap();
        assert_eq!(reader.searcher().num_docs(), 1);
        assert!(SearchIndex::garbage_collect_generations_offline(temp.path(), false).is_err());
        drop(reader);
        SearchIndex::garbage_collect_generations_offline(temp.path(), false).unwrap();
        assert_eq!(
            SearchIndex::open_or_create(temp.path())
                .unwrap()
                .doc_count()
                .unwrap(),
            2
        );
    }

    fn create_stale_schema_index(dir: &Path) {
        let mut builder = SchemaBuilder::default();
        builder.add_u64_field("doc_id", INDEXED | STORED);
        builder.add_u64_field("ts", FAST | STORED | INDEXED);
        builder.add_text_field("project", STRING | STORED);
        builder.add_text_field("session_id", STRING | STORED);
        builder.add_u64_field("turn_id", FAST | STORED);
        builder.add_text_field("role", STRING | STORED);
        builder.add_text_field("source", STRING | STORED);
        builder.add_text_field("text", TEXT | STORED);
        builder.add_text_field("tool_name", STRING | STORED);
        builder.add_text_field("tool_input", TEXT | STORED);
        builder.add_text_field("tool_output", TEXT | STORED);
        builder.add_text_field("source_path", STRING | STORED);

        let index = Index::create_in_dir(dir, builder.build()).expect("create stale index");
        drop(index);
        std::fs::write(dir.join("sentinel"), "keep").expect("write sentinel");
    }

    #[test]
    fn read_only_open_preserves_stale_schema_index() {
        let tmp = tempfile::tempdir().expect("tempdir");
        create_stale_schema_index(tmp.path());

        let err = match SearchIndex::open_or_create(tmp.path()) {
            Ok(_) => panic!("stale index unexpectedly opened"),
            Err(err) => err,
        };

        assert!(err.to_string().contains("index schema"));
        assert!(tmp.path().join("meta.json").exists());
        assert!(tmp.path().join("sentinel").exists());
    }

    #[test]
    fn reader_metadata_round_trips_without_changing_record_sequence() {
        let tmp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(tmp.path()).unwrap();
        let mut writer = index.writer().unwrap();
        let mut record = test_record(1, "Turn completed");
        record.links.source_turn_id = Some("provider-turn".to_string());
        record.links.legacy_turn_id = Some(0);
        record.links.source_record_offset = Some(123);
        record.links.tool_result_is_error = Some(true);
        record.links.assistant_phase = Some("final_answer".to_string());
        record.links.lifecycle_event = Some("task_complete".to_string());
        record.links.source_record_type = Some("event_msg/task_complete".to_string());
        record.links.source_content =
            Some(r#"[{"type":"input_image","image_url":"/tmp/photo.png"}]"#.to_string());
        index.add_record(&mut writer, &record).unwrap();
        writer.commit().unwrap();
        let rows = index
            .records_by_context_scope(Some("session"), Some(crate::types::SourceKind::Codex))
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].turn_id, record.turn_id);
        assert_eq!(
            serde_json::to_value(&rows[0].links).unwrap(),
            serde_json::to_value(&record.links).unwrap()
        );
    }

    #[test]
    fn missing_reader_metadata_requires_explicit_migration() {
        let tmp = tempfile::tempdir().unwrap();
        let mut schema =
            serde_json::to_value(build_schema_with_canonical_record_id(true).unwrap()).unwrap();
        schema
            .as_array_mut()
            .unwrap()
            .retain(|field| field["name"] != "reader_metadata");
        let schema: Schema = serde_json::from_value(schema).unwrap();
        drop(Index::create_in_dir(tmp.path(), schema).unwrap());
        let legacy = SearchIndex::open_or_create(tmp.path()).unwrap();
        assert!(legacy.fields.reader_metadata.is_none());
        let mut writer = legacy.writer().unwrap();
        legacy
            .add_record(&mut writer, &test_record(1, "legacy record"))
            .unwrap();
        writer.commit().unwrap();
        drop(writer);
        assert!(SearchIndex::open_or_create_for_ingest(tmp.path()).is_err());
        assert_eq!(
            SearchIndex::open_or_create(tmp.path())
                .unwrap()
                .doc_count()
                .unwrap(),
            1
        );
    }

    #[test]
    fn legacy_current_schema_remains_readable_without_canonical_record_id() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let schema = build_schema_with_canonical_record_id(false).expect("legacy schema");
        let raw = Index::create_in_dir(tmp.path(), schema).expect("legacy index");
        drop(raw);

        let index = SearchIndex::open_or_create(tmp.path()).expect("open legacy index");
        assert!(index.fields.canonical_record_id.is_none());
        let mut writer = index.writer().expect("legacy writer");
        let record = test_record(1, "legacy");
        index
            .add_record(&mut writer, &record)
            .expect("add legacy record");
        writer.commit().expect("commit legacy record");
        assert_eq!(
            index
                .records_by_context_scope(Some("session"), Some(crate::types::SourceKind::Codex))
                .expect("scoped legacy fallback")
                .len(),
            1
        );
        assert!(
            index
                .records_by_canonical_id("rid1_missing")
                .expect("legacy canonical lookup")
                .is_none()
        );
        let selector = crate::retrieval::ContextSelector::record_id(
            crate::retrieval::canonical_record_id(&record),
        )
        .with_scope(Some(record.session_id.clone()), Some(record.source));
        assert_eq!(
            crate::retrieval::resolve_record(&index, &selector)
                .expect("legacy scoped record-ID fallback")
                .doc_id,
            record.doc_id
        );
    }

    #[test]
    fn legacy_session_around_resolves_scoped_stored_record_ids() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let schema = build_schema_with_canonical_record_id(false).expect("legacy schema");
        let raw = Index::create_in_dir(tmp.path(), schema).expect("legacy index");
        drop(raw);

        let index = SearchIndex::open_or_create(tmp.path()).expect("open legacy index");
        let mut writer = index.writer().expect("legacy writer");
        let before = test_record(1, "before");
        let mut anchor = test_record(2, "anchor");
        anchor.links.event_id = Some("shared-native-event".to_string());
        let after = test_record(3, "after");
        let mut other_path = anchor.clone();
        other_path.doc_id = 4;
        other_path.source_path = "other.jsonl".to_string();
        for record in [&before, &anchor, &after, &other_path] {
            index
                .add_record(&mut writer, record)
                .expect("add legacy record");
        }
        writer.commit().expect("commit legacy records");
        let anchor_id = crate::retrieval::canonical_record_id(&anchor);

        let resolved = index
            .records_by_canonical_id_in_session_scope(
                &anchor_id,
                "session",
                Some("session.jsonl"),
                Some(crate::types::SourceKind::Codex),
            )
            .expect("resolve legacy anchor");
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].doc_id, anchor.doc_id);

        let (records, total, offset) = index
            .records_by_session_scope_around(
                "session",
                Some("session.jsonl"),
                Some(crate::types::SourceKind::Codex),
                &anchor_id,
                3,
            )
            .expect("legacy around read")
            .expect("legacy anchor");
        assert_eq!(total, 3);
        assert_eq!(offset, 0);
        assert_eq!(
            records
                .into_iter()
                .map(|record| record.doc_id)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );

        for (record_id, path, source) in [
            (
                "rid1_missing",
                "session.jsonl",
                crate::types::SourceKind::Codex,
            ),
            (
                anchor_id.as_str(),
                "missing.jsonl",
                crate::types::SourceKind::Codex,
            ),
            (
                anchor_id.as_str(),
                "session.jsonl",
                crate::types::SourceKind::Claude,
            ),
        ] {
            assert!(
                index
                    .records_by_session_scope_around(
                        "session",
                        Some(path),
                        Some(source),
                        record_id,
                        3,
                    )
                    .expect("scoped legacy miss")
                    .is_none()
            );
        }
    }

    #[test]
    fn canonical_and_session_path_lookups_use_exact_index_fields() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let first = test_record(1, "first");
        let mut other_path = test_record(2, "other path");
        other_path.source_path = "other.jsonl".to_string();
        let mut writer = index.writer().expect("writer");
        index.add_record(&mut writer, &first).expect("add first");
        index
            .add_record(&mut writer, &other_path)
            .expect("add other path");
        writer.commit().expect("commit");

        let record_id = crate::retrieval::canonical_record_id(&first);
        let exact = index
            .records_by_canonical_id(&record_id)
            .expect("canonical lookup")
            .expect("canonical field");
        assert_eq!(exact.len(), 1);
        assert_eq!(exact[0].doc_id, first.doc_id);

        let scoped = index
            .records_by_session_path(first.source, &first.session_id, &first.source_path)
            .expect("session path lookup");
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[0].doc_id, first.doc_id);
    }

    #[test]
    fn recent_records_since_uses_inclusive_indexed_timestamp_filter() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut writer = index.writer().expect("writer");
        let mut records = [
            test_record(1, "before"),
            test_record(2, "boundary"),
            test_record(3, "after"),
            test_record(4, "other project"),
            test_record(5, "other source"),
        ];
        for (record, ts) in records.iter_mut().zip([99, 100, 101, 102, 103]) {
            record.ts = ts;
        }
        records[3].project = "other".to_string();
        records[4].source = crate::types::SourceKind::Claude;
        for record in &records {
            index.add_record(&mut writer, record).expect("add record");
        }
        writer.commit().expect("commit records");

        let recent = index
            .recent_records_filtered_since(10, Some(SourceFilter::Codex), Some("memex"), Some(100))
            .expect("recent range");
        assert_eq!(
            recent
                .into_iter()
                .map(|record| (record.ts, record.text))
                .collect::<Vec<_>>(),
            vec![(101, "after".to_string()), (100, "boundary".to_string())]
        );
    }

    #[test]
    fn timestamp_search_orders_ties_by_doc_id_across_segments() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut writer = index.writer().expect("writer");
        for doc_id in [1, 3, 2] {
            let mut record = test_record(doc_id, "shared needle");
            record.session_id = format!("session-{doc_id}");
            record.source_path = format!("session-{doc_id}.jsonl");
            record.ts = 42;
            index.add_record(&mut writer, &record).expect("add record");
            writer.commit().expect("commit segment");
        }

        let options = QueryOptions {
            query: "needle".to_string(),
            project: Some("memex".to_string()),
            roles: Vec::new(),
            tool: None,
            session_id: None,
            session_scope: None,
            source: None,
            since: None,
            until: None,
            limit: 3,
        };
        let doc_ids = |order| {
            index
                .search_by_timestamp(&options, order)
                .expect("timestamp search")
                .into_iter()
                .map(|record| record.doc_id)
                .collect::<Vec<_>>()
        };

        assert_eq!(doc_ids(TimestampOrder::Newest), vec![3, 2, 1]);
        assert_eq!(doc_ids(TimestampOrder::Oldest), vec![1, 2, 3]);
    }

    #[test]
    fn session_path_pages_preserve_global_tie_order_across_boundaries() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut writer = index.writer().expect("writer");
        for doc_id in (1..=1_200).rev() {
            let mut record = test_record(doc_id, "same turn");
            record.turn_id = 7;
            record.source_path = if doc_id % 2 == 0 {
                "other.jsonl".to_string()
            } else {
                "selected.jsonl".to_string()
            };
            index
                .add_record(&mut writer, &record)
                .expect("add tied record");
        }
        writer.commit().expect("commit tied records");

        let (first, total) = index
            .records_by_session_path_page("session", Some("selected.jsonl"), 0, 500)
            .expect("first page");
        let (second, second_total) = index
            .records_by_session_path_page("session", Some("selected.jsonl"), 500, 500)
            .expect("second page");
        let actual = first
            .into_iter()
            .chain(second)
            .map(|record| record.doc_id)
            .collect::<Vec<_>>();
        let expected = (1..=1_200)
            .filter(|doc_id| doc_id % 2 == 1)
            .collect::<Vec<_>>();

        assert_eq!(total, 600);
        assert_eq!(second_total, total);
        assert_eq!(actual, expected);
    }

    #[test]
    fn session_around_uses_doc_id_to_rank_tied_records() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut writer = index.writer().expect("writer");
        let mut anchor_id = String::new();
        for doc_id in (1..=1_200).rev() {
            let mut record = test_record(doc_id, "same turn and timestamp");
            record.turn_id = 7;
            record.ts = 42;
            record.links.event_id = Some(format!("event-{doc_id}"));
            if doc_id == 600 {
                anchor_id = crate::retrieval::canonical_record_id(&record);
            }
            index.add_record(&mut writer, &record).expect("add record");
        }
        writer.commit().expect("commit tied records");

        let (records, total, offset) = index
            .records_by_session_path_around("session", Some("session.jsonl"), &anchor_id, 5)
            .expect("around page")
            .expect("anchor");

        assert_eq!(total, 1_200);
        assert_eq!(offset, 597);
        assert_eq!(
            records
                .into_iter()
                .map(|record| record.doc_id)
                .collect::<Vec<_>>(),
            vec![598, 599, 600, 601, 602]
        );
    }

    #[test]
    fn legacy_snapshot_version_changes_after_commit() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut writer = index.writer().expect("writer");
        index
            .add_record(&mut writer, &test_record(1, "first"))
            .expect("add first");
        writer.commit().expect("commit first");
        drop(writer);
        drop(index);
        let first = SearchIndex::open_or_create(tmp.path())
            .expect("first snapshot")
            .snapshot_version()
            .to_string();

        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut writer = index.writer().expect("writer");
        index
            .add_record(&mut writer, &test_record(2, "second"))
            .expect("add second");
        writer.commit().expect("commit second");
        drop(writer);
        drop(index);
        let second = SearchIndex::open_or_create(tmp.path())
            .expect("second snapshot")
            .snapshot_version()
            .to_string();

        assert_ne!(first, second);
    }

    #[test]
    fn fast_scope_ranking_matches_legacy_boolean_scopes() {
        let root = tempfile::tempdir().unwrap();
        let mut outcomes = Vec::new();
        for fast in [false, true] {
            let dir = root.path().join(fast.to_string());
            std::fs::create_dir(&dir).unwrap();
            drop(
                Index::create_in_dir(&dir, build_schema_with_options(true, fast).unwrap()).unwrap(),
            );
            let index = SearchIndex::open_or_create(&dir).unwrap();
            let mut writer = index.index.writer_with_num_threads(1, 15_000_000).unwrap();
            writer.set_merge_policy(Box::new(NoMergePolicy));
            let mut scopes = Vec::new();
            for id in 1..=6 {
                let text = if id % 2 == 0 {
                    "prepare the amber gallery display"
                } else {
                    "amber gallery"
                };
                let mut record = test_record(id, text);
                record.source = if id <= 3 {
                    crate::types::SourceKind::Codex
                } else {
                    crate::types::SourceKind::Claude
                };
                record.session_id = format!("session-{}", id % 2);
                record.source_path = format!("/fixture/{}.jsonl", id % 3);
                if [2, 3, 4].contains(&id) {
                    scopes.push(SessionScopeKey {
                        source: record.source,
                        session_id: record.session_id.clone(),
                        source_path: record.source_path.clone(),
                    });
                }
                index.add_record(&mut writer, &record).unwrap();
                if id % 3 == 0 {
                    writer.commit().unwrap();
                }
            }
            writer.wait_merging_threads().unwrap();
            scopes.push(SessionScopeKey {
                source: crate::types::SourceKind::Codex,
                session_id: "absent".into(),
                source_path: "/absent".into(),
            });
            let mut hits = Vec::new();
            for query in ["amber", "prepare the amber gallery display"] {
                for limit in [1, 10] {
                    let result = index
                        .search(&QueryOptions {
                            query: query.into(),
                            project: None,
                            roles: Vec::new(),
                            tool: None,
                            session_id: None,
                            session_scope: Some(scopes.clone()),
                            source: None,
                            since: None,
                            until: None,
                            limit,
                        })
                        .unwrap();
                    assert!(
                        result
                            .iter()
                            .all(|(_, record)| [2, 3, 4].contains(&record.doc_id))
                    );
                    assert_eq!(result.len(), limit.min(3));
                    hits.push(
                        result
                            .into_iter()
                            .map(|(score, record)| (score, record.doc_id))
                            .collect::<Vec<_>>(),
                    );
                }
            }
            outcomes.push(hits);
        }
        assert_eq!(outcomes[0], outcomes[1]);
    }

    #[test]
    fn role_filter_keeps_every_role_it_was_given() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut writer = index.writer().expect("writer");
        for (doc_id, role) in [
            (1, "user"),
            (2, "assistant"),
            (3, "tool_use"),
            (4, "tool_result"),
        ] {
            let mut record = test_record(doc_id, "shared needle");
            record.role = role.to_string();
            index.add_record(&mut writer, &record).expect("record");
        }
        writer.commit().expect("commit");

        let options = QueryOptions {
            query: "shared needle".to_string(),
            project: None,
            roles: vec!["user".to_string(), "assistant".to_string()],
            tool: None,
            session_id: None,
            session_scope: None,
            source: None,
            since: None,
            until: None,
            limit: 10,
        };
        let mut roles = index
            .search(&options)
            .expect("search")
            .into_iter()
            .map(|(_, record)| record.role)
            .collect::<Vec<_>>();
        roles.sort();
        assert_eq!(roles, vec!["assistant".to_string(), "user".to_string()]);

        let one = index
            .search(&QueryOptions {
                roles: vec!["tool_result".to_string()],
                ..options.clone()
            })
            .expect("one role");
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].1.role, "tool_result");

        let every = index
            .search(&QueryOptions {
                roles: Vec::new(),
                ..options
            })
            .expect("every role");
        assert_eq!(every.len(), 4);
    }

    #[test]
    fn session_scope_filters_exact_source_session_and_path() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut first = test_record(1, "shared needle");
        first.session_id = "first".to_string();
        first.source_path = "first.jsonl".to_string();
        let mut second = test_record(2, "shared needle");
        second.session_id = "second".to_string();
        second.source_path = "second.jsonl".to_string();
        let mut writer = index.writer().expect("writer");
        index.add_record(&mut writer, &first).expect("first");
        index.add_record(&mut writer, &second).expect("second");
        writer.commit().expect("commit");

        let options = QueryOptions {
            query: "shared needle".to_string(),
            project: None,
            roles: Vec::new(),
            tool: None,
            session_id: None,
            session_scope: Some(vec![SessionScopeKey {
                source: first.source,
                session_id: first.session_id.clone(),
                source_path: first.source_path.clone(),
            }]),
            source: None,
            since: None,
            until: None,
            limit: 10,
        };
        let scoped = index.search(&options).expect("scoped search");
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[0].1.doc_id, first.doc_id);

        let empty = index
            .search(&QueryOptions {
                session_scope: Some(Vec::new()),
                ..options
            })
            .expect("empty scope");
        assert!(empty.is_empty());
    }

    #[test]
    fn filter_doc_ids_collect_all_live_matches_across_segments() {
        let tmp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(tmp.path()).unwrap();
        let mut writer = index.index.writer_with_num_threads(1, 15_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));
        let high_id = u64::from(u32::MAX) + 1;
        for ids in [[0, 7, 8], [7, high_id, u64::MAX]] {
            for id in ids {
                index
                    .add_record(&mut writer, &test_record(id, "indexed text"))
                    .unwrap();
            }
            writer.commit().unwrap();
        }
        let mut other = test_record(99, "indexed text");
        other.project = "other".to_string();
        index.add_record(&mut writer, &other).unwrap();
        writer.delete_term(Term::from_field_u64(index.fields.doc_id, 8));
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        assert_eq!(index.segment_count().unwrap(), 3);

        let options = QueryOptions {
            // Semantic prefilters must ignore lexical text and the result limit.
            query: "no lexical matches".to_string(),
            project: Some("memex".to_string()),
            roles: Vec::new(),
            tool: None,
            session_id: None,
            session_scope: None,
            source: None,
            since: None,
            until: None,
            limit: 1,
        };
        assert_eq!(
            index.doc_ids_matching_filters(&options).unwrap(),
            HashSet::from([0, 7, high_id, u64::MAX])
        );
        assert!(
            index
                .doc_ids_matching_filters(&QueryOptions {
                    project: Some("missing".to_string()),
                    ..options.clone()
                })
                .unwrap()
                .is_empty()
        );
        assert!(
            index
                .doc_ids_matching_filters(&QueryOptions {
                    session_scope: Some(Vec::new()),
                    ..options
                })
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn filter_doc_ids_preserve_missing_fast_field_default() {
        let tmp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(tmp.path()).unwrap();
        let mut writer = index.index.writer_with_num_threads(1, 15_000_000).unwrap();
        index
            .add_record(&mut writer, &test_record(1, "indexed text"))
            .unwrap();
        let mut missing_id = TantivyDocument::default();
        missing_id.add_text(index.fields.project, "memex");
        writer.add_document(missing_id).unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let searcher = index.reader().unwrap().searcher();
        assert_eq!(
            searcher.search(&AllQuery, &DocIdCollector).unwrap(),
            HashSet::from([1, u64::MAX])
        );
    }

    #[test]
    fn session_scope_collector_deduplicates_all_matches_with_fast_and_legacy_fields() {
        let tmp = tempfile::tempdir().expect("tempdir");
        for fast_session_identity in [true, false] {
            let dir = tmp.path().join(if fast_session_identity {
                "fast"
            } else {
                "legacy"
            });
            std::fs::create_dir(&dir).expect("create index dir");
            let schema = build_schema_with_options(true, fast_session_identity).expect("schema");
            drop(Index::create_in_dir(&dir, schema).expect("create index"));
            let index = SearchIndex::open_or_create(&dir).expect("open index");
            let mut writer = index.writer().expect("writer");
            for doc_id in 1..=257 {
                index
                    .add_record(&mut writer, &test_record(doc_id, "shared needle"))
                    .expect("add repeated session record");
            }
            let mut other = test_record(258, "shared needle");
            other.source = crate::types::SourceKind::Claude;
            other.session_id = "other-session".to_string();
            other.source_path = "other.jsonl".to_string();
            index
                .add_record(&mut writer, &other)
                .expect("add other session record");
            let mut deleted = test_record(259, "shared needle");
            deleted.session_id = "deleted-session".to_string();
            deleted.source_path = "deleted.jsonl".to_string();
            index
                .add_record(&mut writer, &deleted)
                .expect("add deleted session record");
            if !fast_session_identity {
                let mut inferred = TantivyDocument::default();
                inferred.add_text(index.fields.text, "shared needle");
                inferred.add_text(index.fields.session_id, "inferred-session");
                inferred.add_text(
                    index.fields.source_path,
                    "/tmp/.claude/projects/inferred.jsonl",
                );
                writer
                    .add_document(inferred)
                    .expect("add legacy record without source field");
            }
            writer.commit().expect("commit");
            writer.delete_term(Term::from_field_u64(index.fields.doc_id, deleted.doc_id));
            writer.commit().expect("commit deletion");

            let options = QueryOptions {
                query: "shared needle".to_string(),
                project: None,
                roles: Vec::new(),
                tool: None,
                session_id: None,
                session_scope: None,
                source: None,
                since: None,
                until: None,
                limit: 1,
            };
            let scopes = index
                .session_scopes_matching_query(&options)
                .expect("collect session scopes");

            let fast_scopes = index.fast_session_scopes_matching_query(&options).unwrap();
            if fast_session_identity {
                assert_eq!(fast_scopes.as_ref(), Some(&scopes));
            } else {
                assert!(fast_scopes.is_none());
            }
            assert_eq!(scopes.len(), if fast_session_identity { 2 } else { 3 });
            assert!(scopes.contains(&(
                crate::types::SourceKind::Codex,
                "session".to_string(),
                "session.jsonl".to_string(),
            )));
            assert!(scopes.contains(&(
                crate::types::SourceKind::Claude,
                "other-session".to_string(),
                "other.jsonl".to_string(),
            )));
            assert!(!scopes.iter().any(|scope| scope.1 == "deleted-session"));
            if !fast_session_identity {
                assert!(scopes.contains(&(
                    crate::types::SourceKind::Claude,
                    "inferred-session".to_string(),
                    "/tmp/.claude/projects/inferred.jsonl".to_string(),
                )));
            }
            assert!(
                index
                    .session_scopes_matching_query(&QueryOptions {
                        query: "missing phrase".to_string(),
                        ..options
                    })
                    .expect("collect empty result")
                    .is_empty()
            );
        }
    }

    #[test]
    fn ingest_open_preserves_stale_schema_index() {
        let tmp = tempfile::tempdir().expect("tempdir");
        create_stale_schema_index(tmp.path());
        let before = fs::read(tmp.path().join("meta.json")).unwrap();
        assert!(SearchIndex::open_or_create_for_ingest(tmp.path()).is_err());
        assert_eq!(fs::read(tmp.path().join("meta.json")).unwrap(), before);
    }

    #[test]
    fn publishing_survives_a_failing_post_publication_cleanup() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let first = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("first generation");
        let mut writer = first.writer().expect("first writer");
        first
            .add_record(&mut writer, &test_record(1, "first"))
            .expect("add first");
        writer.commit().expect("commit first");
        writer.wait_merging_threads().expect("finish first writer");
        first.publish_generation().expect("publish first");
        fs::write(tmp.path().join("segments").join("stray"), b"unexpected").unwrap();

        let second = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("second generation");
        let mut writer = second.writer().expect("second writer");
        second
            .add_record(&mut writer, &test_record(2, "second"))
            .expect("add second");
        writer.commit().expect("commit second");
        writer.wait_merging_threads().expect("finish second writer");
        second
            .publish_generation()
            .expect("cleanup failure must not fail publication");
        assert_eq!(
            SearchIndex::open_or_create(tmp.path())
                .expect("reader after publish")
                .doc_count()
                .expect("count after publish"),
            2
        );
    }

    #[test]
    fn publishing_generation_atomically_advances_new_readers() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let first = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("first generation");
        let mut writer = first.writer().expect("first writer");
        first
            .add_record(&mut writer, &test_record(1, "first"))
            .expect("add first");
        writer.commit().expect("commit first");
        writer.wait_merging_threads().expect("finish first writer");
        first.publish_generation().expect("publish first");

        let old_reader = SearchIndex::open_or_create(tmp.path()).expect("old reader");
        assert_eq!(old_reader.doc_count().expect("old count"), 1);

        let second = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("second generation");
        let mut writer = second.writer().expect("second writer");
        second
            .add_record(&mut writer, &test_record(2, "second"))
            .expect("add second");
        writer.commit().expect("commit second");
        writer.wait_merging_threads().expect("finish second writer");

        assert_eq!(
            SearchIndex::open_or_create(tmp.path())
                .expect("reader before publish")
                .doc_count()
                .expect("count before publish"),
            1
        );
        second.publish_generation().expect("publish second");
        assert_eq!(
            SearchIndex::open_or_create(tmp.path())
                .expect("reader after publish")
                .doc_count()
                .expect("count after publish"),
            2
        );
        assert_eq!(old_reader.doc_count().expect("old reader remains valid"), 1);
    }

    #[test]
    fn generation_clone_excludes_uncommitted_files() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let first = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("first generation");
        let mut writer = first.writer().expect("first writer");
        first
            .add_record(&mut writer, &test_record(1, "committed"))
            .expect("add record");
        writer.commit().expect("commit first");
        writer.wait_merging_threads().expect("finish first writer");
        first.publish_generation().expect("publish first");

        let first_dir = resolve_current_generation(tmp.path()).expect("first current generation");
        fs::write(first_dir.join("orphan.store"), b"stale").expect("write stale file");

        let second = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("second generation");
        let staging = &second
            .pending_generation
            .as_ref()
            .expect("pending generation")
            .staging_dir;
        assert!(!staging.join("orphan.store").exists());
        assert_eq!(second.doc_count().expect("cloned doc count"), 1);
    }

    #[test]
    fn offline_generation_gc_reuses_live_segments_without_reindexing() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let first = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("first generation");
        let mut writer = first.writer().expect("first writer");
        first
            .add_record(&mut writer, &test_record(1, "preserved"))
            .expect("add record");
        writer.commit().expect("commit first");
        writer.wait_merging_threads().expect("finish first writer");
        first.publish_generation().expect("publish first");
        let original = resolve_current_generation(tmp.path()).expect("current generation");
        let original_segment = SearchIndex::open_or_create(tmp.path())
            .expect("published index")
            .index
            .searchable_segment_ids()
            .expect("segment ids")[0];
        drop(first);

        let stale_generation = tmp.path().join(GENERATIONS_DIR).join("stale-generation");
        clone_generation(&original, &stale_generation).expect("clone stale generation");
        let abandoned_staging = tmp
            .path()
            .join(GENERATIONS_DIR)
            .join(".00000000000000000000000000000001-00000002.tmp");
        clone_generation(&original, &abandoned_staging)
            .expect("clone abandoned staging generation");
        let abandoned_gc = tmp.path().join(GENERATIONS_DIR).join(".gc-abandoned");
        fs::create_dir(&abandoned_gc).expect("create abandoned GC work directory");
        fs::write(original.join("orphan.store"), b"unreachable").expect("write orphan");
        fs::write(tmp.path().join("legacy.store"), b"legacy").expect("write legacy file");

        let dry_run =
            SearchIndex::garbage_collect_generations_offline(tmp.path(), true).expect("dry-run gc");
        assert!(dry_run.dry_run);
        assert_eq!(dry_run.generations_removed, 2);
        assert_eq!(dry_run.abandoned_workdirs_removed, 2);
        assert_eq!(dry_run.legacy_files_removed, 1);
        assert!(original.exists());
        assert!(abandoned_staging.exists());
        assert!(abandoned_gc.exists());

        let active_reader = SearchIndex::open_or_create(tmp.path()).expect("active reader");
        let error = SearchIndex::garbage_collect_generations_offline(tmp.path(), false)
            .expect_err("active reader must block offline gc");
        assert!(error.to_string().contains("still in use"));
        drop(active_reader);

        let report = SearchIndex::garbage_collect_generations_offline(tmp.path(), false)
            .expect("offline gc");
        assert!(!report.dry_run);
        assert!(!tmp.path().join("legacy.store").exists());
        assert!(!original.exists());
        assert!(!stale_generation.exists());
        assert!(!abandoned_staging.exists());
        assert!(!abandoned_gc.exists());

        let cleaned = SearchIndex::open_or_create(tmp.path()).expect("cleaned index");
        assert_eq!(cleaned.doc_count().expect("document count"), 1);
        assert_eq!(search_text_count(&cleaned, "preserved"), 1);
        assert_eq!(
            cleaned
                .index
                .searchable_segment_ids()
                .expect("cleaned segment ids")[0],
            original_segment,
            "GC must retain the existing Tantivy segment instead of rebuilding it"
        );
        let generation_count = fs::read_dir(tmp.path().join(GENERATIONS_DIR))
            .expect("generation directory")
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .count();
        assert_eq!(generation_count, 1);
    }

    #[test]
    fn legacy_gc_dry_run_does_not_create_storage() {
        let temp = tempfile::tempdir().unwrap();
        let index = Index::create_in_dir(temp.path(), build_schema().unwrap()).unwrap();
        drop(index);
        let before = fs::read_dir(temp.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<HashSet<_>>();
        let report = SearchIndex::garbage_collect_generations_offline(temp.path(), true).unwrap();
        assert!(report.dry_run);
        let after = fs::read_dir(temp.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<HashSet<_>>();
        assert_eq!(before, after);
    }

    #[test]
    fn partially_pruned_shared_generation_cannot_open_as_pre_lease() {
        let tmp = tempfile::tempdir().unwrap();
        let first = SearchIndex::open_or_create_for_ingest(tmp.path()).unwrap();
        let mut writer = first.writer().unwrap();
        first
            .add_record(&mut writer, &test_record(1, "preserved"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        first.publish_generation().unwrap();
        let old = resolve_current_generation(tmp.path()).unwrap();
        let next = SearchIndex::open_or_create_for_ingest(tmp.path()).unwrap();
        next.publish_generation().unwrap();
        drop(first);

        // A reader resolved CURRENT before publication. Pruning has since
        // removed the old lease but the manifest and metadata are still there.
        let path = old.join(GENERATION_LEASE_FILE);
        #[cfg(unix)]
        let stale = File::open(&path).unwrap();
        fs::remove_file(&path).unwrap();
        #[cfg(unix)]
        assert!(lock_generation_file(&path, stale).is_err());
        assert!(open_sealed_generation(&old).is_err());
        SearchIndex::open_existing(tmp.path()).unwrap();

        // Genuine full-directory generations predate leases.
        let legacy = tmp.path().join(GENERATIONS_DIR).join("legacy");
        clone_generation(&resolve_current_generation(tmp.path()).unwrap(), &legacy).unwrap();
        assert!(open_sealed_generation(&legacy).is_err());
        atomic_write_current(tmp.path(), "legacy").unwrap();
        let reader = SearchIndex::open_existing(tmp.path()).unwrap();
        let upgrade = SearchIndex::open_or_create_for_ingest(tmp.path()).unwrap();
        upgrade.publish_generation().unwrap();
        assert_eq!(reader.doc_count().unwrap(), 1);
        assert_eq!(search_text_count(&reader, "preserved"), 1);
        drop(reader);
        let refresh = SearchIndex::open_or_create_for_ingest(tmp.path()).unwrap();
        refresh.publish_generation().unwrap();
        assert!(!legacy.exists());
    }

    #[test]
    fn normal_indexing_reclaims_pre_lease_generations_automatically() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let first = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("first generation");
        let mut writer = first.writer().expect("first writer");
        first
            .add_record(&mut writer, &test_record(1, "preserved"))
            .expect("add record");
        writer.commit().expect("commit first");
        writer.wait_merging_threads().expect("finish first writer");
        first.publish_generation().expect("publish first");
        let current = resolve_current_generation(tmp.path()).expect("current generation");
        let abandoned_staging = tmp
            .path()
            .join(GENERATIONS_DIR)
            .join(".00000000000000000000000000000001-00000002.tmp");
        clone_generation(&current, &abandoned_staging).expect("clone abandoned staging generation");
        create_generation_lease_file(&abandoned_staging)
            .expect("create abandoned staging generation lease");

        for generation in 0..300 {
            let stale = tmp
                .path()
                .join(GENERATIONS_DIR)
                .join(format!("pre-lease-{generation:03}"));
            clone_generation(&current, &stale).expect("clone pre-lease generation");
            let lease = stale.join(GENERATION_LEASE_FILE);
            if lease.exists() {
                fs::remove_file(lease).expect("remove generation lease");
            }
        }
        drop(first);

        let refresh = SearchIndex::open_or_create_for_continuous_ingest(tmp.path())
            .expect("continuous indexing must not require manual GC");
        refresh
            .publish_generation()
            .expect("normal publication must reclaim pre-lease generations");

        let published = SearchIndex::open_or_create(tmp.path()).expect("published index");
        assert_eq!(published.doc_count().expect("document count"), 1);
        assert_eq!(search_text_count(&published, "preserved"), 1);
        assert!(!abandoned_staging.exists());
        let generations = fs::read_dir(tmp.path().join(GENERATIONS_DIR))
            .expect("generation directory")
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .count();
        assert_eq!(generations, 1);
    }

    #[test]
    fn normal_indexing_preserves_staging_generation_with_live_owner() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let live = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("live staging index");
        let live_staging = live
            .pending_generation
            .as_ref()
            .expect("pending generation")
            .staging_dir
            .clone();
        let mut writer = live.writer().expect("live writer");
        live.add_record(&mut writer, &test_record(1, "still searchable"))
            .expect("add live record");
        writer.commit().expect("commit live staging index");

        let refresh =
            SearchIndex::open_or_create_for_ingest(tmp.path()).expect("background refresh");
        refresh
            .publish_generation()
            .expect("publish background refresh");

        assert!(live_staging.exists(), "live staging generation was pruned");
        assert_eq!(live.doc_count().expect("live staging document count"), 1);
        assert_eq!(search_text_count(&live, "still searchable"), 1);

        drop(refresh);
        let error = SearchIndex::garbage_collect_generations_offline(tmp.path(), false)
            .expect_err("offline GC must preserve a staging generation with a live owner");
        assert!(error.to_string().contains("work directory"));
        assert!(live_staging.exists(), "offline GC pruned live staging");

        drop(writer);
        drop(live);
        assert!(
            !live_staging.exists(),
            "released staging generation was retained"
        );
    }

    #[test]
    fn normal_indexing_migrates_flat_legacy_index_automatically() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let legacy = SearchIndex::open_or_create_legacy(tmp.path()).expect("legacy flat index");
        let mut writer = legacy.writer().expect("legacy writer");
        legacy
            .add_record(&mut writer, &test_record(1, "preserved"))
            .expect("add record");
        writer.commit().expect("commit legacy index");
        writer.wait_merging_threads().expect("finish legacy writer");
        drop(legacy);

        let refresh = SearchIndex::open_or_create_for_continuous_ingest(tmp.path())
            .expect("continuous indexing must migrate a flat index");
        refresh
            .publish_generation()
            .expect("publish migrated generation");

        assert!(!tmp.path().join("meta.json").exists());
        let published = SearchIndex::open_or_create(tmp.path()).expect("published index");
        assert_eq!(published.doc_count().expect("document count"), 1);
        assert_eq!(search_text_count(&published, "preserved"), 1);
    }

    #[test]
    fn continuous_refreshes_append_without_merging_until_compaction_folds_small_peers() {
        const SEED_RECORDS: u64 = 1024;
        const REFRESHES: u64 = 129;

        let tmp = tempfile::tempdir().expect("tempdir");
        let first = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("first generation");
        let mut writer = first.writer_for_ingest(Some(1024)).expect("first writer");
        for doc_id in 1..=SEED_RECORDS {
            first
                .add_record(
                    &mut writer,
                    &test_record(doc_id, &format!("record{doc_id}")),
                )
                .expect("add baseline");
        }
        writer.commit().expect("commit baseline");
        writer.wait_merging_threads().expect("finish baseline");
        first.publish_generation().expect("publish baseline");
        let seed_segments = first.index.searchable_segment_ids().expect("seed segments");
        assert_eq!(seed_segments.len(), 1);
        let seed_segment = seed_segments[0];
        drop(first);

        let mut previous_segments = seed_segments;
        for refresh_number in 1..=REFRESHES {
            let refresh = SearchIndex::open_or_create_for_continuous_ingest(tmp.path())
                .expect("continuous refresh");
            let mut writer = refresh
                .writer_for_ingest(Some(1024))
                .expect("continuous writer");
            let doc_id = SEED_RECORDS + refresh_number;
            refresh
                .add_record(
                    &mut writer,
                    &test_record(doc_id, &format!("record{doc_id}")),
                )
                .expect("add refresh record");
            writer.commit().expect("commit refresh");
            writer.wait_merging_threads().expect("finish refresh");
            refresh
                .check_continuous_segment_limit()
                .expect("segment safety limit");
            refresh.publish_generation().expect("publish refresh");

            let segments = refresh
                .index
                .searchable_segment_ids()
                .expect("searchable segments");
            assert!(
                previous_segments.iter().all(|id| segments.contains(id)),
                "a continuous refresh must not merge existing segments"
            );
            assert_eq!(segments.len(), refresh_number as usize + 1);
            previous_segments = segments;
        }

        let compaction =
            SearchIndex::open_or_create_for_ingest(tmp.path()).expect("compaction staging");
        assert_eq!(
            compaction
                .compact_small_segments(COMPACTION_RETAINED_SEGMENTS)
                .expect("compact small peers"),
            REFRESHES as usize - (COMPACTION_RETAINED_SEGMENTS - 1)
        );
        compaction.publish_generation().expect("publish compaction");
        drop(compaction);

        let published = SearchIndex::open_or_create(tmp.path()).expect("published index");
        let segments = published
            .index
            .searchable_segment_ids()
            .expect("compacted segments");
        assert!(
            segments.contains(&seed_segment),
            "compaction must retain the large inherited segment"
        );
        assert_eq!(segments.len(), COMPACTION_RETAINED_SEGMENTS + 1);
        assert_eq!(
            published.doc_count().expect("document count"),
            (SEED_RECORDS + REFRESHES) as usize
        );
        let mut records = Vec::new();
        published
            .for_each_record(|record| {
                records.push((record.doc_id, record.text));
                Ok(())
            })
            .expect("read every surviving record");
        records.sort_unstable();
        assert_eq!(
            records,
            (1..=SEED_RECORDS + REFRESHES)
                .map(|doc_id| (doc_id, format!("record{doc_id}")))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn deleting_in_new_generation_does_not_mutate_old_reader_snapshot() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let first = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("first generation");
        let mut writer = first.writer().expect("first writer");
        first
            .add_record(&mut writer, &test_record(1, "beforeupdate"))
            .expect("add old record");
        writer.commit().expect("commit old record");
        writer.wait_merging_threads().expect("finish first writer");
        first.publish_generation().expect("publish first");
        let old_reader = SearchIndex::open_or_create(tmp.path()).expect("old reader");

        let second = SearchIndex::open_or_create_for_continuous_ingest(tmp.path())
            .expect("second generation");
        let mut writer = second.writer().expect("second writer");
        second.delete_by_source_path(&mut writer, "session.jsonl");
        second
            .add_record(&mut writer, &test_record(2, "afterupdate"))
            .expect("add replacement record");
        writer.commit().expect("commit replacement");
        writer.wait_merging_threads().expect("finish second writer");
        second.publish_generation().expect("publish second");

        assert_eq!(search_text_count(&old_reader, "beforeupdate"), 1);
        let new_reader = SearchIndex::open_or_create(tmp.path()).expect("new reader");
        assert_eq!(search_text_count(&new_reader, "beforeupdate"), 0);
        assert_eq!(search_text_count(&new_reader, "afterupdate"), 1);
    }

    #[test]
    fn text_search_matches_inflected_forms_through_stemming() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut writer = index.writer().expect("writer");
        index
            .add_record(&mut writer, &test_record(1, "ran the database migrations"))
            .expect("add record");
        writer.commit().expect("commit");

        assert_eq!(search_text_count(&index, "migration"), 1);
        assert_eq!(search_text_count(&index, "migrated"), 1);
        assert_eq!(search_text_count(&index, "Databases"), 1);
        assert_eq!(search_text_count(&index, "rollback"), 0);
    }

    #[test]
    fn text_search_ignores_accents_after_reopening() {
        let tmp = tempfile::tempdir().expect("tempdir");
        {
            let index = SearchIndex::open_or_create(tmp.path()).expect("index");
            let mut writer = index.writer().expect("writer");
            for (id, text) in [(1, "cambié la batería"), (2, "bateria nova")] {
                index
                    .add_record(&mut writer, &test_record(id, text))
                    .expect("add record");
            }
            writer.commit().expect("commit");
        }

        let index = SearchIndex::open_or_create(tmp.path()).expect("reopen");
        assert_eq!(search_text_count(&index, "bateria"), 2);
        assert_eq!(search_text_count(&index, "BATERÍA"), 2);
        assert_eq!(search_text_count(&index, "\"cambie la bateria\""), 1);
    }

    #[test]
    fn accent_folding_keeps_published_phrases_searchable_by_legacy_readers() {
        let tmp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create_for_ingest(tmp.path()).unwrap();
        let mut writer = index.writer().unwrap();
        for (id, text) in [
            (1, "cambié la batería hoy"),
            (2, "cambie la bateri\u{301}a hoy"),
            (3, "cambie la bateria hoy"),
        ] {
            index
                .add_record(&mut writer, &test_record(id, text))
                .unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        index.publish_generation().unwrap();

        // Open the published files without any Memex tokenizers, like a pre-folding depot client.
        let published = SearchIndex::published_files(tmp.path()).unwrap();
        let old = &published.index;
        let parser = tantivy::query::QueryParser::for_index(
            old,
            vec![old.schema().get_field("text").unwrap()],
        );
        let searcher = old.reader().unwrap().searcher();
        for (query, count) in [
            ("hoy", 3),
            ("\"cambié la batería hoy\"", 1),
            ("\"cambie la bateria hoy\"", 3),
        ] {
            assert_eq!(
                searcher
                    .search(
                        &parser.parse_query(query).unwrap(),
                        &tantivy::collector::Count
                    )
                    .unwrap(),
                count,
                "{query}"
            );
        }
        let current = SearchIndex::open_existing(tmp.path()).unwrap();
        assert_eq!(
            search_text_count(&current, "\"cambié la bateri\u{301}a hoy\""),
            3
        );
    }

    #[test]
    fn index_built_with_en_stem_stays_searchable_and_writable() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut schema = serde_json::to_value(build_schema().unwrap()).unwrap();
        schema
            .as_array_mut()
            .unwrap()
            .retain(|field| field["name"] != tokenizer::FOLDED_STEM);
        let schema: Schema = serde_json::from_value(schema).unwrap();
        drop(Index::create_in_dir(tmp.path(), schema).expect("en_stem index"));

        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut writer = index.writer().expect("writer");
        index
            .add_record(&mut writer, &test_record(1, "cambié la batería"))
            .expect("add record");
        writer.commit().expect("commit");
        assert_eq!(search_text_count(&index, "batería"), 1);
        assert_eq!(search_text_count(&index, "bateria"), 0);
    }

    #[test]
    fn text_that_is_not_query_syntax_searches_as_literal_words() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create(tmp.path()).expect("index");
        let mut writer = index.writer().expect("writer");
        index
            .add_record(
                &mut writer,
                &test_record(
                    1,
                    "see https://github.com/foo/bar and TODO: fix std::fs::read",
                ),
            )
            .expect("add record");
        writer.commit().expect("commit");

        assert_eq!(search_text_count(&index, "https://github.com/foo/bar"), 1);
        assert_eq!(search_text_count(&index, "TODO: fix"), 1);
        assert_eq!(search_text_count(&index, "std::fs::read"), 1);
        assert_eq!(search_text_count(&index, "it's \"unclosed fix"), 1);
    }

    #[test]
    fn mixed_phrase_wordings_keep_native_clause_scores() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(temp.path()).unwrap();
        let mut writer = index.writer().unwrap();
        for (id, text) in [
            (1, "gamma alpha filler beta"),
            (2, "gamma delta filler epsilon"),
            (3, "alpha beta"),
            (4, "delta epsilon"),
            (5, "alpha filler beta"),
        ] {
            index
                .add_record(&mut writer, &test_record(id, text))
                .unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        for query in ["\"alpha beta\" gamma", "\"alpha beta\" \"delta epsilon\""] {
            let options = QueryOptions {
                query: query.into(),
                project: None,
                roles: Vec::new(),
                tool: None,
                session_id: None,
                session_scope: None,
                source: None,
                since: None,
                until: None,
                limit: 10,
            };
            let signatures = |hits: Vec<(f32, Record)>| {
                hits.into_iter()
                    .map(|(score, record)| (record.doc_id, score))
                    .collect::<Vec<_>>()
            };
            let native = signatures(index.search(&options).unwrap());
            let alternate = signatures(
                index
                    .search_ranked(&options, Some(crate::analytics::SessionKindFilter::Regular))
                    .unwrap(),
            );
            assert_eq!(alternate, native, "{query}");
            assert!(!alternate.iter().any(|(id, _)| *id == 5));
            if query.ends_with("gamma") {
                let score = |id| alternate.iter().find(|(doc, _)| *doc == id).unwrap().1;
                assert_eq!(
                    score(1),
                    score(2),
                    "unmatched phrase words must not contribute"
                );
                assert_eq!(alternate.len(), 3);
            } else {
                assert_eq!(alternate.len(), 2);
            }
        }
    }

    #[test]
    fn lexical_search_surfaces_a_dense_tool_passage_before_a_short_search_echo() {
        let tmp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(tmp.path()).unwrap();
        let mut writer = index.writer().unwrap();
        let padding = "unrelated output ".repeat(120);
        let mut useful = test_record(
            1,
            &format!("{padding} {} {padding}", "ssh-keygen -t ed25519 ".repeat(4)),
        );
        useful.role = "tool_result".into();
        let mut scattered = test_record(
            2,
            &format!(
                "{} {padding} {}",
                "ssh-keygen ".repeat(4),
                "ed25519 ".repeat(4)
            ),
        );
        scattered.role = "tool_result".into();
        let mut echo = test_record(3, "memex search ssh-keygen ed25519 --limit 10");
        echo.role = "tool_use".into();
        for record in [useful, scattered, echo] {
            index.add_record(&mut writer, &record).unwrap();
        }
        writer.commit().unwrap();
        let mut options = QueryOptions {
            query: "ssh-keygen ed25519".into(),
            project: None,
            roles: Vec::new(),
            tool: None,
            session_id: None,
            session_scope: None,
            source: None,
            since: None,
            until: None,
            limit: 1,
        };
        let first = index.search(&options).unwrap().remove(0);
        assert_eq!(first.1.doc_id, 1);
        options.limit = 10;
        let all = index.search(&options).unwrap();
        assert_eq!((all[0].1.doc_id, all[0].0), (1, first.0));
        assert!(all.iter().skip(1).all(|r| r.0 < first.0));
        options.roles = vec!["tool_use".into()];
        assert_eq!(index.search(&options).unwrap()[0].1.doc_id, 3);
    }

    #[test]
    fn relevance_prefers_a_phrase_in_a_long_message_over_short_partial_matches() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(temp.path()).unwrap();
        let mut writer = index.writer().unwrap();
        let query = "prepare the amber gallery display and notify the curator";
        let long_message = format!(
            "{query}. {}",
            "Background instructions describe catalog maintenance and conservation procedures. "
                .repeat(2000)
        );
        let mut tool = test_record(4, query);
        tool.role = "tool_result".into();
        tool.tool_name = Some("Bash".into());
        let mut other_project = test_record(5, query);
        other_project.project = "other".into();
        for record in [
            test_record(1, "prepare amber gallery display notify curator"),
            test_record(
                2,
                "notify the curator and prepare the display in the amber gallery",
            ),
            test_record(3, &long_message),
            tool,
            other_project,
        ] {
            index.add_record(&mut writer, &record).unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let mut options = QueryOptions {
            query: query.into(),
            project: Some("memex".into()),
            roles: Vec::new(),
            tool: None,
            session_id: None,
            session_scope: None,
            source: None,
            since: None,
            until: None,
            limit: 1,
        };
        let best = index.search(&options).unwrap().remove(0);
        assert_eq!(best.1.doc_id, 3);
        options.limit = 20;
        let hits = index.search(&options).unwrap();
        assert_eq!(hits.len(), 4);
        assert_eq!(hits[0].1.doc_id, 3);
        assert_eq!(
            hits[0].0, best.0,
            "phrase score must not depend on the result limit"
        );
        assert_eq!(hits[1].1.doc_id, 2);
        assert!(hits.windows(2).all(|pair| pair[0].0 >= pair[1].0));
        assert_eq!(
            hits.iter()
                .map(|(_, r)| r.doc_id)
                .collect::<HashSet<_>>()
                .len(),
            4
        );

        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        let queries =
            build_relevance_queries(&index.fields, &options, &index.index, &searcher).unwrap();
        let raw_fallback = searcher
            .search(&queries.fallback, &TopDocs::with_limit(20))
            .unwrap();
        assert_eq!(
            hits[1].0, raw_fallback[0].0,
            "fallback scores must retain their original scale"
        );

        // No phrase matches this order: full coverage must still beat short partials.
        options.query = "curator conservation amber instructions".into();
        options.limit = 1;
        let no_phrase = index.search(&options).unwrap();
        assert_eq!(no_phrase[0].1.doc_id, 3);
        let queries =
            build_relevance_queries(&index.fields, &options, &index.index, &searcher).unwrap();
        let raw_fallback = searcher
            .search(&queries.fallback, &TopDocs::with_limit(1))
            .unwrap();
        assert_eq!(
            no_phrase[0].0, raw_fallback[0].0,
            "no-phrase queries must keep BM25 scores for recency and min-score"
        );
        options.query = query.into();
        options.roles = vec!["tool_result".into()];
        assert_eq!(index.search(&options).unwrap()[0].1.doc_id, 4);
        options.roles = Vec::new();
        options.tool = Some("Bash".into());
        assert_eq!(index.search(&options).unwrap()[0].1.doc_id, 4);
        options.tool = None;
        options.until = Some(2);
        assert_eq!(index.search(&options).unwrap()[0].1.doc_id, 2);
        options.until = None;
        options.session_id = Some("missing-session".into());
        assert!(index.search(&options).unwrap().is_empty());
        options.session_id = None;
        // Topic keywords keep BM25 ordering; four-word remembered wording gets
        // phrase priority. The best short nonphrase answer wins the keyword case.
        options.query = "prepare the amber".into();
        options.limit = 1;
        assert_eq!(index.search(&options).unwrap()[0].1.doc_id, 2);
        options.query = "prepare the amber gallery".into();
        assert_eq!(index.search(&options).unwrap()[0].1.doc_id, 3);
        options.limit = 0;
        assert!(index.search(&options).unwrap().is_empty());
    }

    #[test]
    fn relevance_prefers_full_query_coverage_before_the_candidate_limit() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(temp.path()).unwrap();
        let mut writer = index.writer().unwrap();
        for record in [
            test_record(1, "museum museum museum museum museum"),
            test_record(
                2,
                "The museum repaired the amber moth exhibit using a reversible resin patch and careful conservation techniques.",
            ),
            test_record(3, "moth"),
        ] {
            index.add_record(&mut writer, &record).unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let mut options = QueryOptions {
            query: "museum amber moth".into(),
            project: None,
            roles: Vec::new(),
            tool: None,
            session_id: None,
            session_scope: None,
            source: None,
            since: None,
            until: None,
            limit: 1,
        };
        assert_eq!(index.search(&options).unwrap()[0].1.doc_id, 2);
        options.limit = 10;
        assert_eq!(index.search(&options).unwrap().len(), 3);
        options.query = "museum -amber".into();
        assert_eq!(index.search(&options).unwrap()[0].1.doc_id, 1);
        options.query = "\"amber moth\"".into();
        assert_eq!(index.search(&options).unwrap().len(), 1);
        options.query = "museum".into();
        options.roles = vec!["assistant".into()];
        assert!(index.search(&options).unwrap().is_empty());
    }

    #[test]
    fn covering_a_query_means_covering_its_informative_words() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(temp.path()).unwrap();
        let mut writer = index.writer().unwrap();
        // Enough ordinary chatter that "did we ever figure out" is in most records.
        for id in 1..=150 {
            let chatter = test_record(id, "did we ever figure out what happened here");
            index.add_record(&mut writer, &chatter).unwrap();
        }
        let question_id = 200;
        let question = test_record(question_id, "did we ever figure out what quillmark means");
        let answer_id = 201;
        let answer = test_record(
            answer_id,
            "the quillmark stamp dates the quillmark ledger page",
        );
        index.add_record(&mut writer, &question).unwrap();
        index.add_record(&mut writer, &answer).unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();

        let options = QueryOptions {
            query: "did we ever figure out quillmark".into(),
            project: None,
            roles: Vec::new(),
            tool: None,
            session_id: None,
            session_scope: None,
            source: None,
            since: None,
            until: None,
            limit: 3,
        };
        let hits = index.search(&options).unwrap();

        // The question repeats every query word; the answer only shares the subject. Both
        // cover what the query is about, so the record that says more about it ranks first.
        assert_eq!(hits[0].1.doc_id, answer_id);
        assert_eq!(hits[1].1.doc_id, question_id);
    }

    #[test]
    fn metadata_filters_preserve_scores_and_lexical_ties_survive_limits() {
        let root = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(root.path()).unwrap();
        let mut writer = index.writer().unwrap();
        for id in [3, 2, 1] {
            let mut record = test_record(id, "amber beacon");
            record.ts = 42;
            index.add_record(&mut writer, &record).unwrap();
            writer.commit().unwrap();
        }
        let mut options = QueryOptions {
            query: "beacon".into(),
            project: None,
            roles: Vec::new(),
            tool: None,
            session_id: None,
            session_scope: None,
            source: None,
            since: None,
            until: None,
            limit: 3,
        };
        let expected = index
            .search(&options)
            .unwrap()
            .into_iter()
            .map(|(score, record)| (score, record.doc_id))
            .collect::<Vec<_>>();
        assert_eq!(
            expected.iter().map(|(_, id)| *id).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        options.project = Some("memex".into());
        options.source = Some(SourceFilter::Codex);
        options.since = Some(42);
        options.until = Some(42);
        options.session_scope = Some(vec![SessionScopeKey {
            source: crate::types::SourceKind::Codex,
            session_id: "session".into(),
            source_path: "session.jsonl".into(),
        }]);
        for limit in 1..=3 {
            options.limit = limit;
            let filtered = index
                .search(&options)
                .unwrap()
                .into_iter()
                .map(|(score, record)| (score, record.doc_id))
                .collect::<Vec<_>>();
            assert_eq!(
                filtered,
                expected[..limit],
                "redundant filters must not add score"
            );
        }
    }

    #[test]
    fn strong_tool_evidence_can_outrank_weak_conversational_matches() {
        let root = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(root.path()).unwrap();
        let mut writer = index.writer().unwrap();
        let weak = test_record(
            1,
            &format!("beacon {}", "unrelated background ".repeat(2000)),
        );
        let mut strong = test_record(2, "beacon beacon beacon");
        strong.role = "tool_result".into();
        for record in [weak, strong] {
            index.add_record(&mut writer, &record).unwrap();
        }
        writer.commit().unwrap();
        let results = index
            .search(&QueryOptions {
                query: "beacon".into(),
                project: None,
                roles: Vec::new(),
                tool: None,
                session_id: None,
                session_scope: None,
                source: None,
                since: None,
                until: None,
                limit: 2,
            })
            .unwrap();
        assert_eq!(results[0].1.doc_id, 2);
        assert_eq!(results.len(), 2);
    }

    #[test]
    fn relevance_prefers_conversation_text_but_keeps_explicit_tool_searches() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(temp.path()).unwrap();
        let mut writer = index.writer().unwrap();
        for (id, role) in [(1, "assistant"), (2, "tool_use"), (3, "tool_result")] {
            let mut record = test_record(id, "AURORA17 is a blue ceramic bowl.");
            record.role = role.into();
            index.add_record(&mut writer, &record).unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let mut options = QueryOptions {
            query: "AURORA17".into(),
            project: None,
            roles: Vec::new(),
            tool: None,
            session_id: None,
            session_scope: None,
            source: None,
            since: None,
            until: None,
            limit: 10,
        };
        let hits = index.search(&options).unwrap();
        assert_eq!(hits.len(), 3);
        assert_eq!(hits[0].1.doc_id, 1);
        assert!(hits[0].0 > hits[1].0);
        options.roles = vec!["tool_result".into()];
        let hits = index.search(&options).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].1.doc_id, 3);
    }

    #[test]
    fn existing_default_tokenizer_is_preserved_until_rebuild() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("index");
        fs::create_dir(&dir).expect("index directory");
        let mut schema =
            serde_json::to_value(build_schema().expect("schema")).expect("serialize schema");
        let fields = schema.as_array_mut().expect("schema fields");
        let text = fields
            .iter_mut()
            .find(|field| field["name"] == "text")
            .expect("text field");
        text["options"]["indexing"]["tokenizer"] = "default".into();
        let legacy_indexing = text["options"]["indexing"].clone();
        for field in fields {
            if field["name"] == "tool_input" || field["name"] == "tool_output" {
                field["options"]["indexing"] = legacy_indexing.clone();
            }
        }
        let schema: Schema = serde_json::from_value(schema).expect("legacy schema");
        drop(Index::create_in_dir(&dir, schema).expect("create legacy index"));

        let record = test_record(1, "ran the database migrations");
        let legacy = SearchIndex::open_or_create(&dir).expect("open legacy index");
        let mut writer = legacy.writer().expect("legacy writer");
        legacy
            .add_record(&mut writer, &record)
            .expect("legacy record");
        writer.commit().expect("commit legacy record");
        writer.wait_merging_threads().expect("finish legacy writer");
        drop(legacy);

        let reopened = SearchIndex::open_or_create(&dir).expect("reopen legacy index");
        assert_eq!(search_text_count(&reopened, "migrations"), 1);
        assert_eq!(search_text_count(&reopened, "migration"), 0);
        drop(reopened);

        let incremental =
            SearchIndex::open_or_create_for_ingest(&dir).expect("stage existing schema for ingest");
        assert_eq!(search_text_count(&incremental, "migrations"), 1);
        assert_eq!(search_text_count(&incremental, "migration"), 0);
        incremental
            .publish_generation()
            .expect("publish existing schema");
        drop(incremental);
        let published = SearchIndex::open_or_create(&dir).expect("reopen published schema");
        assert_eq!(search_text_count(&published, "migrations"), 1);
        assert_eq!(search_text_count(&published, "migration"), 0);
        drop(published);

        // Explicit rebuild removes the derived index and reparses the source records.
        fs::remove_dir_all(&dir).expect("reset index for rebuild");
        let rebuilt = SearchIndex::open_or_create_for_ingest(&dir).expect("rebuild index");
        let mut writer = rebuilt.writer().expect("rebuild writer");
        rebuilt
            .add_record(&mut writer, &record)
            .expect("rebuild record");
        writer.commit().expect("commit rebuilt record");
        writer
            .wait_merging_threads()
            .expect("finish rebuild writer");
        rebuilt.publish_generation().expect("publish rebuilt index");
        drop(rebuilt);
        let reopened = SearchIndex::open_or_create(&dir).expect("reopen rebuilt index");
        assert_eq!(search_text_count(&reopened, "migrations"), 1);
        assert_eq!(search_text_count(&reopened, "migration"), 1);
    }

    fn search_text_count(index: &SearchIndex, query: &str) -> usize {
        index
            .search(&QueryOptions {
                query: query.to_string(),
                project: None,
                roles: Vec::new(),
                tool: None,
                session_id: None,
                session_scope: None,
                source: None,
                since: None,
                until: None,
                limit: 10,
            })
            .expect("search")
            .len()
    }

    #[cfg(unix)]
    #[test]
    fn superseded_generations_are_pruned_after_readers_release_their_leases() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let first = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("first generation");
        let mut writer = first.writer().expect("first writer");
        first
            .add_record(&mut writer, &test_record(1, "first"))
            .expect("add first");
        writer.commit().expect("commit first");
        writer.wait_merging_threads().expect("finish first writer");
        first.publish_generation().expect("publish first");
        let first_dir = resolve_current_generation(tmp.path()).expect("first current generation");
        let old_reader = SearchIndex::open_or_create(tmp.path()).expect("lease first generation");

        let second = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("second generation");
        second.publish_generation().expect("publish second");
        assert!(
            first_dir.exists(),
            "leased generation must remain available"
        );
        assert_eq!(old_reader.doc_count().expect("old reader count"), 1);

        drop(old_reader);
        drop(first);
        drop(second);
        let third = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("third generation");
        third.publish_generation().expect("publish third");
        assert!(
            !first_dir.exists(),
            "released superseded generation must be reclaimed"
        );
        let generation_count = fs::read_dir(tmp.path().join(GENERATIONS_DIR))
            .expect("generation directory")
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .count();
        assert_eq!(generation_count, 1);
    }

    #[test]
    fn publishing_waits_for_merges_without_losing_segments() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let index = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("generation");
        let mut writer = index.writer().expect("writer");

        for doc_id in 1..=4 {
            index
                .add_record(
                    &mut writer,
                    &test_record(doc_id, &format!("unique{doc_id}")),
                )
                .expect("add record");
            writer.commit().expect("commit segment");
        }

        let segment_ids = index
            .index
            .searchable_segment_ids()
            .expect("segments before merge");
        assert!(segment_ids.len() > 1);
        writer.merge(&segment_ids).wait().expect("merge segments");
        writer.wait_merging_threads().expect("finish writer");
        index.publish_generation().expect("publish generation");

        let published = SearchIndex::open_or_create(tmp.path()).expect("published generation");
        assert_eq!(published.doc_count().expect("published count"), 4);
        assert_eq!(
            published
                .index
                .searchable_segment_ids()
                .expect("published segments")
                .len(),
            1
        );
        for doc_id in 1..=4 {
            assert_eq!(
                published
                    .search(&QueryOptions {
                        query: format!("unique{doc_id}"),
                        project: None,
                        roles: Vec::new(),
                        tool: None,
                        session_id: None,
                        session_scope: None,
                        source: None,
                        since: None,
                        until: None,
                        limit: 10,
                    })
                    .expect("search merged segment")
                    .len(),
                1
            );
        }
    }

    #[test]
    fn legacy_index_is_adopted_without_rebuilding() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let legacy = SearchIndex::open_or_create(tmp.path()).expect("legacy index");
        let mut writer = legacy.writer().expect("legacy writer");
        legacy
            .add_record(&mut writer, &test_record(1, "preserved"))
            .expect("add legacy record");
        writer.commit().expect("commit legacy index");
        writer.wait_merging_threads().expect("finish legacy writer");

        let adopted =
            SearchIndex::open_or_create_for_ingest(tmp.path()).expect("adopt legacy index");
        assert_eq!(adopted.doc_count().expect("adopted count"), 1);
        adopted.publish_generation().expect("publish adoption");

        let published = SearchIndex::open_or_create(tmp.path()).expect("published generation");
        assert_eq!(published.doc_count().expect("published count"), 1);
        assert_eq!(
            published
                .search(&QueryOptions {
                    query: "preserved".to_string(),
                    project: None,
                    roles: Vec::new(),
                    tool: None,
                    session_id: None,
                    session_scope: None,
                    source: None,
                    since: None,
                    until: None,
                    limit: 10,
                })
                .expect("search adopted generation")
                .len(),
            1
        );
    }

    fn create_incompatible_dictionary_index(dir: &Path) -> PathBuf {
        let mut schema = serde_json::to_value(build_schema().unwrap()).unwrap();
        let fields = schema.as_array_mut().unwrap();
        let text = fields.remove(
            fields
                .iter()
                .position(|field| field["name"] == "text")
                .unwrap(),
        );
        // Put text last so its dictionary type is immediately before the composite footer.
        fields.push(text);
        let schema: Schema = serde_json::from_value(schema).unwrap();
        drop(Index::create_in_dir(dir, schema).unwrap());
        let legacy = SearchIndex::open_or_create(dir).unwrap();
        let mut writer = legacy.writer().unwrap();
        legacy
            .add_record(&mut writer, &test_record(1, "preserved"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let segment = legacy
            .index
            .segment(legacy.index.searchable_segment_metas().unwrap().remove(0));
        let component = tantivy::SegmentComponent::Terms;
        let bytes = segment.open_read(component).unwrap().read_bytes().unwrap();
        let footer_length =
            u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap()) as usize;
        let dictionary_type_offset = bytes.len() - 4 - footer_length - 4;
        assert_eq!(
            &bytes[dictionary_type_offset..dictionary_type_offset + 4],
            &2_u32.to_le_bytes()
        );
        let path = dir.join(segment.relative_path(component));
        drop(segment);
        drop(bytes);
        drop(legacy);
        let mut contents = fs::read(&path).unwrap();
        // FST's type tag is rejected before the dictionary payload is decoded.
        contents[dictionary_type_offset..dictionary_type_offset + 4]
            .copy_from_slice(&1_u32.to_le_bytes());
        fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn legacy_open_reports_incompatible_term_dictionaries() {
        let temp = tempfile::tempdir().unwrap();
        create_incompatible_dictionary_index(temp.path());
        let error = SearchIndex::open_or_create(temp.path())
            .err()
            .expect("incompatible legacy index must fail");
        assert!(error.to_string().contains("term dictionaries"));
    }

    #[test]
    fn incompatible_ingest_attempts_do_not_accumulate_segment_owners() {
        let temp = tempfile::tempdir().unwrap();
        let segment = create_incompatible_dictionary_index(temp.path());
        let original = fs::read(&segment).unwrap();
        let metadata = fs::read(temp.path().join("meta.json")).unwrap();
        let mut owner_counts = Vec::new();
        for _ in 0..3 {
            let error = SearchIndex::open_or_create_for_ingest(temp.path())
                .err()
                .expect("incompatible ingest must fail");
            assert!(error.to_string().contains("term dictionaries"));
            let owners = fs::read_dir(temp.path().join("segments"))
                .unwrap()
                .filter(|entry| entry.as_ref().unwrap().file_type().unwrap().is_dir())
                .count();
            owner_counts.push(owners);
            assert_eq!(fs::read(&segment).unwrap(), original);
            assert_eq!(fs::read(temp.path().join("meta.json")).unwrap(), metadata);
        }
        assert_eq!(
            owner_counts,
            [0, 0, 0],
            "failed attempts accumulated adopted segment owners"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(fs::metadata(&segment).unwrap().nlink(), 1);
        }
    }

    #[test]
    fn failed_staging_cleans_partial_legacy_adoption() {
        let temp = tempfile::tempdir().unwrap();
        let legacy = SearchIndex::open_or_create(temp.path()).unwrap();
        let mut writer = legacy.writer().unwrap();
        legacy
            .add_record(&mut writer, &test_record(1, "preserved"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let _store_guard = storage::lock_store(temp.path()).unwrap();
        let owner = new_generation_name();
        let staging = temp
            .path()
            .join(GENERATIONS_DIR)
            .join(format!(".{owner}.tmp"));
        fs::create_dir_all(staging.join("meta.json")).unwrap();
        let cleanup = StagingCleanup {
            staging_dir: staging.clone(),
            final_dir: temp.path().join(GENERATIONS_DIR).join(&owner),
            segment_owner: temp.path().join("segments").join(&owner),
            finalized: AtomicBool::new(false),
        };
        // Adoption succeeds, then metadata copying fails against this directory.
        assert!(
            storage::SharedDirectory::stage(temp.path(), &staging, Some(temp.path()), &owner)
                .is_err()
        );
        assert!(cleanup.segment_owner.is_dir());
        drop(cleanup);
        assert!(!staging.exists());
        assert!(!temp.path().join("segments").join(owner).exists());
        assert_eq!(legacy.doc_count().unwrap(), 1);
    }

    #[test]
    fn abandoned_staging_removes_only_its_own_shared_files() {
        let temp = tempfile::tempdir().unwrap();
        let first = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
        let mut writer = first.writer().unwrap();
        first
            .add_record(&mut writer, &test_record(1, "preserved"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        first.publish_generation().unwrap();
        let current = fs::read(temp.path().join(CURRENT_FILE)).unwrap();
        let reader = SearchIndex::open_or_create(temp.path()).unwrap();
        let update = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
        let mut writer = update.writer().unwrap();
        update
            .add_record(&mut writer, &test_record(2, "abandoned"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let pending = update.pending_generation.as_ref().unwrap();
        pending
            .directory
            .prepare_publication(
                temp.path(),
                &pending.generation_name,
                &committed_files(&update.index).unwrap(),
            )
            .unwrap();
        let abandoned_owner = pending.cleanup.segment_owner.clone();
        assert!(abandoned_owner.is_dir());
        drop(update);
        assert!(!abandoned_owner.exists());
        assert_eq!(fs::read(temp.path().join(CURRENT_FILE)).unwrap(), current);
        assert_eq!(reader.doc_count().unwrap(), 1);
        assert_eq!(
            SearchIndex::open_or_create(temp.path())
                .unwrap()
                .doc_count()
                .unwrap(),
            1
        );
    }

    #[test]
    fn failed_publication_after_rename_preserves_current_segment_owner() {
        let temp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
        let mut writer = index.writer().unwrap();
        index
            .add_record(&mut writer, &test_record(1, "preserved"))
            .unwrap();
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let pending = index.pending_generation.as_ref().unwrap();
        pending
            .directory
            .prepare_publication(
                temp.path(),
                &pending.generation_name,
                &committed_files(&index.index).unwrap(),
            )
            .unwrap();
        let owner = pending.cleanup.segment_owner.clone();
        pending.cleanup.finalize().unwrap();
        atomic_write_current(temp.path(), &pending.generation_name).unwrap();
        // Model a sync failure after CURRENT changed but before published was marked.
        assert!(!pending.published.load(AtomicOrdering::Acquire));
        drop(index);
        assert!(owner.is_dir());
        assert_eq!(
            SearchIndex::open_or_create(temp.path())
                .unwrap()
                .doc_count()
                .unwrap(),
            1
        );
    }

    #[cfg(unix)]
    #[test]
    fn sealed_generation_can_be_searched_without_directory_write_access() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tempdir");
        let writable = SearchIndex::open_or_create_for_ingest(tmp.path()).expect("generation");
        let mut writer = writable.writer().expect("writer");
        writable
            .add_record(&mut writer, &test_record(1, "needle"))
            .expect("add record");
        writer.commit().expect("commit");
        writer.wait_merging_threads().expect("finish writer");
        writable.publish_generation().expect("publish");

        let generation = resolve_current_generation(tmp.path()).expect("current generation");
        let original_permissions = fs::metadata(&generation).expect("metadata").permissions();
        fs::set_permissions(&generation, fs::Permissions::from_mode(0o555))
            .expect("seal directory");
        let result = SearchIndex::open_or_create(tmp.path())
            .expect("open sealed generation")
            .search(&QueryOptions {
                query: "needle".to_string(),
                project: None,
                roles: Vec::new(),
                tool: None,
                session_id: None,
                session_scope: None,
                source: None,
                since: None,
                until: None,
                limit: 10,
            })
            .expect("search sealed generation");
        fs::set_permissions(&generation, original_permissions).expect("restore permissions");
        assert_eq!(result.len(), 1);
    }
}
