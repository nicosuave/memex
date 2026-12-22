use super::compaction::MIN_RECLAIM_BYTES;
use super::reclaim_backoff::ReclaimRule;
use super::*;
use tantivy::directory::OwnedBytes;

fn record(doc_id: u64, text: &str, tool_output: Option<&str>) -> Record {
    Record {
        source: crate::types::SourceKind::Codex,
        doc_id,
        ts: doc_id,
        project: "memex".to_string(),
        session_id: "session".to_string(),
        turn_id: doc_id as u32,
        role: "tool_result".to_string(),
        text: text.to_string(),
        tool_name: None,
        tool_input: None,
        tool_output: tool_output.map(str::to_string),
        links: RecordLinks::default(),
        source_path: "session.jsonl".to_string(),
    }
}

/// Identical, different, empty-and-identical, empty-and-different, and absent.
fn outputs(first_id: u64) -> Vec<Record> {
    vec![
        record(first_id, "same output", Some("same output")),
        record(first_id + 1, "shown text", Some("full output")),
        record(first_id + 2, "", Some("")),
        record(first_id + 3, "shown text", Some("")),
        record(first_id + 4, "no output", None),
        record(first_id + 5, "true", Some("true")),
    ]
}

fn append(index: &SearchIndex, records: &[Record]) {
    let mut writer = index.writer_for_ingest(Some(1024)).unwrap();
    writer.set_merge_policy(Box::new(NoMergePolicy));
    for record in records {
        index.add_record(&mut writer, record).unwrap();
    }
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
}

fn publish(dir: &Path, change: impl FnOnce(&mut SearchIndex)) -> SearchIndex {
    let mut index = SearchIndex::open_or_create_for_continuous_ingest(dir).unwrap();
    change(&mut index);
    index.publish_generation().unwrap();
    SearchIndex::open_existing(dir).unwrap()
}

/// An index as Memex 0.41 wrote it.
fn publish_lz4(dir: &Path, records: &[Record]) -> SearchIndex {
    publish(dir, |index| {
        *index.index.settings_mut() = IndexSettings::default();
        append(index, records);
    })
}

fn recompress(dir: &Path) {
    loop {
        let base = SearchIndex::open_existing(dir).unwrap();
        let mut merge = SearchIndex::open_or_create_for_ingest(dir).unwrap();
        let Some(&segment) = merge.segments_to_recompress().unwrap().first() else {
            break;
        };
        merge.recompress_segment(segment).unwrap();
        assert!(merge.publish_compaction(&base).unwrap());
    }
}

fn assert_outputs(index: &SearchIndex, expected: &[Record]) {
    for want in expected {
        let got = index.get_by_doc_id(want.doc_id).unwrap().unwrap();
        assert_eq!(got.text, want.text);
        assert_eq!(got.tool_output, want.tool_output, "record {}", want.doc_id);
    }
    let mut session = index.records_by_session_id("session").unwrap();
    session.sort_by_key(|record| record.doc_id);
    let outputs = |records: &[Record]| {
        records
            .iter()
            .map(|record| (record.doc_id, record.tool_output.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(outputs(&session), outputs(expected));
}

#[test]
fn an_lz4_index_stays_readable_by_older_binaries_until_it_is_recompressed() {
    let temp = tempfile::tempdir().unwrap();
    let mut records = outputs(1);
    publish_lz4(temp.path(), &records);
    let added = outputs(11);
    let index = publish(temp.path(), |index| append(index, &added));
    records.extend(added);
    assert_eq!(*index.index.settings(), IndexSettings::default());
    assert_eq!(index.segments_to_recompress().unwrap().len(), 2);
    assert_outputs(&index, &records);

    recompress(temp.path());
    let index = SearchIndex::open_existing(temp.path()).unwrap();
    assert_eq!(*index.index.settings(), docstore_settings());
    assert!(index.segments_to_recompress().unwrap().is_empty());
    assert_outputs(&index, &records);
}

#[test]
fn segments_with_different_codecs_read_and_merge_together() {
    let temp = tempfile::tempdir().unwrap();
    let mut records = outputs(1);
    publish_lz4(temp.path(), &records);
    publish(temp.path(), |index| append(index, &outputs(11)));
    records.extend(outputs(11));
    // Recompress one of the two, then append with the new settings.
    {
        let base = SearchIndex::open_existing(temp.path()).unwrap();
        let mut merge = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
        let segment = merge.segments_to_recompress().unwrap()[0];
        merge.recompress_segment(segment).unwrap();
        assert!(merge.publish_compaction(&base).unwrap());
    }
    let mixed = publish(temp.path(), |index| append(index, &outputs(21)));
    records.extend(outputs(21));
    assert_eq!(mixed.segment_count().unwrap(), 3);
    assert_eq!(mixed.segments_to_recompress().unwrap().len(), 1);
    assert_outputs(&mixed, &records);

    let merged = publish(temp.path(), |index| {
        let segments = index.index.searchable_segment_ids().unwrap();
        index.merge_segments(&segments).unwrap();
    });
    assert_eq!(merged.segment_count().unwrap(), 1);
    assert!(merged.segments_to_recompress().unwrap().is_empty());
    assert_outputs(&merged, &records);
}

#[test]
fn recompression_keeps_the_new_settings_when_a_refresh_lands_first() {
    let temp = tempfile::tempdir().unwrap();
    let mut records = outputs(1);
    let base = publish_lz4(temp.path(), &records);
    let mut merge = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
    let segment = merge.segments_to_recompress().unwrap()[0];
    merge.recompress_segment(segment).unwrap();
    publish(temp.path(), |index| append(index, &outputs(11)));
    records.extend(outputs(11));
    assert!(merge.publish_compaction(&base).unwrap());

    let current = SearchIndex::open_existing(temp.path()).unwrap();
    assert_eq!(*current.index.settings(), docstore_settings());
    assert_eq!(current.segments_to_recompress().unwrap().len(), 1);
    assert_outputs(&current, &records);
}

fn rule(min_bytes: u64) -> ReclaimRule {
    ReclaimRule {
        min_bytes,
        waiting: HashSet::new(),
    }
}

fn delete(index: &SearchIndex, ids: std::ops::Range<u64>) {
    let mut writer = index.writer_for_ingest(Some(1024)).unwrap();
    for id in ids {
        writer.delete_term(Term::from_field_u64(index.fields.doc_id, id));
    }
    writer.commit().unwrap();
    writer.wait_merging_threads().unwrap();
}

#[test]
fn a_mostly_deleted_segment_is_reclaimed_once_and_the_largest_is_left_alone() {
    let temp = tempfile::tempdir().unwrap();
    let records = |ids: std::ops::Range<u64>| -> Vec<Record> {
        ids.map(|id| record(id, &format!("record {id}"), None))
            .collect()
    };
    let base = publish(temp.path(), |index| {
        append(index, &records(0..1000));
        append(index, &records(1000..1100));
        // Below the share in the largest segment, above it in the other.
        delete(index, 0..299);
        delete(index, 1000..1030);
    });
    let largest = base
        .index
        .searchable_segment_metas()
        .unwrap()
        .into_iter()
        .max_by_key(|segment| segment.max_doc())
        .unwrap()
        .id();
    // Neither exclusion of peer merging may protect it: both segments are retained ones.
    assert_eq!(
        base.small_segment_count(COMPACTION_RETAINED_SEGMENTS)
            .unwrap(),
        0
    );
    let candidate = base.reclaimable_segment(&rule(1)).unwrap().unwrap();
    assert_ne!(candidate, largest);
    assert!(
        base.reclaimable_segment(&rule(MIN_RECLAIM_BYTES))
            .unwrap()
            .is_none()
    );

    let merge = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
    merge.merge_segments(&[candidate]).unwrap();
    assert!(merge.publish_compaction(&base).unwrap());
    let current = SearchIndex::open_existing(temp.path()).unwrap();
    assert_eq!(current.doc_count().unwrap(), 771);
    let segments = current.index.searchable_segment_metas().unwrap();
    assert_eq!(segments.len(), 2);
    assert!(segments.iter().any(|segment| segment.id() == largest));
    assert_eq!(
        segments
            .iter()
            .map(|segment| segment.num_deleted_docs())
            .sum::<u32>(),
        299
    );
    assert!(current.reclaimable_segment(&rule(1)).unwrap().is_none());
    assert!(current.get_by_doc_id(1029).unwrap().is_none());
    assert_eq!(
        current.get_by_doc_id(1030).unwrap().unwrap().text,
        "record 1030"
    );

    // The largest is rewritten only after losing the share itself.
    let next = publish(temp.path(), |index| delete(index, 299..300));
    assert_eq!(next.reclaimable_segment(&rule(1)).unwrap(), Some(largest));
}

#[test]
fn background_compaction_reclaims_a_large_deleted_segment() {
    let temp = tempfile::tempdir().unwrap();
    // Incompressible text, so that the segment passes the byte floor.
    let mut state = 88_172_645_463_325_252u64;
    let mut noise = || -> String {
        (0..1 << 17)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                format!("{state:016x}")
            })
            .collect()
    };
    let base = publish(temp.path(), |index| {
        let records: Vec<_> = (0..48)
            .map(|id| record(id, "large output", Some(&noise())))
            .collect();
        append(index, &records);
        delete(index, 0..44);
    });
    assert!(base.needs_compaction(&rule(MIN_RECLAIM_BYTES)).unwrap());
    let merge = SearchIndex::open_or_create_for_ingest(temp.path()).unwrap();
    let segment = merge
        .segment_to_reclaim(&rule(MIN_RECLAIM_BYTES))
        .unwrap()
        .unwrap();
    merge.merge_segments(&[segment]).unwrap();
    assert!(merge.publish_compaction(&base).unwrap());
    let current = SearchIndex::open_existing(temp.path()).unwrap();
    assert!(!current.needs_compaction(&rule(MIN_RECLAIM_BYTES)).unwrap());
    assert_eq!(current.doc_count().unwrap(), 4);
    let bytes = |index: &SearchIndex| {
        let segments = index.index.searchable_segment_metas().unwrap();
        index.segment_bytes(&segments[0]).unwrap()
    };
    assert!(bytes(&current) * 10 < bytes(&base));
}

/// Reads an index the way object storage serves it, and remembers the ranges of store files.
#[derive(Clone, Debug)]
struct RangeReads {
    inner: Arc<dyn Directory>,
    store_reads: Arc<std::sync::Mutex<Vec<usize>>>,
}

#[derive(Debug)]
struct RangeFile {
    inner: Arc<dyn FileHandle>,
    reads: Arc<std::sync::Mutex<Vec<usize>>>,
}

impl tantivy::HasLen for RangeFile {
    fn len(&self) -> usize {
        self.inner.len()
    }
}

impl FileHandle for RangeFile {
    fn read_bytes(&self, range: std::ops::Range<usize>) -> io::Result<OwnedBytes> {
        self.reads.lock().unwrap().push(range.len());
        self.inner.read_bytes(range)
    }
}

impl Directory for RangeReads {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let inner = self.inner.get_file_handle(path)?;
        if path.extension().is_none_or(|kind| kind != "store") {
            return Ok(inner);
        }
        Ok(Arc::new(RangeFile {
            inner,
            reads: self.store_reads.clone(),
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

#[test]
fn a_record_is_one_small_range_read_with_either_codec() {
    const RECORD_BYTES: usize = 2_000;
    let temp = tempfile::tempdir().unwrap();
    // Text that barely compresses, so that a range's size says how many blocks it covers.
    let mut state = 1u64;
    let mut noise = || -> String {
        (0..RECORD_BYTES)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                char::from(b'!' + (state >> 33) as u8 % 90)
            })
            .collect()
    };
    let records: Vec<Record> = (0..400).map(|id| record(id, &noise(), None)).collect();
    let (old, new) = records.split_at(200);
    publish_lz4(temp.path(), old);
    recompress(temp.path());
    let mixed = publish(temp.path(), |index| {
        *index.index.settings_mut() = IndexSettings::default();
        append(index, new);
    });
    assert_eq!(mixed.segment_count().unwrap(), 2);
    assert_eq!(mixed.segments_to_recompress().unwrap().len(), 1);

    let generation = resolve_current_generation(temp.path()).unwrap();
    let store_reads = Arc::<std::sync::Mutex<Vec<usize>>>::default();
    let index = Index::open(RangeReads {
        inner: Arc::from(storage::open_directory(temp.path(), &generation).unwrap()),
        store_reads: store_reads.clone(),
    })
    .unwrap();
    let searcher = index.reader().unwrap().searcher();
    for want in [&old[0], &old[120], &new[70], &new[199]] {
        let by_id = TermQuery::new(
            Term::from_field_u64(mixed.fields.doc_id, want.doc_id),
            IndexRecordOption::Basic,
        );
        let found = searcher.search(&by_id, &TopDocs::with_limit(1)).unwrap();
        store_reads.lock().unwrap().clear();
        let doc = searcher.doc::<TantivyDocument>(found[0].1).unwrap();
        assert_eq!(record_from_doc(&mixed.fields, &doc).text, want.text);
        let reads = store_reads.lock().unwrap().clone();
        assert_eq!(reads.len(), 1, "record {}: {reads:?}", want.doc_id);
        assert!(
            reads[0] <= DOCSTORE_BLOCK_BYTES + 2 * RECORD_BYTES,
            "record {}: {reads:?}",
            want.doc_id
        );
    }
}
