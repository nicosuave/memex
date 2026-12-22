//! Fetch what a query will read, in parallel, before ranking runs over a remote directory.
//!
//! Tantivy reads one posting list at a time. That is free on a local disk, but each read is a
//! network round trip against object storage, so a query over many segments spends all its time
//! waiting. Ranking itself is unchanged: these helpers only fill the directory's page cache.

use anyhow::{Result, anyhow};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use tantivy::directory::{Directory, RamDirectory, TerminatingWrite};
use tantivy::merge_policy::NoMergePolicy;
use tantivy::postings::Postings;
use tantivy::query::Query;
use tantivy::schema::{IndexRecordOption, Schema};
use tantivy::{
    DocAddress, DocSet, Index, IndexWriter, Searcher, TERMINATED, TantivyDocument, Term,
};

const PARALLEL_READS: usize = 32;

/// Read the dictionary entry, postings and positions of every term in `queries`.
pub(super) fn warm_query(searcher: &Searcher, queries: &[&dyn Query]) -> Result<()> {
    let mut terms: BTreeMap<Term, ()> = BTreeMap::new();
    for query in queries {
        query.query_terms(&mut |term, _| {
            terms.insert(term.clone(), ());
        });
    }
    let jobs: Vec<_> = searcher
        .segment_readers()
        .iter()
        .flat_map(|segment| terms.keys().map(move |term| (segment, term)))
        .collect();
    in_parallel(PARALLEL_READS, &jobs, |(segment, term)| {
        let inverted = segment.inverted_index(term.field())?;
        // The postings list is contiguous and is loaded whole when opened.
        if let Some(mut postings) =
            inverted.read_postings(term, IndexRecordOption::WithFreqsAndPositions)?
        {
            let mut positions = Vec::new();
            if postings.doc() != TERMINATED {
                postings.positions(&mut positions);
            }
        }
        Ok(())
    })
}

/// Read the stored-text block of every hit.
pub(super) fn warm_documents(
    searcher: &Searcher,
    addresses: impl Iterator<Item = DocAddress>,
) -> Result<()> {
    let addresses: Vec<_> = addresses.collect::<BTreeSet<_>>().into_iter().collect();
    in_parallel(PARALLEL_READS, &addresses, |address| {
        searcher.doc::<TantivyDocument>(*address)?;
        Ok(())
    })
}

/// Run `jobs` on up to `threads` threads, stopping early at the first failure.
pub(crate) fn in_parallel<T: Sync>(
    threads: usize,
    jobs: &[T],
    run: impl Fn(&T) -> Result<()> + Sync,
) -> Result<()> {
    let next = AtomicUsize::new(0);
    let failure: Mutex<Option<anyhow::Error>> = Mutex::new(None);
    std::thread::scope(|scope| {
        for _ in 0..threads.min(jobs.len()) {
            scope.spawn(|| {
                while let Some(job) = jobs.get(next.fetch_add(1, Ordering::Relaxed)) {
                    if let Err(error) = run(job) {
                        *failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(error);
                        next.store(jobs.len(), Ordering::Relaxed);
                        return;
                    }
                }
            });
        }
    });
    match failure
        .into_inner()
        .map_err(|_| anyhow!("warm-up panicked"))?
    {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Which records are `alive`, as Tantivy writes it.
pub(super) fn bit_list(alive: &[bool]) -> Vec<u8> {
    let mut list = (alive.len() as u32).to_le_bytes().to_vec();
    for word in alive.chunks(64) {
        let bits = word
            .iter()
            .enumerate()
            .fold(0u64, |bits, (at, alive)| bits | (u64::from(*alive) << at));
        list.extend_from_slice(&bits.to_le_bytes());
    }
    list
}

/// The file Tantivy would write if the records not `alive` were deleted.
pub(crate) fn deletion_list(name: &str, alive: &[bool]) -> Result<Vec<u8>> {
    // An index's own directory appends the footer that Tantivy expects.
    let store = RamDirectory::create();
    let index = Index::create(store.clone(), Schema::builder().build(), Default::default())?;
    let mut file = index.directory().open_write(Path::new(name))?;
    file.write_all(&bit_list(alive))?;
    file.terminate()?;
    Ok(store.atomic_read(Path::new(name))?)
}

/// For each merged segment, how many records of each of its runs were still alive.
pub(crate) type Survivors = Vec<(String, Vec<u64>)>;

/// Merge every segment of the index in `dir` into one, dropping deleted records.
///
/// `boundaries` cuts each segment into runs of records. Returns the new `meta.json` and how many
/// records of each run survived; merging keeps records in order, so those counts say where each
/// run ended up.
pub(crate) fn merge_all(
    dir: &Path,
    boundaries: &BTreeMap<String, Vec<u32>>,
) -> Result<(serde_json::Value, Survivors)> {
    let index = Index::open_in_dir(dir)?;
    let reader = index.reader()?;
    let searcher = reader.searcher();
    let mut survivors = Vec::new();
    let mut ids = Vec::new();
    for segment in searcher.segment_readers() {
        let name = segment.segment_id().uuid_string();
        let ends = boundaries
            .get(&name)
            .ok_or_else(|| anyhow!("segment {name} has no recorded owners"))?;
        let mut start = 0;
        let mut counts = Vec::with_capacity(ends.len());
        for &end in ends {
            counts.push((start..end).filter(|doc| !segment.is_deleted(*doc)).count() as u64);
            start = end;
        }
        survivors.push((name, counts));
        ids.push(segment.segment_id());
    }
    drop(searcher);
    drop(reader);
    let mut writer: IndexWriter = index.writer_with_num_threads(1, 64_000_000)?;
    writer.set_merge_policy(Box::new(NoMergePolicy));
    writer.merge(&ids).wait()?;
    writer.wait_merging_threads()?;
    let meta = serde_json::from_slice(&index.directory().atomic_read(Path::new("meta.json"))?)?;
    Ok((meta, survivors))
}
