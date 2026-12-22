//! Search an index whose files are read over the network.
//!
//! Tantivy reads one thing at a time. That is free on a local disk, but each read here is a round
//! trip, so a query over many segments would spend all its time waiting. These helpers fetch what
//! a query reads in as few rounds as it takes to learn where that is: where fields are, their
//! dictionaries' indexes, dictionary blocks, postings, and records.
//!
//! Columns are large and cover every record. Ranking needs them only to order equal scores, so
//! that is done with the stored records instead. Scores and results are those of a local search.

use super::{IndexFields, RelevanceOrder, RelevanceQueries, SessionScopeKey, passage};
use anyhow::{Context as _, Result, anyhow};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Write;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};
use tantivy::collector::{Collector, SegmentCollector};
use tantivy::directory::{Directory, FileSlice, RamDirectory, TerminatingWrite};
use tantivy::fieldnorm::FieldNormReaders;
use tantivy::index::{Segment, SegmentComponent};
use tantivy::merge_policy::NoMergePolicy;
use tantivy::query::Query;
use tantivy::schema::{Field, Schema, Value};
use tantivy::store::StoreReader;
use tantivy::termdict::TermDictionary;
use tantivy::{
    DocAddress, DocId, HasLen, Index, IndexReader, IndexWriter, ReloadPolicy, Score, Searcher,
    SegmentReader, TantivyDocument, Term,
};

/// A directory over the network. Async reads of its files are pending until their bytes are here,
/// and never wake anyone. Blocking reads wait for bytes that are already on their way.
pub(crate) trait RemoteDirectory: Directory {
    /// Start fetching what async reads found missing.
    fn start_awaited(&self);
    /// Changes whenever something arrives.
    fn arrivals(&self) -> u64;
    /// Wait until more than `seen` has arrived, or fail if something could not be fetched.
    fn wait(&self, seen: u64) -> Result<()>;
    /// Get everything that opening the index and scoring any query read.
    fn fetch_hot(&self) -> Result<()>;
}

type Job<'a> = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

/// What [`super::SearchIndex`] needs to search a remote index.
pub(super) struct Remote {
    directory: Arc<dyn RemoteDirectory>,
    /// In the order that [`DocAddress::segment_ord`] counts them.
    segments: Vec<Segment>,
    /// The index without its stored records. Opening those reads where every one of them is.
    ranking: Index,
    reader: OnceLock<IndexReader>,
}

type Ranked = (RelevanceOrder, DocAddress);

/// What the final query found.
pub(super) struct Found {
    pub exact: Vec<Ranked>,
    pub fallback: Vec<Ranked>,
    /// All of these records.
    pub documents: Documents,
}

/// Records by address.
pub(super) type Documents = HashMap<DocAddress, TantivyDocument>;

/// Where each field is in a file is said at the file's end. This is more than that takes.
const END_BYTES: usize = 4 * 1024;
/// What Tantivy reads first of a field's dictionary, from its end, and of its postings.
const DICTIONARY_FOOTER: usize = 24;
const POSTINGS_HEADER: usize = 8;
/// Reading this many more records takes less than the column that says which are newest.
const MAX_EQUALS: usize = 100;

impl Remote {
    /// `ranking` is `index` with [`stub_store`] in place of its stored records.
    pub fn new(directory: Arc<dyn RemoteDirectory>, index: &Index, ranking: Index) -> Result<Self> {
        Ok(Self {
            directory,
            segments: index.searchable_segments()?,
            ranking,
            reader: OnceLock::new(),
        })
    }

    pub fn fetch_hot(&self) -> Result<()> {
        self.directory.fetch_hot()
    }

    /// Finds and scores records, but cannot read them.
    pub fn searcher(&self) -> Result<Searcher> {
        if self.reader.get().is_none() {
            let reader = self.ranking.reader_builder();
            let reader = reader.reload_policy(ReloadPolicy::Manual).try_into()?;
            let _ = self.reader.set(reader);
        }
        let reader = self.reader.get().context("no reader")?;
        Ok(reader.searcher())
    }

    /// Run `jobs`, fetching what they need as soon as they find out.
    fn run(&self, mut jobs: Vec<Job>) -> Result<()> {
        loop {
            let seen = self.directory.arrivals();
            self.advance(&mut jobs)?;
            if jobs.is_empty() {
                return Ok(());
            }
            self.directory.wait(seen)?;
        }
    }

    /// Let `jobs` get as far as they can, and start fetching what they need next.
    fn advance(&self, jobs: &mut Vec<Job>) -> Result<()> {
        advance(jobs, &mut Context::from_waker(Waker::noop()))?;
        self.directory.start_awaited();
        Ok(())
    }

    /// Start fetching columns, which searches that filter by them read whole.
    pub fn start_columns<'a>(
        &self,
        segments: impl IntoIterator<Item = &'a SegmentReader>,
        names: &[&str],
    ) -> Result<()> {
        let mut jobs: Vec<Job> = Vec::new();
        for segment in segments {
            for name in names {
                for column in segment.fast_fields().dynamic_column_handles(name)? {
                    jobs.push(Box::pin(read(column.file_slice().clone())));
                }
            }
        }
        self.advance(&mut jobs)
    }

    /// Fetch all that opening the index and finding records with `terms` reads. For each term,
    /// `terms` says whether that includes positions. Scoring also reads the lengths of the
    /// `scored` field. Segments do not wait for each other.
    pub fn prepare(&self, terms: &BTreeMap<Term, bool>, scored: Option<Field>) -> Result<()> {
        use SegmentComponent::{Delete, FastFields, FieldNorms, Positions, Store};
        let mut urgent: Vec<Job> = Vec::new();
        let mut later: Vec<Job> = Vec::new();
        for segment in &self.segments {
            urgent.push(Box::pin(self.prepare_terms(segment, terms)));
            // The rest is read when ranking starts, and where records are once it is done.
            let lengths = end_of(self.file(segment, FieldNorms)?);
            later.push(Box::pin(async move {
                read(lengths).await?;
                match scored {
                    Some(field) => read(part(segment, FieldNorms, field)?).await,
                    None => Ok(()),
                }
            }));
            for component in [FastFields, Positions] {
                later.push(Box::pin(read(end_of(self.file(segment, component)?))));
            }
            if segment.meta().has_deletes() {
                later.push(Box::pin(read(self.file(segment, Delete)?)));
            }
        }
        self.advance(&mut urgent)?;
        self.advance(&mut later)?;
        let mut places: Vec<Job> = Vec::new();
        for segment in &self.segments {
            // Reading the end of it fetches the whole.
            places.push(Box::pin(read(end_of(self.file(segment, Store)?))));
        }
        self.advance(&mut places)?;
        urgent.extend(later);
        self.run(urgent)
    }

    /// A file as it is stored, including Tantivy's footer.
    fn file(&self, segment: &Segment, component: SegmentComponent) -> Result<FileSlice> {
        Ok(self
            .directory
            .open_read(&segment.relative_path(component))?)
    }

    /// Fetch where `terms` occur in one segment.
    async fn prepare_terms(&self, segment: &Segment, terms: &BTreeMap<Term, bool>) -> Result<()> {
        use SegmentComponent::{Positions, Postings, Terms};
        let mut needed = vec![Terms, Postings];
        if terms.values().any(|positions| *positions) {
            needed.push(Positions);
        }
        let mut ends: Vec<Job> = Vec::new();
        for component in needed {
            ends.push(Box::pin(read(end_of(self.file(segment, component)?))));
        }
        together(ends).await?;
        let mut by_field: BTreeMap<Field, Vec<(&Term, bool)>> = BTreeMap::new();
        for (term, positions) in terms {
            let of_field = by_field.entry(term.field()).or_default();
            of_field.push((term, *positions));
        }
        let mut fields: Vec<Job> = Vec::new();
        for (field, terms) in by_field {
            fields.push(Box::pin(prepare_field(segment, field, terms)));
        }
        together(fields).await
    }

    /// Fetch the records at `addresses`, and do `also` in the same rounds.
    pub fn documents(
        &self,
        addresses: impl IntoIterator<Item = DocAddress>,
        also: Vec<Job>,
    ) -> Result<Documents> {
        let mut by_segment: BTreeMap<u32, BTreeSet<DocId>> = BTreeMap::new();
        for address in addresses {
            let segment = by_segment.entry(address.segment_ord).or_default();
            segment.insert(address.doc_id);
        }
        let mut stores = Vec::new();
        for (ord, docs) in by_segment {
            let file = self.segments[ord as usize].open_read(SegmentComponent::Store)?;
            stores.push((ord, StoreReader::open(file, docs.len())?, docs));
        }
        let documents = Mutex::new(Documents::new());
        let mut jobs = also;
        for (ord, store, docs) in &stores {
            for doc in docs {
                let documents = &documents;
                jobs.push(Box::pin(async move {
                    let document = store.get_async(*doc).await?;
                    let mut documents = documents.lock().unwrap_or_else(|e| e.into_inner());
                    documents.insert(DocAddress::new(*ord, *doc), document);
                    Ok(())
                }));
            }
        }
        self.run(jobs)?;
        Ok(documents.into_inner().unwrap_or_else(|e| e.into_inner()))
    }

    /// The best records for the phrase and those for the fallback, with their contents. `None`
    /// for a query without text, which only columns can order. They are then on their way.
    pub fn rank(
        &self,
        fields: &IndexFields,
        searcher: &Searcher,
        queries: &RelevanceQueries,
        scope: Option<&[SessionScopeKey]>,
        limit: usize,
        rank_passages: bool,
    ) -> Result<Option<Found>> {
        let mut terms = terms_of(queries.fallback.as_ref());
        for (term, positions) in queries.phrase.iter().flat_map(|query| terms_of(&**query)) {
            *terms.entry(term).or_default() |= positions;
        }
        let of_text = terms.keys().filter(|term| term.field() == fields.text);
        let passage_terms: BTreeMap<Term, bool> =
            of_text.map(|term| (term.clone(), true)).collect();
        if rank_passages {
            let role = Term::from_field_text(fields.role, "tool_result");
            terms.insert(role, false);
        }
        // Mostly there already, unless the final query turned out to need more positions.
        self.prepare(&terms, None)?;
        if passage_terms.is_empty() {
            self.start_columns(searcher.segment_readers(), &["ts", "doc_id"])?;
            return Ok(None);
        }

        let best = |query: &dyn Query, limit| {
            super::search_in(searcher, query, scope, BestScores { limit })
        };
        let exact = match &queries.phrase {
            Some(phrase) => best(phrase.as_ref(), limit)?,
            None => Vec::new(),
        };
        let remaining = (limit - exact.len().min(limit)).max(1);
        let fallback = best(queries.fallback.as_ref(), remaining)?;
        let addresses = |hits: &[(Score, DocAddress)]| -> Vec<DocAddress> {
            hits.iter().map(|(_, address)| *address).collect()
        };
        let mut passages = if rank_passages {
            let candidates = addresses(&fallback).into_iter();
            let eligible = passage::eligible(fields, searcher, candidates)?;
            let segments = eligible.into_iter().map(|(segment, _)| segment);
            postings_jobs(segments, &passage_terms)?
        } else {
            Vec::new()
        };
        self.advance(&mut passages)?;
        let exact = self.newest_of_equals(searcher, exact, limit)?;
        let fallback = self.newest_of_equals(searcher, fallback, remaining)?;
        let wanted = addresses(&exact).into_iter().chain(addresses(&fallback));
        let documents = self.documents(wanted, passages)?;
        let order = |hits, limit| in_order(fields, hits, limit, &documents);
        Ok(Some(Found {
            exact: order(exact, limit),
            fallback: order(fallback, remaining),
            documents,
        }))
    }

    /// Reduce the best `hits` where too many score the same to read them all. Of those, the newest
    /// come first. More than `limit` are left where times are the same too.
    fn newest_of_equals(
        &self,
        searcher: &Searcher,
        hits: Vec<(Score, DocAddress)>,
        limit: usize,
    ) -> Result<Vec<(Score, DocAddress)>> {
        if hits.len() <= limit + MAX_EQUALS {
            return Ok(hits);
        }
        let segments: BTreeSet<u32> = hits.iter().map(|(_, at)| at.segment_ord).collect();
        let reader = |ord: &u32| searcher.segment_reader(*ord);
        self.start_columns(segments.iter().map(reader), &["ts"])?;
        let mut times = HashMap::new();
        for ord in &segments {
            let column = reader(ord).fast_fields().u64("ts")?;
            times.insert(*ord, column.first_or_default_col(0));
        }
        let mut dated: Vec<_> = hits
            .into_iter()
            .map(|(score, at)| (score, times[&at.segment_ord].get_val(at.doc_id), at))
            .collect();
        let newest_first =
            |a: &(Score, u64, _), b: &(Score, u64, _)| b.0.total_cmp(&a.0).then(b.1.cmp(&a.1));
        dated.sort_unstable_by(newest_first);
        let (last_score, last_time, _) = dated[limit - 1];
        let kept = |(score, time, _): &(Score, u64, _)| (*score, *time) >= (last_score, last_time);
        Ok(dated
            .into_iter()
            .take_while(kept)
            .map(|(score, _, at)| (score, at))
            .collect())
    }
}

/// Let every job run until it needs something, and drop those that are done.
fn advance(jobs: &mut Vec<Job>, context: &mut Context) -> Result<()> {
    let mut result = Ok(());
    jobs.retain_mut(|job| match job.as_mut().poll(context) {
        Poll::Ready(Ok(())) => false,
        Poll::Ready(Err(error)) => {
            result = Err(error);
            false
        }
        Poll::Pending => true,
    });
    result
}

/// All `jobs` as one.
fn together<'a>(mut jobs: Vec<Job<'a>>) -> Job<'a> {
    Box::pin(std::future::poll_fn(move |context| {
        advance(&mut jobs, context)?;
        if jobs.is_empty() {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }))
}

/// Fetch where `terms` occur in one field of a segment, given the ends of its files.
async fn prepare_field(segment: &Segment, field: Field, terms: Vec<(&Term, bool)>) -> Result<()> {
    let dictionary = part(segment, SegmentComponent::Terms, field)?;
    let postings = part(segment, SegmentComponent::Postings, field)?;
    if dictionary.len() == 0 || postings.len() == 0 {
        return Ok(());
    }
    let opening: Vec<Job> = vec![
        // The index of a dictionary is at its end and is fetched along with it.
        Box::pin(read(dictionary.slice_from_end(DICTIONARY_FOOTER))),
        Box::pin(read(postings.slice_to(POSTINGS_HEADER))),
    ];
    together(opening).await?;
    let dictionary = TermDictionary::open(dictionary)?;
    let postings = postings.slice_from(POSTINGS_HEADER);
    let (dictionary, postings) = (&dictionary, &postings);
    let mut lookups: Vec<Job> = Vec::new();
    for (term, with_positions) in terms {
        lookups.push(Box::pin(async move {
            let key = term.serialized_value_bytes();
            let Some(place) = dictionary.get_async(key).await? else {
                return Ok(());
            };
            let mut lists: Vec<Job> = vec![Box::pin(read(postings.slice(place.postings_range)))];
            if with_positions {
                let positions = part(segment, SegmentComponent::Positions, field)?;
                lists.push(Box::pin(read(positions.slice(place.positions_range))));
            }
            together(lists).await
        }));
    }
    together(lookups).await
}

fn end_of(file: FileSlice) -> FileSlice {
    let bytes = file.len().min(END_BYTES);
    file.slice_from_end(bytes)
}

async fn read(file: FileSlice) -> Result<()> {
    file.read_bytes_async().await?;
    Ok(())
}

/// The part of a segment's file that belongs to one field, if any.
fn part(segment: &Segment, component: SegmentComponent, field: Field) -> Result<FileSlice> {
    // All files that are divided by field have the layout of this one.
    let fields = FieldNormReaders::open(segment.open_read(component)?)?;
    let part = fields.get_inner_file().open_read(field);
    Ok(part.unwrap_or_else(FileSlice::empty))
}

fn postings_jobs<'a>(
    segments: impl IntoIterator<Item = &'a SegmentReader>,
    terms: &'a BTreeMap<Term, bool>,
) -> Result<Vec<Job<'a>>> {
    let mut jobs: Vec<Job> = Vec::new();
    for segment in segments {
        for (term, positions) in terms {
            let inverted = segment.inverted_index(term.field())?;
            jobs.push(Box::pin(async move {
                inverted.warm_postings(term, *positions).await?;
                Ok(())
            }));
        }
    }
    Ok(jobs)
}

/// The best `limit` records by score alone, and all others that score the same as the last one.
pub(super) struct BestScores {
    pub limit: usize,
}

pub(super) struct SegmentBestScores {
    limit: usize,
    segment: u32,
    best: Vec<(Score, DocAddress)>,
    /// Drop what cannot be among the best once there are this many.
    prune_at: usize,
}

fn keep_best(hits: &mut Vec<(Score, DocAddress)>, limit: usize) {
    if hits.len() > limit {
        let (_, last, _) = hits.select_nth_unstable_by(limit - 1, |a, b| b.0.total_cmp(&a.0));
        let last = last.0;
        hits.retain(|(score, _)| *score >= last);
    }
}

impl Collector for BestScores {
    type Fruit = Vec<(Score, DocAddress)>;
    type Child = SegmentBestScores;

    fn for_segment(&self, segment: u32, _: &SegmentReader) -> tantivy::Result<Self::Child> {
        Ok(SegmentBestScores {
            limit: self.limit,
            segment,
            best: Vec::new(),
            prune_at: 4 * self.limit,
        })
    }

    fn requires_scoring(&self) -> bool {
        true
    }

    fn merge_fruits(&self, fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut best = fruits.concat();
        keep_best(&mut best, self.limit);
        Ok(best)
    }
}

impl SegmentCollector for SegmentBestScores {
    type Fruit = Vec<(Score, DocAddress)>;

    fn collect(&mut self, doc: DocId, score: Score) {
        self.best.push((score, DocAddress::new(self.segment, doc)));
        if self.best.len() >= self.prune_at {
            keep_best(&mut self.best, self.limit);
            self.prune_at = (2 * self.best.len()).max(4 * self.limit);
        }
    }

    fn harvest(mut self) -> Self::Fruit {
        keep_best(&mut self.best, self.limit);
        self.best
    }
}

/// Order `hits` as [`super::RelevanceScorerFactory`] does, and keep `limit` of them.
fn in_order(
    fields: &IndexFields,
    hits: Vec<(Score, DocAddress)>,
    limit: usize,
    documents: &Documents,
) -> Vec<Ranked> {
    let number = |address, field| {
        let value = documents[&address].get_first(field);
        value.and_then(|value| value.as_u64()).unwrap_or(0)
    };
    let mut ranked: Vec<Ranked> = hits
        .into_iter()
        .map(|(score, address)| {
            let doc_id = std::cmp::Reverse(number(address, fields.doc_id));
            ((score, number(address, fields.ts), doc_id), address)
        })
        .collect();
    ranked.sort_by(|(a, at_a), (b, at_b)| {
        let order = b.partial_cmp(a).unwrap_or(std::cmp::Ordering::Equal);
        order.then_with(|| at_a.cmp(at_b))
    });
    ranked.truncate(limit);
    ranked
}

/// Terms of `query`, and whether finding its matches reads their positions.
pub(super) fn terms_of(query: &dyn Query) -> BTreeMap<Term, bool> {
    let mut terms = BTreeMap::new();
    query.query_terms(&mut |term, positions| {
        *terms.entry(term.clone()).or_default() |= positions;
    });
    terms
}

/// A `.store` file with next to nothing in it.
pub(crate) fn stub_store() -> Result<Vec<u8>> {
    let files = RamDirectory::create();
    let index = Index::create(files.clone(), Schema::builder().build(), Default::default())?;
    let mut writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
    writer.add_document(TantivyDocument::default())?;
    writer.commit()?;
    let segments = index.searchable_segment_metas()?;
    let segment = segments.first().context("no segment was written")?;
    Ok(files.atomic_read(&segment.relative_path(SegmentComponent::Store))?)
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
