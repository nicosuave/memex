//! Optional postings for substring candidate selection over immutable source segments.
use super::Snapshot;
use crate::config::Paths;
use crate::index::SearchIndex;
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use std::collections::{BTreeSet, HashSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use tantivy::query::{BooleanQuery, EnableScoring, Occur, Query, TermQuery};
use tantivy::schema::{
    FAST, Field, IndexRecordOption, Schema, TextFieldIndexing, TextOptions, Value,
};
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};
use tantivy::{
    DocId, DocSet, Index, ReloadPolicy, SegmentReader, TERMINATED, TantivyDocument, Term, doc,
};

const GRAMS: &str = "trigrams";
const SOURCE_DOC: &str = "source_doc";
const BUILD_CHUNK: u32 = 32_768;
const WRITER_BYTES_PER_THREAD: usize = 400_000_000;

pub(super) fn cache_path(paths: &Paths) -> PathBuf {
    paths.root.join("sql-trigrams").join("v1")
}

fn segment_path(root: &Path, segment: &SegmentReader) -> PathBuf {
    root.join(segment.segment_id().uuid_string())
}

pub(super) fn segment_cache(root: &Path, segment: &SegmentReader) -> Option<PathBuf> {
    let path = segment_path(root, segment);
    path.join("meta.json").is_file().then_some(path)
}

pub fn build(paths: &Paths, threads: usize) -> Result<(usize, usize)> {
    ensure!(
        SearchIndex::exists(&paths.index),
        "no committed Memex index"
    );
    ensure!(threads > 0, "trigram indexing needs at least one worker");
    let root = cache_path(paths);
    fs::create_dir_all(&root)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(".build.lock"))?;
    lock.lock()?;
    let snapshot = Snapshot::new(SearchIndex::open_or_create(&paths.index)?)?;
    let segments = snapshot.searcher.segment_readers();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()?;
    let mut built = 0;

    for segment in segments {
        let target = segment_path(&root, segment);
        if open(&target, segment.max_doc()).is_ok() {
            continue;
        }
        // A sidecar is derived from the source segment. Rebuild an unreadable
        // directory under the build lock, leaving readers free to fall back.
        if target.is_dir() {
            fs::remove_dir_all(&target)?;
        }
        let staging = tempfile::Builder::new()
            .prefix(".building-")
            .tempdir_in(&root)?;
        pool.install(|| {
            build_segment(staging.path(), segment, snapshot.index.fields.text, threads)
        })
        .with_context(|| {
            format!(
                "building trigrams for {}",
                segment.segment_id().uuid_string()
            )
        })?;
        fs::rename(staging.path(), &target)?;
        built += 1;
    }

    // A concurrent compaction can publish new segments while the build runs.
    // Check the latest committed generation before collecting stale sidecars.
    let latest = SearchIndex::open_or_create(&paths.index)?;
    let active: HashSet<_> = latest
        .reader()?
        .searcher()
        .segment_readers()
        .iter()
        .map(|segment| segment.segment_id().uuid_string())
        .collect();
    for entry in fs::read_dir(&root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if entry.file_type()?.is_dir()
            && (is_segment_id(name) && !active.contains(name) || name.starts_with(".building-"))
        {
            // A query can retain mapped postings after collection on Unix. On
            // Windows the filesystem may defer removal until that query exits.
            if let Err(error) = fs::remove_dir_all(entry.path())
                && !matches!(
                    error.kind(),
                    std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::NotFound
                )
            {
                return Err(error.into());
            }
        }
    }
    Ok((built, segments.len()))
}

fn is_segment_id(name: &str) -> bool {
    name.len() == 32 && name.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn open(path: &Path, max_doc: u32) -> Result<tantivy::Searcher> {
    let reader: tantivy::IndexReader = Index::open_in_dir(path)?
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()?;
    let searcher = reader.searcher();
    ensure!(
        searcher.num_docs() == u64::from(max_doc),
        "trigram sidecar row count mismatch"
    );
    searcher.schema().get_field(GRAMS)?;
    searcher.schema().get_field(SOURCE_DOC)?;
    Ok(searcher)
}

fn build_segment(path: &Path, source: &SegmentReader, body: Field, threads: usize) -> Result<()> {
    let mut schema = Schema::builder();
    let address = schema.add_u64_field(SOURCE_DOC, FAST);
    let grams = schema.add_text_field(
        GRAMS,
        TextOptions::default().set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer(GRAMS)
                .set_fieldnorms(false)
                .set_index_option(IndexRecordOption::Basic),
        ),
    );
    let sidecar = Index::create_in_dir(path, schema.build())?;
    sidecar
        .tokenizers()
        .register(GRAMS, DistinctTrigrams::default());
    let chunks = source.max_doc().div_ceil(BUILD_CHUNK);
    let workers = threads.min(chunks.max(1) as usize);
    let mut writer = sidecar
        .writer_with_num_threads::<TantivyDocument>(workers, workers * WRITER_BYTES_PER_THREAD)?;
    (0..chunks).into_par_iter().try_for_each_init(
        || source.get_store_reader(16),
        |store, chunk| -> Result<()> {
            let store = store.as_ref().map_err(|error| anyhow::anyhow!("{error}"))?;
            let start = chunk * BUILD_CHUNK;
            let end = start.saturating_add(BUILD_CHUNK).min(source.max_doc());
            for id in start..end {
                // Keep deleted documents in this immutable sidecar. Every
                // generation independently applies its own deletion bitmap.
                let row: TantivyDocument = store.get(id)?;
                let mut indexed = doc!(address => u64::from(id));
                if let Some(text) = row.get_first(body).and_then(|value| value.as_str()) {
                    indexed.add_text(grams, fold(text));
                }
                writer.add_document(indexed)?;
            }
            Ok(())
        },
    )?;
    writer.commit()?;
    writer.wait_merging_threads()?;
    open(path, source.max_doc())?;
    Ok(())
}

/// The matching engine always reevaluates the SQL predicate. For lower(text)
/// use only literal ASCII runs, whose source characters remain representable
/// under the ASCII folding below on both engines.
pub fn substring_grams(literal: &str, lower: bool) -> Option<Vec<String>> {
    let anchor = if lower {
        literal
            .split(|c: char| !c.is_ascii())
            .max_by_key(|part| part.len())?
    } else {
        literal
    };
    let folded = fold(anchor);
    if folded.len() < 3 {
        return None;
    }
    let mut grams = folded
        .as_bytes()
        .windows(3)
        .map(|gram| {
            let mut term = String::new();
            write_term(&mut term, gram);
            term
        })
        .collect::<Vec<_>>();
    grams.sort_unstable();
    grams.dedup();
    Some(grams)
}

/// Recognize simple LIKE '%literal%' patterns. Other patterns stay in SQL.
pub fn literal_like(pattern: &str) -> Option<&str> {
    pattern
        .strip_prefix('%')?
        .strip_suffix('%')
        .filter(|literal| !literal.contains(['%', '_', '\\']))
}

fn fold(value: &str) -> String {
    // Unicode lowercase has two non-ASCII capitals whose lowercase can
    // contribute ASCII: Kelvin sign maps to k, and dotted I maps to i
    // (with an additional combining mark in full Unicode lowercase).
    let mut text = value.to_ascii_lowercase();
    if !value.is_ascii() && text.contains(['K', 'İ']) {
        text = text.replace('K', "k").replace('İ', "i");
    }
    text
}

fn write_term(output: &mut String, gram: &[u8]) {
    output.clear();
    // Each gram is a byte triple. Encoding its bytes as Latin-1 keeps every
    // triple distinct while passing a valid UTF-8 token to Tantivy.
    output.extend(gram.iter().map(|&byte| char::from(byte)));
}

/// Return a selective, ordered candidate set, or use the regular scan.
pub(super) fn candidates(
    path: &Path,
    max_doc: u32,
    grams: &BTreeSet<String>,
) -> Result<Option<Vec<DocId>>> {
    let searcher = open(path, max_doc)?;
    let field = searcher.schema().get_field(GRAMS)?;
    let query = BooleanQuery::new(
        grams
            .iter()
            .map(|gram| {
                let query =
                    TermQuery::new(Term::from_field_text(field, gram), IndexRecordOption::Basic);
                (Occur::Must, Box::new(query) as Box<dyn Query>)
            })
            .collect(),
    );
    let weight = query.weight(EnableScoring::disabled_from_searcher(&searcher))?;
    let limit = max_doc.div_ceil(8).max(1024) as usize;
    let mut hits = Vec::new();
    for segment in searcher.segment_readers() {
        let address = segment.fast_fields().u64(SOURCE_DOC)?;
        let mut scorer = weight.scorer(segment, 1.0)?;
        while scorer.doc() != TERMINATED {
            let doc = address
                .first(scorer.doc())
                .context("missing trigram source document")?;
            ensure!(doc < u64::from(max_doc), "invalid trigram source document");
            hits.push(doc as DocId);
            if hits.len() > limit {
                return Ok(None);
            }
            scorer.advance();
        }
    }
    hits.sort_unstable();
    hits.dedup();
    Ok(Some(hits))
}

#[derive(Clone)]
struct DistinctTrigrams {
    seen_ascii: Vec<u16>,
    seen_other: HashSet<u32>,
    generation: u16,
    token: Token,
}

impl Default for DistinctTrigrams {
    fn default() -> Self {
        Self {
            seen_ascii: vec![0; 1 << 21],
            seen_other: HashSet::new(),
            generation: 0,
            // Tantivy computes positions even for Basic postings.
            token: Token {
                position: 0,
                ..Token::default()
            },
        }
    }
}

struct TrigramStream<'a> {
    tokenizer: &'a mut DistinctTrigrams,
    grams: std::slice::Windows<'a, u8>,
}

impl Tokenizer for DistinctTrigrams {
    type TokenStream<'a> = TrigramStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        self.generation = self.generation.wrapping_add(1);
        if self.generation == 0 {
            self.seen_ascii.fill(0);
            self.generation = 1;
        }
        self.seen_other.clear();
        TrigramStream {
            tokenizer: self,
            grams: text.as_bytes().windows(3),
        }
    }
}

impl TokenStream for TrigramStream<'_> {
    fn advance(&mut self) -> bool {
        for gram in self.grams.by_ref() {
            let [a, b, c] = [gram[0], gram[1], gram[2]];
            if (a | b | c) < 128 {
                let slot = usize::from(a) << 14 | usize::from(b) << 7 | usize::from(c);
                let previous = &mut self.tokenizer.seen_ascii[slot];
                if *previous == self.tokenizer.generation {
                    continue;
                }
                *previous = self.tokenizer.generation;
            } else if !self
                .tokenizer
                .seen_other
                .insert(u32::from(a) << 16 | u32::from(b) << 8 | u32::from(c))
            {
                continue;
            }
            // With Basic postings there are no term positions or offsets.
            write_term(&mut self.tokenizer.token.text, gram);
            return true;
        }
        false
    }

    fn token(&self) -> &Token {
        &self.tokenizer.token
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.tokenizer.token
    }
}
