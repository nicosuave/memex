//! Committed Tantivy scans shared by SQL engine adapters.
use crate::config::Paths;
use crate::index::{IndexFields, SearchIndex, parse_text_query, record_from_doc};
use crate::retrieval::canonical_record_id;
use anyhow::{Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Bound, Range};
use std::path::PathBuf;
use std::sync::Arc;
use tantivy::columnar::{Column as FastColumn, StrColumn};
use tantivy::query::{
    AllQuery, BooleanQuery, EmptyQuery, EnableScoring, Occur, Query, QueryParser, RangeQuery,
    Scorer, TermQuery, Weight,
};
use tantivy::schema::{Field, IndexRecordOption, Value};
use tantivy::store::StoreReader;
use tantivy::{DocId, DocSet, Searcher, TERMINATED, TantivyDocument, Term};

mod rewrite;
mod trigram;
pub use rewrite::push_substring_counts;
pub use trigram::{build as build_trigrams, literal_like, substring_grams};

const CANDIDATES_PER_JOB: usize = 256;

/// Owns the generation lease for every reader built from it.
#[derive(Clone)]
pub struct Snapshot {
    index: SearchIndex,
    searcher: Searcher,
    trigrams: Arc<[Option<PathBuf>]>,
}

impl Snapshot {
    pub fn new(index: SearchIndex) -> Result<Self> {
        let searcher = index.reader()?.searcher();
        Ok(Self {
            index,
            searcher,
            trigrams: Arc::default(),
        })
    }

    pub fn with_trigrams(mut self, paths: &Paths) -> Self {
        let root = trigram::cache_path(paths);
        self.trigrams = self
            .searcher
            .segment_readers()
            .iter()
            .map(|segment| trigram::segment_cache(&root, segment))
            .collect();
        self
    }

    pub fn has_trigrams(&self) -> bool {
        self.trigrams.iter().any(Option::is_some)
    }

    pub fn supports_text_equality(&self, col: Column) -> bool {
        col.indexed_string() && col.field(&self.index.fields).is_some()
    }

    pub fn live_rows(&self) -> u64 {
        self.searcher.num_docs()
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Column {
    Ts,
    Source,
    Session,
    Project,
    Role,
    Tool,
    Event,
    ParentToolUse,
    ToolInput,
    ToolOutput,
    Text,
    Doc,
    Turn,
    Record,
    SourcePath,
    ParentEvent,
    ConversationKind,
}

pub const COLUMNS: &[(&str, Column)] = &[
    ("ts_ms", Column::Ts),
    ("source", Column::Source),
    ("session_id", Column::Session),
    ("project", Column::Project),
    ("role", Column::Role),
    ("tool", Column::Tool),
    ("event_id", Column::Event),
    ("parent_tool_use_id", Column::ParentToolUse),
    ("tool_input", Column::ToolInput),
    ("tool_output", Column::ToolOutput),
    ("text", Column::Text),
    ("doc_id", Column::Doc),
    ("turn_id", Column::Turn),
    ("record_id", Column::Record),
    ("source_path", Column::SourcePath),
    ("parent_event_id", Column::ParentEvent),
    ("conversation_kind", Column::ConversationKind),
];

impl Column {
    pub fn number(self) -> Option<&'static str> {
        match self {
            Self::Ts => Some("ts"),
            Self::Doc => Some("doc_id"),
            Self::Turn => Some("turn_id"),
            _ => None,
        }
    }

    fn fast_string(self) -> Option<&'static str> {
        match self {
            Self::Source => Some("source"),
            Self::Session => Some("session_id"),
            Self::SourcePath => Some("source_path"),
            _ => None,
        }
    }

    fn field(self, fields: &IndexFields) -> Option<Field> {
        Some(match self {
            Self::Ts => fields.ts,
            Self::Source => fields.source?,
            Self::Session => fields.session_id,
            Self::Project => fields.project,
            Self::Role => fields.role,
            Self::Tool => fields.tool_name,
            Self::Event => fields.event_id,
            Self::ParentToolUse => fields.parent_tool_use_id,
            Self::ToolInput => fields.tool_input,
            Self::ToolOutput => fields.tool_output,
            Self::Text => fields.text,
            Self::Doc => fields.doc_id,
            Self::Turn => fields.turn_id,
            Self::Record => fields.canonical_record_id?,
            Self::SourcePath => fields.source_path,
            Self::ParentEvent => fields.parent_event_id,
            Self::ConversationKind => fields.conversation_kind,
        })
    }

    fn indexed_string(self) -> bool {
        matches!(
            self,
            Self::Source
                | Self::Session
                | Self::Project
                | Self::Role
                | Self::Tool
                | Self::Event
                | Self::ParentToolUse
                | Self::SourcePath
                | Self::ParentEvent
                | Self::ConversationKind
        )
    }
}

#[derive(Clone, Default)]
pub struct Scope {
    numbers: BTreeMap<Column, (u64, u64)>,
    strings: BTreeMap<Column, String>,
    grams: BTreeSet<String>,
    empty: bool,
}

impl Scope {
    pub fn exclude_all(&mut self) {
        self.empty = true;
    }

    pub fn narrow(&mut self, column: Column, lower: u64, upper: u64) {
        let (lo, hi) = self.numbers.entry(column).or_insert((0, u64::MAX));
        *lo = (*lo).max(lower);
        *hi = (*hi).min(upper);
        self.empty |= *lo > *hi;
    }

    pub fn equal(&mut self, column: Column, value: String) {
        if let Some(previous) = self.strings.get(&column) {
            self.empty |= previous != &value;
        } else {
            self.strings.insert(column, value);
        }
    }

    pub fn narrow_substring(&mut self, grams: Vec<String>) {
        self.grams.extend(grams);
    }

    fn weight(&self, snapshot: &Snapshot, fts: Option<&str>) -> Result<Box<dyn Weight>> {
        let fields = &snapshot.index.fields;
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
        for (&column, value) in &self.strings {
            let field = column
                .field(fields)
                .context("missing pushed string field")?;
            let term = Term::from_field_text(field, value);
            clauses.push((
                Occur::Must,
                Box::new(TermQuery::new(term, IndexRecordOption::Basic)),
            ));
        }
        for (&column, &(lower, upper)) in &self.numbers {
            let field = column.number().context("missing pushed numeric field")?;
            clauses.push((
                Occur::Must,
                Box::new(RangeQuery::new_u64_bounds(
                    field.to_owned(),
                    Bound::Included(lower),
                    Bound::Included(upper),
                )),
            ));
        }
        if let Some(fts) = fts {
            let parser = QueryParser::for_index(&snapshot.index.index, vec![fields.text]);
            clauses.push((Occur::Must, parse_text_query(&parser, fts)?));
        }
        let query: Box<dyn Query> = if self.empty {
            Box::new(EmptyQuery)
        } else if clauses.is_empty() {
            Box::new(AllQuery)
        } else {
            Box::new(BooleanQuery::new(clauses))
        };
        Ok(query.weight(EnableScoring::disabled_from_searcher(&snapshot.searcher))?)
    }
}

/// A scan has immutable filters and projection. Each worker owns its own cursor.
pub struct ScanPlan {
    snapshot: Snapshot,
    weight: Box<dyn Weight>,
    projection: Vec<Column>,
    jobs: Vec<ScanJob>,
    trigram_segments: usize,
}

struct ScanJob {
    ordinal: usize,
    candidates: Option<Candidates>,
}

#[derive(Clone)]
struct Candidates {
    ids: Arc<[DocId]>,
    range: Range<usize>,
}

impl ScanPlan {
    pub fn new(
        snapshot: &Snapshot,
        scope: &Scope,
        fts: Option<&str>,
        projection: Vec<Column>,
    ) -> Result<Self> {
        let mut jobs = Vec::new();
        let mut trigram_segments = 0;
        for (ordinal, segment) in snapshot.searcher.segment_readers().iter().enumerate() {
            // Index files are optional and can disappear during a refresh.
            // Any lookup failure falls back to the complete source segment.
            let selected = match snapshot.trigrams.get(ordinal) {
                Some(Some(path)) if !scope.grams.is_empty() => {
                    trigram::candidates(path, segment.max_doc(), &scope.grams)
                        .ok()
                        .flatten()
                }
                _ => None,
            };
            if let Some(ids) = selected {
                trigram_segments += 1;
                let ids: Arc<[DocId]> = ids.into();
                for start in (0..ids.len()).step_by(CANDIDATES_PER_JOB) {
                    let end = (start + CANDIDATES_PER_JOB).min(ids.len());
                    jobs.push(ScanJob {
                        ordinal,
                        candidates: Some(Candidates {
                            ids: Arc::clone(&ids),
                            range: start..end,
                        }),
                    });
                }
            } else {
                jobs.push(ScanJob {
                    ordinal,
                    candidates: None,
                });
            }
        }
        Ok(Self {
            snapshot: snapshot.clone(),
            weight: scope.weight(snapshot, fts)?,
            projection,
            jobs,
            trigram_segments,
        })
    }

    pub fn job_count(&self) -> usize {
        self.jobs.len()
    }

    pub fn trigram_segments(&self) -> usize {
        self.trigram_segments
    }
    pub fn projection(&self) -> &[Column] {
        &self.projection
    }

    /// Reads the next batch, starting a scan job when the current one is exhausted.
    pub fn read(
        &self,
        local: &mut Cursor,
        capacity: usize,
        mut next_job: impl FnMut() -> Option<usize>,
        mut write: impl FnMut(usize, usize, Cell<'_>) -> Result<()>,
    ) -> Result<usize> {
        let mut row = 0;
        while row < capacity {
            let Some(segment) = &mut local.current else {
                let Some(job) = next_job().and_then(|job| self.jobs.get(job)) else {
                    break;
                };
                local.current = Some(self.open_job(job)?);
                continue;
            };
            let Some(id) = segment.next_doc() else {
                local.current = None;
                continue;
            };
            if self.snapshot.searcher.segment_readers()[segment.ordinal].is_deleted(id) {
                continue;
            }
            let doc = segment
                .store
                .as_ref()
                .map(|store| store.get::<TantivyDocument>(id))
                .transpose()?;
            for (index, column) in segment.columns.iter().enumerate() {
                match column {
                    ReadColumn::Int(value) => write(row, index, Cell::Integer(value.first(id)))?,
                    ReadColumn::Str(column) => {
                        local.scratch.clear();
                        let value = match column.term_ords(id).next() {
                            Some(ord) if column.ord_to_str(ord, &mut local.scratch)? => {
                                Some(local.scratch.as_str())
                            }
                            _ => None,
                        };
                        write(row, index, Cell::Text(value))?;
                    }
                    ReadColumn::Stored(column) => {
                        let doc = doc
                            .as_ref()
                            .context("missing stored row for SQL projection")?;
                        let value = column
                            .field(&self.snapshot.index.fields)
                            .and_then(|field| doc.get_first(field))
                            .and_then(|value| value.as_str());
                        if *column == Column::Record && value.is_none() {
                            let id = canonical_record_id(&record_from_doc(
                                &self.snapshot.index.fields,
                                doc,
                            ));
                            write(row, index, Cell::Text(Some(&id)))?;
                        } else {
                            write(row, index, Cell::Text(value))?;
                        }
                    }
                }
            }
            row += 1;
        }
        Ok(row)
    }
}

pub enum Cell<'a> {
    Integer(Option<u64>),
    Text(Option<&'a str>),
}
#[derive(Default)]
pub struct Cursor {
    current: Option<Segment>,
    scratch: String,
}

enum ReadColumn {
    Int(FastColumn<u64>),
    Str(StrColumn),
    Stored(Column),
}

struct Segment {
    ordinal: usize,
    scorer: Box<dyn Scorer>,
    candidates: Option<Candidates>,
    columns: Vec<ReadColumn>,
    store: Option<StoreReader>,
}

impl Segment {
    fn next_doc(&mut self) -> Option<DocId> {
        if let Some(candidates) = &mut self.candidates {
            for index in candidates.range.by_ref() {
                let candidate = candidates.ids[index];
                let current = self.scorer.doc();
                if current == TERMINATED {
                    return None;
                }
                if current <= candidate && self.scorer.seek(candidate) == candidate {
                    return Some(candidate);
                }
            }
            None
        } else {
            let id = self.scorer.doc();
            if id == TERMINATED {
                return None;
            }
            self.scorer.advance();
            Some(id)
        }
    }
}

impl ScanPlan {
    fn open_job(&self, job: &ScanJob) -> Result<Segment> {
        let segment = &self.snapshot.searcher.segment_readers()[job.ordinal];
        let fast = segment.fast_fields();
        let columns = self
            .projection
            .iter()
            .map(|&column| {
                if let Some(name) = column.number() {
                    return Ok(ReadColumn::Int(fast.u64(name)?));
                }
                if let Some(name) = column.fast_string()
                    && let Some(field) = fast.str(name)?
                {
                    return Ok(ReadColumn::Str(field));
                }
                Ok(ReadColumn::Stored(column))
            })
            .collect::<Result<Vec<_>>>()?;
        let store = columns
            .iter()
            .any(|col| matches!(col, ReadColumn::Stored(_)))
            .then(|| segment.get_store_reader(4))
            .transpose()?;
        Ok(Segment {
            ordinal: job.ordinal,
            scorer: self.weight.scorer(segment, 1.0)?,
            candidates: job.candidates.clone(),
            columns,
            store,
        })
    }
}
