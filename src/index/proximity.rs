//! Rank a wording of a multi-query search by BM25 and the closest distinct query terms.
use super::{IndexFields, QueryOptions, UnscoredQuery, filtered_text_query};
use crate::analytics::SessionKindFilter;
use anyhow::Result;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;
use tantivy::collector::{ScoreSegmentTweaker, ScoreTweaker};
use tantivy::columnar::ColumnValues;
use tantivy::postings::{Postings, SegmentPostings};
use tantivy::query::{BooleanQuery, ConstScoreQuery, Occur, Query, QueryParser, TermQuery};
use tantivy::query_grammar::{Delimiter, UserInputAst, UserInputLeaf};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DocSet, Index, SegmentReader, Term};

const MAX_BONUS: f32 = 2.0;
const POSITION_TERMS: usize = 12;

pub(super) struct Wording {
    terms: Vec<Term>,
    constraint: Option<Box<dyn Query>>,
}

/// Use a single quoted phrase as a matching constraint. Mixed phrase clauses,
/// field, boolean and range expressions keep their existing parser scoring.
pub(super) fn analyze(index: &Index, field: Field, text: &str) -> Result<Option<Wording>> {
    let Ok(ast) = tantivy::query_grammar::parse_query(text) else {
        return Ok(None);
    };
    let clauses = match ast {
        UserInputAst::Clause(clauses) => clauses,
        leaf => vec![(None, leaf)],
    };
    let clause_count = clauses.len();
    let mut analyzer = index.tokenizer_for_field(field)?;
    let mut terms = Vec::new();
    let mut needs_phrase_match = false;
    for (occur, clause) in clauses {
        let (None, UserInputAst::Leaf(leaf)) = (occur, clause) else {
            return Ok(None);
        };
        let UserInputLeaf::Literal(literal) = *leaf else {
            return Ok(None);
        };
        if literal.field_name.is_some() || literal.slop != 0 || literal.prefix {
            return Ok(None);
        }
        let start = terms.len();
        let mut stream = analyzer.token_stream(&literal.phrase);
        while let Some(token) = stream.next() {
            terms.push(Term::from_field_text(field, &token.text));
        }
        needs_phrase_match |= literal.delimiter != Delimiter::None && terms.len() - start > 1;
    }
    // Optional phrase clauses must score as phrases: a match on another clause
    // does not authorize BM25 or proximity credit for an unmatched phrase's words.
    if needs_phrase_match && clause_count > 1 {
        return Ok(None);
    }
    let constraint = if needs_phrase_match {
        Some(QueryParser::for_index(index, vec![field]).parse_query(text)?)
    } else {
        None
    };
    Ok((!terms.is_empty()).then_some(Wording { terms, constraint }))
}

impl Wording {
    pub(super) fn scoring(
        self,
        fields: &IndexFields,
        options: &QueryOptions,
        origin: SessionKindFilter,
    ) -> (BooleanQuery, ClosestTerms) {
        let bm25 = BooleanQuery::union(
            self.terms
                .iter()
                .map(|term| {
                    Box::new(TermQuery::new(term.clone(), IndexRecordOption::WithFreqs))
                        as Box<dyn Query>
                })
                .collect(),
        );
        let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![(Occur::Must, Box::new(bm25))];
        if let Some(parsed) = self.constraint {
            clauses.push((
                Occur::Must,
                Box::new(ConstScoreQuery::new(
                    Box::new(UnscoredQuery(Arc::from(parsed))),
                    0.0,
                )),
            ));
        }
        if origin != SessionKindFilter::All {
            let review = Term::from_field_text(fields.conversation_kind, "guardian_review");
            clauses.push((
                Occur::MustNot,
                Box::new(UnscoredQuery(Arc::new(TermQuery::new(
                    review,
                    IndexRecordOption::Basic,
                )))),
            ));
        }
        let query = filtered_text_query(fields, options, Box::new(BooleanQuery::new(clauses)));
        (query, ClosestTerms::new(self.terms, options.limit))
    }
}

pub(super) struct ClosestTerms {
    terms: Vec<Term>,
    limit: usize,
}

impl ClosestTerms {
    fn new(mut terms: Vec<Term>, limit: usize) -> Self {
        // Longer wordings still use all their terms for BM25.
        terms.truncate(POSITION_TERMS);
        terms.sort_unstable();
        terms.dedup();
        Self { terms, limit }
    }
}

impl ScoreTweaker<(f32, Reverse<u64>)> for ClosestTerms {
    type Child = SegmentProximity;

    fn segment_tweaker(&self, reader: &SegmentReader) -> tantivy::Result<Self::Child> {
        let mut postings = Vec::new();
        if self.terms.len() > 1 {
            let inverted = reader.inverted_index(self.terms[0].field())?;
            for term in &self.terms {
                if let Some(p) =
                    inverted.read_postings(term, IndexRecordOption::WithFreqsAndPositions)?
                {
                    postings.push(p);
                }
            }
        }
        Ok(SegmentProximity {
            doc_ids: reader.fast_fields().u64("doc_id")?.first_or_default_col(0),
            positions: vec![Vec::new(); postings.len()],
            postings,
            leaders: BinaryHeap::new(),
            limit: self.limit,
        })
    }
}

pub(super) struct SegmentProximity {
    doc_ids: Arc<dyn ColumnValues<u64>>,
    postings: Vec<SegmentPostings>,
    positions: Vec<Vec<u32>>,
    // BM25 and its bonus are nonnegative, so their IEEE bits preserve score order.
    leaders: BinaryHeap<Reverse<u32>>,
    limit: usize,
}

impl SegmentProximity {
    fn bonus(&mut self, doc: u32) -> f32 {
        let mut matched = 0;
        for posting in &mut self.postings {
            if posting.doc() < doc {
                posting.seek(doc);
            }
            if posting.doc() == doc {
                matched += 1;
            }
        }
        if matched < 2 {
            return 0.0;
        }
        let mut best = u32::MAX;
        let mut n = 0;
        for posting in &mut self.postings {
            if posting.doc() != doc {
                continue;
            }
            let (previous, rest) = self.positions.split_at_mut(n);
            let current = &mut rest[0];
            posting.positions(current);
            for other in previous {
                let (mut i, mut j) = (0, 0);
                while i < current.len() && j < other.len() {
                    best = best.min(current[i].abs_diff(other[j]));
                    if best <= 1 {
                        return MAX_BONUS;
                    }
                    if current[i] < other[j] {
                        i += 1;
                    } else {
                        j += 1;
                    }
                }
            }
            n += 1;
        }
        MAX_BONUS / best as f32
    }
}

impl ScoreSegmentTweaker<(f32, Reverse<u64>)> for SegmentProximity {
    fn score(&mut self, doc: u32, mut score: f32) -> (f32, Reverse<u64>) {
        if self.postings.len() >= 2 {
            let floor = self.leaders.peek().map_or(0.0, |v| f32::from_bits(v.0));
            // Skip positions if even the maximum bonus cannot beat the Kth hit.
            if self.leaders.len() < self.limit || score + MAX_BONUS >= floor {
                score += self.bonus(doc);
                if self.leaders.len() < self.limit {
                    self.leaders.push(Reverse(score.to_bits()));
                } else if score > floor {
                    *self.leaders.peek_mut().unwrap() = Reverse(score.to_bits());
                }
            }
        }
        (score, Reverse(self.doc_ids.get_val(doc)))
    }
}
