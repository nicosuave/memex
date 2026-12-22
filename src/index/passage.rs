//! Score dense matches inside long tool output using the positions already in the index.

use super::{IndexFields, RelevanceOrder};
use anyhow::Result;
use std::collections::HashMap;
use tantivy::fieldnorm::FieldNormReader;
use tantivy::postings::{Postings, SegmentPostings};
use tantivy::query::Bm25Weight;
use tantivy::query_grammar::{UserInputAst, UserInputLeaf};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DocAddress, DocSet, Index, Searcher, SegmentReader, Term};

pub(super) const CANDIDATES: usize = 100;
const MIN_TOKENS: u32 = 128;
const WINDOW: u32 = 32;
const STRIDE: u32 = WINDOW / 2;

struct Phrase {
    terms: Vec<(u32, Term)>,
    weight: Bm25Weight,
}

// Only score independent literals. Explicit boolean, proximity and field queries
// keep their parsed whole-record semantics. Use the index's own analyzer so
// quoted phrases and identifiers split on punctuation keep their token positions.
fn phrases(index: &Index, searcher: &Searcher, field: Field, query: &str) -> Result<Vec<Phrase>> {
    let Ok(ast) = tantivy::query_grammar::parse_query(query) else {
        return Ok(Vec::new());
    };
    let clauses = match ast {
        UserInputAst::Clause(clauses) => clauses,
        leaf => vec![(None, leaf)],
    };
    let mut analyzer = index.tokenizer_for_field(field)?;
    let mut phrases = Vec::new();
    for (occur, clause) in clauses {
        let (None, UserInputAst::Leaf(leaf)) = (occur, clause) else {
            return Ok(Vec::new());
        };
        let UserInputLeaf::Literal(literal) = *leaf else {
            return Ok(Vec::new());
        };
        if literal.field_name.is_some() || literal.slop != 0 || literal.prefix {
            return Ok(Vec::new());
        }
        let mut stream = analyzer.token_stream(&literal.phrase);
        let mut terms = Vec::new();
        let mut offsets = Vec::new();
        while let Some(token) = stream.next() {
            terms.push(Term::from_field_text(field, &token.text));
            offsets.push(token.position as u32);
        }
        if let Some(&first) = offsets.first() {
            let weight = Bm25Weight::for_terms(searcher, &terms)?;
            phrases.push(Phrase {
                terms: offsets
                    .into_iter()
                    .map(|pos| pos - first)
                    .zip(terms)
                    .collect(),
                weight,
            });
        }
    }
    Ok(phrases)
}

/// A segment, and records in it: their numbers, and their places among the candidates.
type InSegment<'a> = (&'a SegmentReader, Vec<(u32, usize)>);

/// By segment, the candidates that are long enough tool output.
pub(super) fn eligible<'a>(
    fields: &IndexFields,
    searcher: &'a Searcher,
    candidates: impl Iterator<Item = DocAddress>,
) -> Result<Vec<InSegment<'a>>> {
    let mut segments = vec![Vec::new(); searcher.segment_readers().len()];
    for (rank, addr) in candidates.enumerate() {
        segments[addr.segment_ord as usize].push((addr.doc_id, rank));
    }
    let role = Term::from_field_text(fields.role, "tool_result");
    let mut eligible = Vec::new();
    for (segment, mut docs) in searcher.segment_readers().iter().zip(segments) {
        if docs.is_empty() {
            continue;
        }
        let Some(mut roles) = segment
            .inverted_index(fields.role)?
            .read_postings(&role, IndexRecordOption::Basic)?
        else {
            continue;
        };
        let norms = segment.get_fieldnorms_reader(fields.text)?;
        docs.sort_unstable();
        docs.retain(|&(doc, _)| norms.fieldnorm(doc) >= MIN_TOKENS && has_doc(&mut roles, doc));
        if !docs.is_empty() {
            eligible.push((segment, docs));
        }
    }
    Ok(eligible)
}

pub(super) fn rerank(
    index: &Index,
    fields: &IndexFields,
    searcher: &Searcher,
    query: &str,
    candidates: &mut [(RelevanceOrder, DocAddress)],
) -> Result<()> {
    let addresses = candidates.iter().map(|(_, address)| *address);
    let eligible = eligible(fields, searcher, addresses)?;
    if eligible.is_empty() {
        return Ok(());
    }

    let phrases = phrases(index, searcher, fields.text, query)?;
    if phrases.is_empty() {
        return Ok(());
    }
    for (segment, docs) in eligible {
        let inverted = segment.inverted_index(fields.text)?;
        let mut scores = vec![HashMap::<u32, f32>::new(); docs.len()];
        for phrase in &phrases {
            phrase.add_scores(&inverted, &docs, &mut scores)?;
        }
        for ((_, rank), windows) in docs.into_iter().zip(scores) {
            let score = &mut candidates[rank].0.0;
            *score = windows.into_values().fold(*score, f32::max);
        }
    }
    candidates.sort_by(|(a, _), (b, _)| b.partial_cmp(a).unwrap_or(std::cmp::Ordering::Equal));
    Ok(())
}

fn has_doc(postings: &mut SegmentPostings, doc: u32) -> bool {
    if postings.doc() < doc {
        postings.seek(doc);
    }
    postings.doc() == doc
}

impl Phrase {
    fn add_scores(
        &self,
        inverted: &tantivy::InvertedIndexReader,
        docs: &[(u32, usize)],
        scores: &mut [HashMap<u32, f32>],
    ) -> Result<()> {
        let mut postings = Vec::new();
        for (_, term) in &self.terms {
            if let Some(posting) =
                inverted.read_postings(term, IndexRecordOption::WithFreqsAndPositions)?
            {
                postings.push(posting);
            }
        }
        if postings.len() != self.terms.len() {
            return Ok(());
        }
        let mut positions = vec![Vec::new(); postings.len()];
        let mut counts = HashMap::<u32, u32>::new();
        for (&(doc, _), windows) in docs.iter().zip(scores) {
            if !postings.iter_mut().all(|p| has_doc(p, doc)) {
                continue;
            }
            for (p, pos) in postings.iter_mut().zip(&mut positions) {
                p.positions(pos);
            }
            self.count_windows(&positions, &mut counts);
            for (&window, &count) in &counts {
                *windows.entry(window).or_default() += self
                    .weight
                    .score(FieldNormReader::fieldnorm_to_id(WINDOW), count);
            }
        }
        Ok(())
    }

    fn count_windows(&self, positions: &[Vec<u32>], counts: &mut HashMap<u32, u32>) {
        counts.clear();
        for &start in &positions[0] {
            let matches = self
                .terms
                .iter()
                .zip(positions)
                .skip(1)
                .all(|((offset, _), pos)| pos.binary_search(&(start + offset)).is_ok());
            if matches {
                let end = start + self.terms.last().unwrap().0;
                // One occurrence can contribute to two overlapping windows.
                let aligned = start / STRIDE * STRIDE;
                for window in [Some(aligned), aligned.checked_sub(STRIDE)]
                    .into_iter()
                    .flatten()
                {
                    if end - window < WINDOW {
                        *counts.entry(window).or_default() += 1;
                    }
                }
            }
        }
    }
}
