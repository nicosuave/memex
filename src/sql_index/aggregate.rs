//! Exact partial aggregates on a pinned reader. Decline the optimization if a
//! segment cannot represent every group key or the result would be large.
use super::{COLUMNS, Cell, Column, Cursor, ScanPlan, Scope, Snapshot};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tantivy::schema::IndexRecordOption;

const MAX_GROUPS: usize = 4096;
// Fit three keys per group in one frame, even with JSON escaping.
const MAX_KEY_BYTES: usize = 512;

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct AggregatePlan {
    pub scope: Scope,
    pub fts: Option<String>,
    pub groups: Vec<Column>,
    pub measures: Vec<Measure>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) enum Measure {
    Min(Column),
    Max(Column),
    Sum(Column),
    SumLength(Column),
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Partial {
    pub keys: Vec<String>,
    pub rows: u64,
    pub values: Vec<Option<u64>>,
}

impl Partial {
    pub fn count(rows: u64) -> Self {
        Self {
            rows,
            ..Self::default()
        }
    }
}

impl AggregatePlan {
    pub fn unfiltered(&self) -> bool {
        self.scope == Scope::default() && self.fts.is_none()
    }

    pub fn execute(&self, snapshot: &Snapshot) -> Result<Option<Vec<Partial>>> {
        ensure!(
            self.scope.grams.is_empty(),
            "substring candidates require rechecking"
        );
        if !self.measures.is_empty() {
            return self.reduce(snapshot);
        }
        let weight = self.scope.weight(snapshot, self.fts.as_deref())?;
        let segments = snapshot.searcher.segment_readers();
        if self.groups.is_empty() {
            let mut count = 0;
            for segment in segments {
                count += u64::from(weight.count(segment)?);
            }
            return Ok(Some(vec![Partial::count(count)]));
        }

        // These are required, single-valued STRING fields in Memex. Older
        // indexes can lack a field, or omit an oversized token from postings.
        ensure!(self.groups.len() <= 3, "too many count keys");
        let mut fields = Vec::new();
        for &column in &self.groups {
            ensure!(
                matches!(column, Column::Role | Column::Source | Column::Project),
                "unsupported count key"
            );
            let Some(field) = column.field(&snapshot.index.fields) else {
                return Ok(None);
            };
            fields.push(field);
        }
        let mut totals = BTreeMap::<_, u64>::new();
        for segment in segments {
            // Encode a key tuple as an ordinal in the product of the small
            // term dictionaries. Only the current segment needs a doc map.
            let direct = fields.len() == 1 && self.unfiltered() && !segment.has_deletes();
            let mut ordinals = if direct {
                vec![]
            } else {
                vec![0u16; segment.max_doc() as usize]
            };
            let mut dictionaries = Vec::new();
            let mut cardinality = 1;
            let mut counts = Vec::new();
            for &field in &fields {
                let index = segment.inverted_index(field)?;
                let size = index.terms().num_terms();
                if size == 0 || size > MAX_GROUPS / cardinality {
                    return Ok(None);
                }
                let mut terms = index.terms().stream()?;
                let mut keys = Vec::with_capacity(size);
                let mut indexed = 0u64;
                while terms.advance() {
                    if terms.key().len() > MAX_KEY_BYTES {
                        return Ok(None);
                    }
                    let frequency = u64::from(terms.value().doc_freq);
                    indexed += frequency;
                    if direct {
                        counts.push(frequency);
                    } else {
                        let contribution = (keys.len() * cardinality) as u16;
                        let mut postings = index.read_block_postings_from_terminfo(
                            terms.value(),
                            IndexRecordOption::Basic,
                        )?;
                        while !postings.docs().is_empty() {
                            for &doc in postings.docs() {
                                ordinals[doc as usize] += contribution;
                            }
                            postings.advance();
                        }
                    }
                    keys.push(std::str::from_utf8(terms.key())?.to_owned());
                }
                if indexed != u64::from(segment.max_doc()) {
                    return Ok(None);
                }
                cardinality *= size;
                dictionaries.push(keys);
            }
            if !direct {
                counts.resize(cardinality, 0);
                weight.for_each_no_score(segment, &mut |docs| {
                    for &doc in docs {
                        if !segment.is_deleted(doc) {
                            counts[ordinals[doc as usize] as usize] += 1;
                        }
                    }
                })?;
            }
            for (mut ordinal, n) in counts.into_iter().enumerate() {
                if n == 0 {
                    continue;
                }
                let mut key = Vec::with_capacity(fields.len());
                for dictionary in &dictionaries {
                    key.push(dictionary[ordinal % dictionary.len()].clone());
                    ordinal /= dictionary.len();
                }
                *totals.entry(key).or_default() += n;
                if totals.len() > MAX_GROUPS {
                    return Ok(None);
                }
            }
        }
        Ok(Some(
            totals
                .into_iter()
                .map(|(keys, rows)| Partial {
                    keys,
                    rows,
                    values: vec![],
                })
                .collect(),
        ))
    }

    // Fold projected values in place. Missing values stay NULL until the
    // first non-NULL input. Leave sums wider than u64 to DuckDB's HUGEINT.
    fn reduce(&self, snapshot: &Snapshot) -> Result<Option<Vec<Partial>>> {
        ensure!(
            self.groups.is_empty() && self.measures.len() <= COLUMNS.len(),
            "invalid scalar aggregate"
        );
        let projection = self
            .measures
            .iter()
            .map(|&measure| match measure {
                Measure::Min(col) | Measure::Max(col) | Measure::Sum(col)
                    if col.number().is_some() =>
                {
                    Ok(col)
                }
                Measure::SumLength(col) if col.number().is_none() => Ok(col),
                _ => anyhow::bail!("invalid aggregate type"),
            })
            .collect::<Result<Vec<_>>>()?;
        let plan = ScanPlan::new(snapshot, &self.scope, self.fts.as_deref(), projection)?;
        let mut jobs = 0..plan.job_count();
        let mut cursor = Cursor::default();
        let mut partial = Partial {
            values: vec![None; self.measures.len()],
            ..Partial::default()
        };
        let mut overflow = false;
        loop {
            let rows = plan.read(
                &mut cursor,
                4096,
                || jobs.next(),
                |_, i, cell| {
                    let value = match cell {
                        Cell::Integer(value) => value,
                        Cell::Text(text) => text.map(|s| s.chars().count() as u64),
                    };
                    let Some(value) = value else { return Ok(()) };
                    let slot = &mut partial.values[i];
                    *slot = match self.measures[i] {
                        Measure::Min(_) => Some(slot.unwrap_or(value).min(value)),
                        Measure::Max(_) => Some(slot.unwrap_or(value).max(value)),
                        Measure::Sum(_) | Measure::SumLength(_) => {
                            slot.unwrap_or(0).checked_add(value)
                        }
                    };
                    overflow |= slot.is_none();
                    Ok(())
                },
            )?;
            if overflow {
                return Ok(None);
            }
            if rows == 0 {
                return Ok(Some(vec![partial]));
            }
            partial.rows += rows as u64;
        }
    }
}
