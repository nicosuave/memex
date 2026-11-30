//! Export query-specific term frequencies for read-only lexical benchmark runs.
//! All outputs, including record IDs and excerpts, belong in the private scratch directory.
use anyhow::{Context, Result};
use memex::index::SearchIndex;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use tantivy::postings::Postings;
use tantivy::schema::IndexRecordOption;
use tantivy::{DocSet, TERMINATED, Term};

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    anyhow::ensure!(
        args.len() == 4,
        "INDEX SCRATCH calls|postings|pairs|lengths|fields|feedback|records|context"
    );
    let index_root = Path::new(&args[1]);
    anyhow::ensure!(
        index_root.join("CURRENT").is_file() || index_root.join("meta.json").is_file(),
        "expected an existing Memex index at {}",
        index_root.display()
    );
    let ix = SearchIndex::open_or_create(index_root)?;
    let out = Path::new(&args[2]);
    match args[3].as_str() {
        "lengths" => export_lengths(&ix, out)?,
        "context" => export_context(&ix, out)?,
        "fields" => export_fields(&ix, out)?,
        "feedback" => export_feedback(&ix, out)?,
        "pairs" => export_pairs(&ix, out)?,
        "calls" => {
            let mut writer = BufWriter::new(File::create(out.join("calls.jsonl"))?);
            ix.for_each_record(|r| {
                if r.role == "tool_use"
                    && r.text.contains("additional_queries")
                    && r.text.contains("memex")
                {
                    writeln!(
                        writer,
                        "{}",
                        json!([r.session_id, r.ts, r.doc_id, r.project, r.tool_name, r.text])
                    )?;
                }
                Ok(())
            })?;
            writer.flush()?;
        }
        "records" => {
            let ids: BTreeSet<u64> = serde_json::from_slice(&fs::read(out.join("wanted.json"))?)?;
            let mut writer = BufWriter::new(File::create(out.join("records.jsonl"))?);
            ix.for_each_record(|r| {
                if ids.contains(&r.doc_id) {
                    let text = &r.text[..r.text.floor_char_boundary(r.text.len().min(12000))];
                    let record = json!({
                        "doc_id": r.doc_id,
                        "text": text,
                        "source_path": r.source_path,
                        "session_id": r.session_id,
                        "role": r.role,
                        "tool_name": r.tool_name,
                        "turn_id": r.turn_id,
                        "ts_ms": r.ts,
                        "project": r.project,
                        "record_id": memex::retrieval::canonical_record_id(&r)
                    });
                    writeln!(writer, "{record}")?;
                }
                Ok(())
            })?;
            writer.flush()?;
        }
        "postings" => {
            let cases: Vec<Value> = serde_json::from_slice(&fs::read(out.join("cases.json"))?)?;
            let reader = ix.reader()?;
            let searcher = reader.searcher();
            let field = ix.fields.text;
            let mut tokenizer = ix.index.tokenizer_for_field(field)?;
            let mut vocab = BTreeSet::new();
            let mut tokenized = BTreeMap::new();
            for c in &cases {
                let mut views = Vec::new();
                for q in c["views"].as_array().context("query views")? {
                    let mut stream = tokenizer.token_stream(q.as_str().context("query")?);
                    let mut tokens = Vec::new();
                    while let Some(t) = stream.next() {
                        tokens.push(t.text.clone());
                        vocab.insert(t.text.clone());
                    }
                    views.push(tokens);
                }
                tokenized.insert(c["id"].as_str().context("case id")?, views);
            }
            let tokens: Vec<_> = vocab.into_iter().collect();
            fs::write(
                out.join("terms.json"),
                serde_json::to_vec(&json!([tokens, tokenized]))?,
            )?;
            let mut writers: Vec<_> = (0..tokens.len())
                .map(|n| File::create(out.join(format!("term-{n}.bin"))).map(BufWriter::new))
                .collect::<std::io::Result<_>>()?;
            let mut metadata = BufWriter::new(File::create(out.join("collection.bin"))?);
            let mut base = 0;
            for seg in searcher.segment_readers() {
                let inv = seg.inverted_index(field)?;
                let times = seg.fast_fields().u64("ts")?;
                let ids = seg.fast_fields().u64("doc_id")?;
                let norms = seg.get_fieldnorms_reader(field)?;
                let mut guardian = inv_for_guardian(seg, ix.fields.conversation_kind)?;
                for doc in 0..seg.max_doc() {
                    let excluded = seg.is_deleted(doc)
                        || guardian.as_mut().is_some_and(|p| contains_doc(p, doc));
                    let id = ids.first(doc).context("doc_id")?;
                    let ts = times.first(doc).context("timestamp")?;
                    for v in [id, ts, u64::from(norms.fieldnorm(doc)), u64::from(excluded)] {
                        metadata.write_all(&v.to_le_bytes())?;
                    }
                }
                for (token, writer) in tokens.iter().zip(&mut writers) {
                    let term = Term::from_field_text(field, token);
                    if let Some(mut postings) =
                        inv.read_postings(&term, IndexRecordOption::WithFreqs)?
                    {
                        while postings.doc() != TERMINATED {
                            writer.write_all(&(base + postings.doc()).to_le_bytes())?;
                            writer.write_all(&postings.term_freq().to_le_bytes())?;
                            postings.advance();
                        }
                    }
                }
                base += seg.max_doc();
            }
            metadata.flush()?;
            for w in &mut writers {
                w.flush()?;
            }
        }
        _ => anyhow::bail!("unknown export"),
    }
    Ok(())
}

fn inv_for_guardian(
    seg: &tantivy::SegmentReader,
    field: tantivy::schema::Field,
) -> Result<Option<tantivy::postings::SegmentPostings>> {
    Ok(seg.inverted_index(field)?.read_postings(
        &Term::from_field_text(field, "guardian_review"),
        IndexRecordOption::Basic,
    )?)
}

fn contains_doc(postings: &mut impl DocSet, doc: u32) -> bool {
    if postings.doc() < doc {
        postings.seek(doc);
    }
    postings.doc() == doc
}

fn export_pairs(ix: &SearchIndex, out: &Path) -> Result<()> {
    let (_, queries): (Vec<String>, BTreeMap<String, Vec<Vec<String>>>) =
        serde_json::from_slice(&fs::read(out.join("terms.json"))?)?;
    let mut all = BTreeSet::new();
    for (case, views) in queries {
        if case.starts_with("recall") {
            continue;
        }
        for terms in views {
            for (i, a) in terms.iter().take(12).enumerate() {
                for b in terms.iter().take(12).skip(i + 1) {
                    all.insert((a.min(b).clone(), a.max(b).clone()));
                }
            }
        }
    }
    let pairs: Vec<_> = all.into_iter().collect();
    fs::write(out.join("pairs.json"), serde_json::to_vec(&pairs)?)?;
    let reader = ix.reader()?;
    let s = reader.searcher();
    let mut a_pos = Vec::new();
    let mut b_pos = Vec::new();
    for (number, (a, b)) in pairs.into_iter().enumerate() {
        let mut file = BufWriter::new(File::create(out.join(format!("pair-{number}.bin")))?);
        let mut offset = 0;
        for seg in s.segment_readers() {
            let start = offset;
            offset += seg.max_doc();
            let field = ix.fields.text;
            let inverted = seg.inverted_index(field)?;
            let (Some(mut left), Some(mut right)) = (
                inverted.read_postings(
                    &Term::from_field_text(field, &a),
                    IndexRecordOption::WithFreqsAndPositions,
                )?,
                inverted.read_postings(
                    &Term::from_field_text(field, &b),
                    IndexRecordOption::WithFreqsAndPositions,
                )?,
            ) else {
                continue;
            };
            while left.doc() != TERMINATED && right.doc() != TERMINATED {
                if left.doc() < right.doc() {
                    left.seek(right.doc());
                    continue;
                }
                if right.doc() < left.doc() {
                    right.seek(left.doc());
                    continue;
                }
                left.positions(&mut a_pos);
                right.positions(&mut b_pos);
                let mut next = 0;
                let mut min_dist = u32::MAX;
                let (mut forward, mut reverse, mut windows) = (0u32, 0u32, 0u32);
                for &x in &a_pos {
                    while next < b_pos.len() && b_pos[next] < x {
                        next += 1;
                    }
                    if next > 0 {
                        min_dist = min_dist.min(x - b_pos[next - 1]);
                    }
                    if let Some(&y) = b_pos.get(next)
                        && y != x
                    {
                        min_dist = min_dist.min(y - x);
                    }
                    let lo = b_pos.partition_point(|&v| v < x.saturating_sub(7));
                    for &y in &b_pos[lo..] {
                        if y > x.saturating_add(7) {
                            break;
                        }
                        if x == y {
                            continue;
                        }
                        min_dist = min_dist.min(x.abs_diff(y));
                        if y > x || a != b {
                            windows += 1;
                        }
                        if x + 1 == y {
                            forward += 1;
                        }
                        if y + 1 == x {
                            reverse += 1;
                        }
                    }
                }
                for v in [start + left.doc(), forward, reverse, windows, min_dist] {
                    file.write_all(&v.to_le_bytes())?;
                }
                left.advance();
                right.advance();
            }
        }
        file.flush()?;
    }
    Ok(())
}
fn export_lengths(ix: &SearchIndex, out: &Path) -> Result<()> {
    use rayon::prelude::*;
    use tantivy::TantivyDocument;
    use tantivy::schema::Value as _;
    let reader = ix.reader()?;
    let searcher = reader.searcher();
    let segments = searcher
        .segment_readers()
        .par_iter()
        .map(|seg| -> Result<Vec<u32>> {
            let store = seg.get_store_reader(0)?;
            let mut lengths = Vec::with_capacity(seg.max_doc() as usize);
            let mut analyzer = ix.index.tokenizer_for_field(ix.fields.text)?;
            for doc in store.iter::<TantivyDocument>(None) {
                let stored = doc?;
                let mut stream = analyzer.token_stream(
                    stored
                        .get_first(ix.fields.text)
                        .and_then(|v| v.as_str())
                        .unwrap_or(""),
                );
                let mut length = 0u32;
                while stream.advance() {
                    length += 1;
                }
                lengths.push(length);
            }
            Ok(lengths)
        })
        .collect::<Result<Vec<_>>>()?;
    let mut file = BufWriter::new(File::create(out.join("lengths.bin"))?);
    for seg in segments {
        for length in seg {
            file.write_all(&length.to_le_bytes())?;
        }
    }
    file.flush()?;
    Ok(())
}
fn export_context(ix: &SearchIndex, out: &Path) -> Result<()> {
    use std::collections::{HashMap, HashSet};
    let file = File::open(out.join("records.jsonl"))?;
    let mut groups = HashSet::new();
    let mut wanted = HashSet::new();
    use std::io::{BufRead, BufReader};
    for line in BufReader::new(file).lines() {
        let r: Value = serde_json::from_str(&line?)?;
        groups.insert(r["session_id"].as_str().context("session")?.to_string());
        wanted.insert(r["doc_id"].as_u64().context("id")?);
    }
    let cases: Vec<Value> = serde_json::from_slice(&fs::read(out.join("cases.json"))?)?;
    for c in &cases {
        if let Some(s) = c["origin"].as_str() {
            groups.insert(s.to_string());
        }
    }
    struct Entry {
        ts: u64,
        turn: u32,
        id: u64,
        role: String,
        text: String,
    }
    let mut by_source: HashMap<(String, String), Vec<Entry>> = HashMap::new();
    ix.for_each_record(|r| {
        if groups.contains(&r.session_id) {
            by_source
                .entry((r.session_id, r.source_path))
                .or_default()
                .push(Entry {
                    ts: r.ts,
                    turn: r.turn_id,
                    id: r.doc_id,
                    role: r.role,
                    text: r.text[..r.text.floor_char_boundary(r.text.len().min(900))].to_owned(),
                });
        }
        Ok(())
    })?;
    let mut writer = BufWriter::new(File::create(out.join("neighbors.jsonl"))?);
    let mut prompts = BTreeMap::new();
    for ((session, _), mut entries) in by_source {
        entries.sort_by_key(|v| (v.ts, v.turn, v.id));
        for c in &cases {
            if c["origin"].as_str() == Some(&session) {
                let at = c["asked_at"].as_u64().unwrap_or(0);
                if let Some(user) = entries
                    .iter()
                    .rev()
                    .find(|v| v.ts <= at && v.role == "user" && !v.text.starts_with(['<', '#']))
                {
                    let value = prompts
                        .entry(c["id"].as_str().unwrap())
                        .or_insert((0, String::new()));
                    if value.0 < user.ts {
                        *value = (user.ts, user.text.clone());
                    }
                }
            }
        }
        let mut prev_user = None;
        for (i, v) in entries.iter().enumerate() {
            if wanted.contains(&v.id) {
                let neighbors = entries[i.saturating_sub(2)..(i + 3).min(entries.len())]
                    .iter()
                    .filter(|n| n.id != v.id)
                    .map(|n| json!([n.id, n.ts, n.role, n.text]))
                    .collect::<Vec<_>>();
                writeln!(writer, "{}", json!([v.id, prev_user, neighbors]))?;
            }
            if v.role == "user" {
                prev_user = Some((v.id, v.ts, v.text.as_str()));
            }
        }
    }
    writer.flush()?;
    fs::write(out.join("prompts.json"), serde_json::to_vec(&prompts)?)?;
    Ok(())
}
fn export_fields(ix: &SearchIndex, out: &Path) -> Result<()> {
    use std::collections::HashMap;
    use tantivy::TantivyDocument;
    use tantivy::schema::Value as _;
    let reader = ix.reader()?;
    let s = reader.searcher();
    let fields = &ix.fields;
    let mut dict = HashMap::new();
    let mut vocab = Vec::new();
    let mut file = BufWriter::new(File::create(out.join("field-rows.bin"))?);
    let mut analyzer = ix.index.tokenizer_for_field(fields.text)?;
    for seg in s.segment_readers() {
        let store = seg.get_store_reader(0)?;
        for doc in store.iter::<TantivyDocument>(None) {
            let r = doc?;
            let strings = [fields.project, fields.tool_name, fields.role].map(|f| {
                r.get_first(f)
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_owned()
            });
            let n = *dict.entry(strings.clone()).or_insert_with(|| {
                let n = vocab.len() as u32;
                let tokens = strings.map(|t| {
                    let mut tokens = vec![];
                    let mut stream = analyzer.token_stream(&t);
                    while let Some(x) = stream.next() {
                        tokens.push(x.text.clone())
                    }
                    tokens
                });
                vocab.push(tokens);
                n
            });
            file.write_all(&n.to_le_bytes())?;
        }
    }
    file.flush()?;
    fs::write(out.join("field-values.json"), serde_json::to_vec(&vocab)?)?;
    Ok(())
}
fn export_feedback(ix: &SearchIndex, out: &Path) -> Result<()> {
    use std::ops::Bound;
    use tantivy::TantivyDocument;
    use tantivy::collector::TopDocs;
    use tantivy::query::{
        BooleanQuery, BoostQuery, ConstScoreQuery, Occur, Query, RangeQuery, TermQuery,
    };
    use tantivy::schema::Value as _;
    let cases: Vec<Value> = serde_json::from_slice(&fs::read(out.join("weighted.json"))?)?;
    let reader = ix.reader()?;
    let s = reader.searcher();
    let mut tok = ix.index.tokenizer_for_field(ix.fields.text)?;
    let mut file = BufWriter::new(File::create(out.join("feedback.jsonl"))?);
    for c in cases {
        let mut views = vec![];
        for model in c["models"].as_array().context("models")? {
            let mut weights = BTreeMap::new();
            for (term, w) in model.as_object().context("weighted terms")? {
                let mut st = tok.token_stream(term);
                while let Some(t) = st.next() {
                    *weights.entry(t.text.clone()).or_insert(0.) += w.as_f64().unwrap_or(0.) as f32;
                }
            }
            let terms = weights
                .into_iter()
                .map(|(t, w)| {
                    let term = TermQuery::new(
                        Term::from_field_text(ix.fields.text, &t),
                        IndexRecordOption::WithFreqs,
                    );
                    (
                        Occur::Should,
                        Box::new(BoostQuery::new(Box::new(term), w)) as Box<dyn Query>,
                    )
                })
                .collect();
            let ts = RangeQuery::new_u64_bounds(
                "ts".into(),
                Bound::Unbounded,
                Bound::Included(c["cut"].as_u64().context("cutoff")?),
            );
            let guard = TermQuery::new(
                Term::from_field_text(ix.fields.conversation_kind, "guardian_review"),
                IndexRecordOption::Basic,
            );
            let query = BooleanQuery::new(vec![
                (Occur::Must, Box::new(BooleanQuery::new(terms))),
                (
                    Occur::Must,
                    Box::new(ConstScoreQuery::new(Box::new(ts), 0.)),
                ),
                (Occur::MustNot, Box::new(guard)),
            ]);
            let mut page = vec![];
            for (score, addr) in s.search(&query, &TopDocs::with_limit(100))? {
                let doc = s.doc::<TantivyDocument>(addr)?;
                page.push((
                    doc.get_first(ix.fields.doc_id)
                        .and_then(|v| v.as_u64())
                        .context("id")?,
                    score,
                ));
            }
            views.push(json!({"rm3":page}));
        }
        writeln!(file, "{}", json!([c["id"], views]))?;
    }
    file.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::schema::{STRING, Schema};
    use tantivy::{Index, TantivyDocument, doc};

    #[test]
    fn guardian_membership_handles_gaps_and_exhaustion() {
        let mut schema = Schema::builder();
        let kind = schema.add_text_field("conversation_kind", STRING);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer::<TantivyDocument>(15_000_000).unwrap();
        for id in 0..9 {
            let value = if [2, 5].contains(&id) {
                "guardian_review"
            } else {
                "main"
            };
            writer.add_document(doc!(kind => value)).unwrap();
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        assert_eq!(searcher.segment_readers().len(), 1);
        let mut postings = inv_for_guardian(&searcher.segment_readers()[0], kind)
            .unwrap()
            .unwrap();
        for id in 0..9 {
            assert_eq!(contains_doc(&mut postings, id), [2, 5].contains(&id));
        }
        assert_eq!(postings.doc(), TERMINATED);
    }
}
