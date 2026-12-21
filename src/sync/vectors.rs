//! Content-addressed vector shard sync (reusing `vector_transfer`'s `utf8-prefix-8192` SHA-256
//! key scheme so embeddings computed on one machine or Modal GPU can be imported by any other
//! machine without re-running model inference).

use crate::config::Paths;
use crate::index::SearchIndex;
use crate::types::Record;
use crate::vector::VectorIndex;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

pub const VECTOR_SHARD_FORMAT: u32 = 1;

pub fn vector_shard_key(shard_sha: &str) -> String {
    format!("vectors/{shard_sha}.zst")
}

/// Content-addressed hash key matching `crate::vector_transfer` (`Sha256(first <= 8192 UTF-8 bytes)`).
pub fn vector_content_hash(record: &Record) -> Option<String> {
    if !matches!(record.role.as_str(), "user" | "assistant")
        || !crate::vector_backfill::has_embeddable_text(&record.text)
    {
        return None;
    }
    let mut end = record.text.len().min(8192);
    while !record.text.is_char_boundary(end) {
        end -= 1;
    }
    Some(format!(
        "{:x}",
        Sha256::digest(&record.text.as_bytes()[..end])
    ))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorShardEntry {
    /// 64-char hex SHA-256 of the first <= 8192 UTF-8 bytes of the record text.
    pub hash: String,
    pub embedding: Vec<f32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorShard {
    pub format: u32,
    pub model: String,
    pub dimensions: usize,
    pub entries: Vec<VectorShardEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VectorShardRef {
    pub shard_sha: String,
    pub model: String,
    pub dimensions: usize,
    pub r2_key: String,
    pub vector_count: usize,
    pub created_ms: i64,
}

impl VectorShard {
    pub fn encode_zst(&self) -> Result<(Vec<u8>, String)> {
        let json = serde_json::to_vec(self)?;
        let sha = super::sha256_hex(&json);
        let compressed = zstd::encode_all(json.as_slice(), 3).context("compress vector shard")?;
        Ok((compressed, sha))
    }

    pub fn decode_zst(compressed: &[u8]) -> Result<Self> {
        let raw = super::decode_zstd_bounded(compressed, 64 * 1024 * 1024)
            .context("decompress vector shard")?;
        let shard: Self = serde_json::from_slice(&raw).context("parse vector shard")?;
        if shard.format != VECTOR_SHARD_FORMAT {
            bail!(
                "unsupported vector shard format {} (expected {VECTOR_SHARD_FORMAT})",
                shard.format
            );
        }
        Ok(shard)
    }

    pub fn decode_zst_verified(compressed: &[u8], expected_sha: &str) -> Result<Self> {
        let raw = super::decode_zstd_bounded(compressed, 64 * 1024 * 1024)
            .context("decompress vector shard")?;
        let actual_sha = super::sha256_hex(&raw);
        if actual_sha != expected_sha {
            bail!("vector shard sha256 mismatch: expected {expected_sha}, got {actual_sha}");
        }
        let shard: Self = serde_json::from_slice(&raw).context("parse vector shard")?;
        if shard.format != VECTOR_SHARD_FORMAT {
            bail!(
                "unsupported vector shard format {} (expected {VECTOR_SHARD_FORMAT})",
                shard.format
            );
        }
        Ok(shard)
    }
}

/// Extract existing local embeddings for `records` (never runs model inference).
/// Returns `Ok(None)` when no local vector store exists or none of `records` are embedded yet.
pub fn export_shard_for_records(paths: &Paths, records: &[Record]) -> Result<Option<VectorShard>> {
    if records.is_empty() || !VectorIndex::exists(&paths.vectors) {
        return Ok(None);
    }
    let vectors = VectorIndex::open(&paths.vectors)?;
    let Some(model) = vectors.model().map(ToString::to_string) else {
        return Ok(None);
    };
    let dimensions = vectors.dimensions();
    let mut seen = HashSet::new();
    let mut entries = Vec::new();
    for record in records {
        let Some(hash) = vector_content_hash(record) else {
            continue;
        };
        if seen.contains(&hash) {
            continue;
        }
        if let Some(embedding) = vectors.embedding(record.doc_id)?
            && embedding.len() == dimensions
            && embedding.iter().all(|v| v.is_finite())
        {
            seen.insert(hash.clone());
            entries.push(VectorShardEntry { hash, embedding });
        }
    }
    if entries.is_empty() {
        return Ok(None);
    }
    Ok(Some(VectorShard {
        format: VECTOR_SHARD_FORMAT,
        model,
        dimensions,
        entries,
    }))
}

/// Outcome of importing one or more vector shards against the current local `SearchIndex`.
#[derive(Debug, Clone, Default)]
pub struct VectorImportReport {
    pub imported: usize,
    /// Shard indices (into the input slice) that were model/dimension compatible AND whose
    /// ENTIRE set of valid entries matched local documents that are now present in `VectorIndex`.
    /// Partially matched shards (e.g. holding vectors A & B when only A is indexed so far) are
    /// intentionally NOT marked fully satisfied so B can still be imported once its record arrives.
    pub fully_satisfied_indices: HashSet<usize>,
}

/// Import a remote `VectorShard` into the local `VectorIndex` for any local `SearchIndex`
/// documents whose text hash matches (requiring exact model and dimension compatibility so an
/// existing vector store—including legacy unnamed stores—is never silently wiped or mixed).
pub fn import_shard(paths: &Paths, shard: &VectorShard) -> Result<usize> {
    Ok(import_shards_batch(paths, std::slice::from_ref(shard))?.imported)
}

/// Import multiple remote `VectorShard`s in a single pass and publish ONE `VectorIndex`
/// generation (holding no lock itself—callers MUST hold `IngestLease::acquire_embedding`!).
pub fn import_shards_batch(paths: &Paths, shards: &[VectorShard]) -> Result<VectorImportReport> {
    let mut report = VectorImportReport::default();
    if shards.is_empty() || !SearchIndex::exists(&paths.index) {
        return Ok(report);
    }

    // Determine exact target model & dimensions from existing local VectorIndex if present,
    // refusing to overwrite a legacy `model == None` index or mix models.
    let (target_model, target_dims) = if VectorIndex::exists(&paths.vectors) {
        let existing = VectorIndex::open(&paths.vectors)?;
        let Some(model) = existing.model().map(ToString::to_string) else {
            return Ok(report);
        };
        (model, existing.dimensions())
    } else {
        let Some(first) = shards.iter().find(|s| !s.entries.is_empty()) else {
            return Ok(report);
        };
        (first.model.clone(), first.dimensions)
    };

    // Map content hash -> embedding, and track every valid unique hash per compatible shard.
    let mut lookup: HashMap<&str, &[f32]> = HashMap::new();
    let mut shard_hashes: Vec<Option<HashSet<&str>>> = vec![None; shards.len()];
    for (idx, shard) in shards.iter().enumerate() {
        if shard.model != target_model || shard.dimensions != target_dims {
            continue;
        }
        let mut expected = HashSet::new();
        for e in &shard.entries {
            if e.embedding.len() == target_dims && e.embedding.iter().all(|v| v.is_finite()) {
                lookup
                    .entry(e.hash.as_str())
                    .or_insert(e.embedding.as_slice());
                expected.insert(e.hash.as_str());
            }
        }
        if !expected.is_empty() {
            shard_hashes[idx] = Some(expected);
        }
    }
    if lookup.is_empty() {
        return Ok(report);
    }

    let index = SearchIndex::open_existing(&paths.index)?;
    let mut vectors =
        VectorIndex::open_or_create(&paths.vectors, target_dims, Some(&target_model))?;
    let mut imported = 0usize;
    let mut covered_hashes: HashSet<String> = HashSet::new();
    index.for_each_record(|record| {
        if let Some(hash) = vector_content_hash(&record)
            && let Some(embedding) = lookup.get(hash.as_str())
        {
            if !vectors.contains(record.doc_id) {
                vectors.add(record.doc_id, embedding)?;
                imported += 1;
            }
            covered_hashes.insert(hash);
        }
        Ok(())
    })?;
    if imported > 0 {
        vectors.save()?;
    }
    for (idx, maybe_expected) in shard_hashes.into_iter().enumerate() {
        if let Some(expected) = maybe_expected
            && expected.iter().all(|h| covered_hashes.contains(*h))
        {
            report.fully_satisfied_indices.insert(idx);
        }
    }
    report.imported = imported;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SourceKind;

    fn sample_record(doc_id: u64, text: &str) -> Record {
        Record {
            doc_id,
            ts: 1_700_000_000_000,
            source: SourceKind::Claude,
            session_id: "ses-vec-1".into(),
            turn_id: 1,
            role: "user".into(),
            text: text.into(),
            tool_name: None,
            tool_input: None,
            tool_output: None,
            links: crate::types::RecordLinks::default(),
            project: "demo".into(),
            source_path: "/tmp/ses-vec-1.jsonl".into(),
        }
    }

    #[test]
    fn vector_shard_exports_round_trips_and_imports_without_inference() {
        let dir_a = tempfile::tempdir().unwrap();
        let paths_a = Paths::new(Some(dir_a.path().to_path_buf())).unwrap();
        paths_a.ensure_dirs().unwrap();

        let rec_a = sample_record(7, "Investigate vector_shard_roundtrip behavior");
        let mut vec_a =
            VectorIndex::open_or_create(&paths_a.vectors, 4, Some("test-model-v1")).unwrap();
        vec_a.add(7, &[0.25, 0.5, 0.75, 0.125]).unwrap();
        vec_a.save().unwrap();

        let shard = export_shard_for_records(&paths_a, std::slice::from_ref(&rec_a))
            .unwrap()
            .expect("expected exported shard");
        assert_eq!(shard.entries.len(), 1);
        let (encoded, sha) = shard.encode_zst().unwrap();
        assert_eq!(sha.len(), 64);
        let decoded = VectorShard::decode_zst(&encoded).unwrap();
        assert_eq!(decoded.model, "test-model-v1");
        assert_eq!(decoded.dimensions, 4);

        // Machine B has the same text indexed under a DIFFERENT doc_id (99) and NO local embeddings yet!
        let dir_b = tempfile::tempdir().unwrap();
        let paths_b = Paths::new(Some(dir_b.path().to_path_buf())).unwrap();
        paths_b.ensure_dirs().unwrap();
        let idx_b = SearchIndex::open_or_create_for_ingest(&paths_b.index).unwrap();
        let mut writer = idx_b.writer().unwrap();
        let rec_b = sample_record(99, "Investigate vector_shard_roundtrip behavior");
        idx_b.add_record_owned(&mut writer, rec_b).unwrap();
        writer.commit().unwrap();
        idx_b.publish_generation().unwrap();

        let imported = import_shard(&paths_b, &decoded).unwrap();
        assert_eq!(imported, 1);

        let vec_b = VectorIndex::open(&paths_b.vectors).unwrap();
        assert!(vec_b.contains(99));
        let hits = vec_b.search(&[0.25, 0.5, 0.75, 0.125], 5).unwrap();
        assert_eq!(hits[0].0, 99);
    }
}
