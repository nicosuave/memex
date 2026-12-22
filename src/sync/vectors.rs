//! Publish embeddings, and search the ones other machines published.
//!
//! Components are sent as bytes instead of floats: a quarter of the size, for a similarity that
//! differs in the third decimal. Searching compares against every vector, which needs no index to
//! build and stays exact.

use super::data::VECTORS;
use super::hex;
use crate::vector::VectorIndex;
use anyhow::{Context, Result, anyhow};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::Path;

/// Document ids are handed out in order, so new records only change the last shard.
const SHARD_IDS: u64 = 8192;

#[derive(Serialize, Deserialize)]
pub(super) struct Shard {
    pub model: Option<String>,
    pub dimensions: usize,
    ids: Vec<u64>,
    /// `dimensions` components for each id.
    components: Vec<i8>,
}

pub(super) fn note(directory: &Path) -> Result<Option<String>> {
    VectorIndex::snapshot_revision(directory)
}

pub(super) fn shards(directory: &Path) -> Result<Vec<(String, String)>> {
    let vectors = VectorIndex::open(directory)?;
    let mut shards: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for id in vectors.doc_ids() {
        shards.entry(id / SHARD_IDS).or_default().push(id);
    }
    Ok(shards
        .into_iter()
        .map(|(shard, mut ids)| {
            ids.sort_unstable();
            // Within a lineage, an id always means the same record and so the same embedding.
            let mut digest = Sha256::new();
            digest.update(format!(
                "{:?}:{}:{:?}",
                vectors.model(),
                vectors.dimensions(),
                vectors.lineage()
            ));
            for id in ids {
                digest.update(id.to_le_bytes());
            }
            let digest = hex(&digest.finalize())[..32].to_string();
            (format!("{VECTORS}/{shard}"), digest)
        })
        .collect())
}

pub(super) fn shard(vectors: &VectorIndex, shard: u64) -> Result<Vec<u8>> {
    let mut ids: Vec<u64> = vectors
        .doc_ids()
        .filter(|id| id / SHARD_IDS == shard)
        .collect();
    ids.sort_unstable();
    let mut components = Vec::with_capacity(ids.len() * vectors.dimensions());
    for id in &ids {
        let embedding = vectors
            .embedding(*id)?
            .ok_or_else(|| anyhow!("embedding {id} disappeared"))?;
        components.extend(quantize(&embedding));
    }
    let shard = Shard {
        model: vectors.model().map(str::to_owned),
        dimensions: vectors.dimensions(),
        ids,
        components,
    };
    Ok(postcard::to_stdvec(&shard)?)
}

fn quantize(embedding: &[f32]) -> impl Iterator<Item = i8> + '_ {
    let largest = embedding
        .iter()
        .fold(0f32, |largest, value| largest.max(value.abs()));
    let scale = if largest > 0.0 { 127.0 / largest } else { 0.0 };
    embedding
        .iter()
        .map(move |value| (value * scale).round() as i8)
}

impl Shard {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let shard: Self = postcard::from_bytes(bytes).context("unreadable vectors")?;
        if shard.components.len() != shard.ids.len() * shard.dimensions {
            return Err(anyhow!("vectors are incomplete"));
        }
        Ok(shard)
    }
}

/// The `limit` nearest documents as (cosine distance, shard, document id), nearest first.
pub(super) fn nearest(shards: &[Shard], query: &[f32], limit: usize) -> Vec<(f32, usize, u64)> {
    let query_norm = norm(query.iter().map(|value| value * value));
    let mut found: Vec<(f32, usize, u64)> = shards
        .par_iter()
        .enumerate()
        .filter(|(_, shard)| shard.dimensions == query.len() && !query.is_empty())
        .flat_map_iter(|(at, shard)| {
            let vectors = shard.components.chunks_exact(shard.dimensions);
            shard.ids.iter().zip(vectors).map(move |(id, vector)| {
                let (mut dot, mut square) = (0f32, 0f32);
                for (left, right) in query.iter().zip(vector) {
                    let right = f32::from(*right);
                    dot += left * right;
                    square += right * right;
                }
                let scale = query_norm * square.sqrt();
                let cosine = if scale > 0.0 { dot / scale } else { 0.0 };
                (1.0 - cosine, at, *id)
            })
        })
        .collect();
    let by_distance = |a: &(f32, usize, u64), b: &(f32, usize, u64)| {
        a.0.total_cmp(&b.0).then((a.1, a.2).cmp(&(b.1, b.2)))
    };
    if found.len() > limit {
        found.select_nth_unstable_by(limit, by_distance);
        found.truncate(limit);
    }
    found.sort_by(by_distance);
    found
}

fn norm(squares: impl Iterator<Item = f32>) -> f32 {
    squares.sum::<f32>().sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn published_vectors_rank_like_the_originals() {
        let root = tempfile::tempdir().unwrap();
        let mut vectors = VectorIndex::open_or_create(root.path(), 32, Some("minilm")).unwrap();
        let embedding = |seed: u64| -> Vec<f32> {
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            (0..32)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (state % 2000) as f32 / 1000.0 - 1.0
                })
                .collect()
        };
        // Two shards, with a gap where a record was deleted.
        for id in (1..200)
            .chain(SHARD_IDS..SHARD_IDS + 100)
            .filter(|id| *id != 50)
        {
            vectors.add(id, &embedding(id)).unwrap();
        }
        vectors.save().unwrap();
        let listed = super::shards(root.path()).unwrap();
        assert_eq!(listed.len(), 2);
        // An update keeps what is unchanged, and a rebuild that reuses the ids does not.
        let mut updated = VectorIndex::open(root.path()).unwrap();
        updated.add(SHARD_IDS + 200, &embedding(9)).unwrap();
        updated.save().unwrap();
        let after = super::shards(root.path()).unwrap();
        assert_eq!(
            (after[0] == listed[0], after[1] == listed[1]),
            (true, false)
        );
        let mut rebuilt = VectorIndex::empty_replacement(root.path(), 32, Some("minilm")).unwrap();
        for id in vectors.doc_ids() {
            rebuilt.add(id, &embedding(id + 1)).unwrap();
        }
        rebuilt.save().unwrap();
        let after = super::shards(root.path()).unwrap();
        assert!(after[0] != listed[0] && after[1] != listed[1]);

        let shards: Vec<_> = (0..2)
            .map(|at| Shard::decode(&shard(&vectors, at).unwrap()).unwrap())
            .collect();
        for query in [3, 77, SHARD_IDS + 5] {
            let exact = vectors.search(&embedding(query), 5).unwrap();
            let found = nearest(&shards, &embedding(query), 5);
            assert_eq!(found[0].2, query);
            for ((id, distance), (near, _, found)) in exact.iter().zip(&found) {
                assert_eq!(id, found);
                assert!((distance - near).abs() < 0.01, "{distance} {near}");
            }
        }
    }
}
