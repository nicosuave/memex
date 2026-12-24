//! Publish embeddings, and search the ones other machines published.
//!
//! Components are sent as bytes instead of floats: a quarter of the size, for a similarity that
//! differs in the third decimal. Searching compares against every vector, which needs no index to
//! build and stays exact.

use super::client::DepotClient;
use super::data::{VECTORS, kind_of};
use super::directory::{cache_name, prune};
use super::mirror::{self, Remote};
use super::{Depot, MatchingRecords, hex};
use crate::vector::VectorIndex;
use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Mutex;
use tantivy::directory::OwnedBytes;

/// Document ids are handed out in order, so new records only change the last shard.
const SHARD_IDS: u64 = 8192;
/// How much of what others published to keep on disk: 1.3 million vectors of 384 dimensions.
pub(super) const MAX_CACHED_BYTES: u64 = 512 * 1024 * 1024;
/// Shards to download at a time. Each is an open file until it is complete.
const DOWNLOADS: usize = 32;
/// Shards to compare at a time. Those not on disk are in memory meanwhile.
const SCANS: usize = 8;
/// Enough of a shard to tell its model.
const HEADER_BYTES: u64 = 512;

#[derive(Serialize)]
struct Shard {
    model: Option<String>,
    dimensions: usize,
    ids: Vec<u64>,
    /// `dimensions` components for each id.
    components: Vec<i8>,
}

/// A [`Shard`] as it is read: a component is one byte either way, so they stay where they are.
#[derive(Deserialize)]
struct ShardView<'a> {
    #[serde(borrow)]
    _model: Option<&'a str>,
    dimensions: usize,
    ids: Vec<u64>,
    #[serde(borrow)]
    components: &'a [u8],
}

pub(super) fn note(directory: &Path) -> Result<Option<String>> {
    VectorIndex::snapshot_revision(directory)
}

/// The shards of the embeddings that `publish` accepts, by record number.
pub(super) fn shards(
    directory: &Path,
    publish: impl Fn(u64) -> bool,
) -> Result<Vec<(String, String)>> {
    let vectors = VectorIndex::open(directory)?;
    let mut shards: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for id in vectors.doc_ids().filter(|id| publish(*id)) {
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

pub(super) fn shard(
    vectors: &VectorIndex,
    shard: u64,
    publish: impl Fn(u64) -> bool,
) -> Result<Vec<u8>> {
    let mut ids: Vec<u64> = vectors
        .doc_ids()
        .filter(|id| id / SHARD_IDS == shard && publish(*id))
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

/// The published vectors that suit one embedding model.
pub struct PublishedVectors {
    pub model: Option<String>,
    pub dimensions: usize,
    client: DepotClient,
    shards: Vec<PublishedShard>,
}

struct PublishedShard {
    item: Remote,
    /// `None` if it has to be downloaded for each search.
    contents: Option<OwnedBytes>,
}

/// List the published vectors by model. Up to `max_cached` bytes of them are kept on disk.
///
/// Every search compares against all of them, so replacing one cached shard with another would
/// save no download and wear out the disk. What does not fit is never written at all.
pub(super) fn open(depot: &Depot, max_cached: u64) -> Result<Vec<PublishedVectors>> {
    let cache = depot.cache.join("vectors");
    let published = depot.snapshot.heads.iter().flat_map(|head| &head.data);
    let live: HashSet<String> = published
        .filter(|(name, _)| kind_of(name) == VECTORS)
        .map(|(_, span)| cache_name(&span.blob, span.offset, span.offset + span.bytes))
        .collect();
    let cached = prune(&cache, |name| live.contains(name));
    let mut used: u64 = cached.values().sum();
    let items = mirror::items(depot, |machine, _, kind| {
        depot.selected(machine) && kind == VECTORS
    })?;
    let (kept, streamed): (Vec<_>, Vec<_>) = items.into_iter().partition(|item| {
        let Some(span) = item.span() else {
            return true; // Already in memory.
        };
        let name = cache_name(&span.blob, span.offset, span.offset + span.bytes);
        if cached.contains_key(&name) {
            return true;
        }
        let fits = used + span.bytes <= max_cached;
        used += if fits { span.bytes } else { 0 };
        fits
    });

    let mut shards = Vec::new();
    let mut kept = kept.into_iter();
    loop {
        let batch: Vec<_> = kept.by_ref().take(DOWNLOADS).collect();
        if batch.is_empty() {
            break;
        }
        let contents = mirror::read_cached(depot, &cache, &batch)?;
        for (item, contents) in batch.into_iter().zip(contents) {
            let (model, dimensions) = header(&contents)?;
            let contents = Some(contents);
            shards.push((model, dimensions, PublishedShard { item, contents }));
        }
    }
    let headers = Mutex::new(Vec::new());
    let numbered: Vec<_> = streamed.iter().enumerate().collect();
    crate::index::in_parallel(DOWNLOADS, &numbered, |(at, item)| {
        let header = header(&item.read_start(&depot.client, HEADER_BYTES)?)?;
        let mut headers = headers.lock().unwrap_or_else(|error| error.into_inner());
        headers.push((*at, header));
        Ok(())
    })?;
    let mut headers = headers
        .into_inner()
        .unwrap_or_else(|error| error.into_inner());
    headers.sort_by_key(|(at, _)| *at);
    for (item, (_, (model, dimensions))) in streamed.into_iter().zip(headers) {
        let contents = None;
        shards.push((model, dimensions, PublishedShard { item, contents }));
    }

    let mut by_model: BTreeMap<(Option<String>, usize), PublishedVectors> = BTreeMap::new();
    for (model, dimensions, shard) in shards {
        by_model
            .entry((model.clone(), dimensions))
            .or_insert_with(|| PublishedVectors {
                model,
                dimensions,
                client: depot.client.clone(),
                shards: Vec::new(),
            })
            .shards
            .push(shard);
    }
    Ok(by_model.into_values().collect())
}

fn header(shard: &[u8]) -> Result<(Option<String>, usize)> {
    let (header, _) = postcard::take_from_bytes(shard).context("unreadable vectors")?;
    Ok(header)
}

impl PublishedVectors {
    /// The nearest of the `wanted` records as (cosine distance, machine, document id), nearest
    /// first. There are fewer than `limit` only if no more of them have vectors.
    pub fn nearest(
        &self,
        query: &[f32],
        limit: usize,
        wanted: &MatchingRecords,
    ) -> Result<Vec<(f32, &str, u64)>> {
        let found = Mutex::new(Vec::new());
        let shards: Vec<_> = self.shards.iter().enumerate().collect();
        crate::index::in_parallel(SCANS, &shards, |(at, shard)| {
            let Some(wanted) = wanted.get(&shard.item.machine) else {
                return Ok(());
            };
            let downloaded;
            let contents: &[u8] = match &shard.contents {
                Some(contents) => contents,
                None => {
                    downloaded = shard.item.read(&self.client)?;
                    &downloaded
                }
            };
            let near = nearest_in(contents, query, limit, |id| {
                wanted.binary_search(&id).is_ok()
            })?;
            let near = near.into_iter().map(|(distance, id)| (distance, *at, id));
            let mut found = found.lock().unwrap_or_else(|error| error.into_inner());
            found.extend(near);
            keep_nearest(&mut found, limit);
            Ok(())
        })?;
        let mut found = found
            .into_inner()
            .unwrap_or_else(|error| error.into_inner());
        found.sort_by(by_distance);
        Ok(found
            .into_iter()
            .map(|(distance, at, id)| (distance, self.shards[at].item.machine.as_str(), id))
            .collect())
    }
}

/// The `limit` nearest documents of one shard that are `wanted`, in no particular order.
fn nearest_in(
    shard: &[u8],
    query: &[f32],
    limit: usize,
    wanted: impl Fn(u64) -> bool,
) -> Result<Vec<(f32, u64)>> {
    let shard: ShardView = postcard::from_bytes(shard).context("unreadable vectors")?;
    if shard.ids.len().checked_mul(shard.dimensions) != Some(shard.components.len()) {
        bail!("vectors are incomplete");
    }
    if query.is_empty() || shard.dimensions != query.len() {
        return Ok(Vec::new());
    }
    let query_norm = query.iter().map(|value| value * value).sum::<f32>().sqrt();
    let vectors = shard.components.chunks_exact(shard.dimensions);
    let mut found: Vec<(f32, u64)> = shard
        .ids
        .iter()
        .zip(vectors)
        .filter(|(id, _)| wanted(**id))
        .map(|(id, vector)| {
            let (mut dot, mut square) = (0f32, 0f32);
            for (left, right) in query.iter().zip(vector) {
                let right = f32::from(*right as i8);
                dot += left * right;
                square += right * right;
            }
            let scale = query_norm * square.sqrt();
            let cosine = if scale > 0.0 { dot / scale } else { 0.0 };
            (1.0 - cosine, *id)
        })
        .collect();
    if found.len() > limit {
        found.select_nth_unstable_by(limit, |a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        found.truncate(limit);
    }
    Ok(found)
}

type Near = (f32, usize, u64);

fn by_distance(a: &Near, b: &Near) -> std::cmp::Ordering {
    a.0.total_cmp(&b.0).then((a.1, a.2).cmp(&(b.1, b.2)))
}

fn keep_nearest(found: &mut Vec<Near>, limit: usize) {
    if found.len() > limit {
        found.select_nth_unstable_by(limit, by_distance);
        found.truncate(limit);
    }
}

#[cfg(test)]
mod tests {
    use super::super::Shown;
    use super::super::testing::FakeDepot;
    use super::*;
    use memex_depot::Head;

    fn shards_of(vectors: &VectorIndex) -> Vec<(&'static str, Vec<u8>)> {
        [("vectors/0", 0), ("vectors/1", 1)]
            .map(|(name, number)| (name, shard(vectors, number, |_| true).unwrap()))
            .to_vec()
    }

    fn sorted_ids(vectors: &VectorIndex) -> Vec<u64> {
        let mut ids: Vec<_> = vectors.doc_ids().collect();
        ids.sort_unstable();
        ids
    }

    /// `count` vectors in shard `number`, which turn away from the first axis as ids grow.
    fn fan(number: u64, count: u64) -> Vec<u8> {
        let ids: Vec<u64> = (number * SHARD_IDS..).take(count as usize).collect();
        let components = ids.iter().flat_map(|id| {
            let mut vector = [0i8; DIMENSIONS];
            let angle = *id as f32 / (2 * SHARD_IDS) as f32;
            vector[0] = (127.0 * angle.cos()) as i8;
            vector[1] = (127.0 * angle.sin()) as i8;
            vector
        });
        let shard = Shard {
            model: Some("minilm".into()),
            dimensions: DIMENSIONS,
            components: components.collect(),
            ids,
        };
        postcard::to_stdvec(&shard).unwrap()
    }

    const DIMENSIONS: usize = 384;

    fn first_axis() -> Vec<f32> {
        let mut query = vec![0.0; DIMENSIONS];
        query[0] = 1.0;
        query
    }

    #[test]
    fn shards_are_downloaded_once_unless_they_do_not_fit() {
        let depot = FakeDepot::start();
        let root = tempfile::tempdir().unwrap();
        let cached = || -> u64 {
            let files = std::fs::read_dir(root.path().join("sync/cache/vectors")).unwrap();
            files
                .map(|file| file.unwrap().metadata().unwrap().len())
                .sum()
        };
        let [first, second] = [fan(0, 1000), fan(1, 900)];
        let (large, small) = (first.len() as u64, second.len() as u64);
        let data = [("vectors/0", first), ("vectors/1", second)];
        let head = depot.head("author", false, &data);
        let ids = (0..1000).chain(SHARD_IDS..SHARD_IDS + 900).collect();
        let wanted = MatchingRecords::from([("author".into(), ids)]);
        let search = |heads: &[Head], max_cached: u64| {
            let reader = depot.seen_by("reader", root.path(), &Shown::All, heads);
            let published = open(&reader, max_cached).unwrap();
            let found = published.iter().flat_map(|vectors| {
                let near = vectors.nearest(&first_axis(), 1500, &wanted).unwrap();
                near.into_iter().map(|(_, _, id)| id).collect::<Vec<_>>()
            });
            let found: Vec<u64> = found.collect();
            (found, depot.take_sent())
        };
        let heads = [head];
        // Only the first shard fits. The other one is read for its model, then compared.
        let (found, sent) = search(&heads, large);
        assert_eq!((found.len(), sent), (1500, large + HEADER_BYTES + small));
        let (again, sent) = search(&heads, large);
        assert_eq!((&again, sent), (&found, HEADER_BYTES + small));
        assert_eq!(cached(), large);
        // With room for both, each is downloaded once.
        let (again, sent) = search(&heads, MAX_CACHED_BYTES);
        assert_eq!((&again, sent), (&found, small));
        let (again, sent) = search(&heads, MAX_CACHED_BYTES);
        assert_eq!((&again, sent), (&found, 0));
        assert_eq!(cached(), large + small);
    }

    #[test]
    fn filters_apply_to_every_vector_of_the_right_machine() {
        let depot = FakeDepot::start();
        let root = tempfile::tempdir().unwrap();
        let heads = ["one", "two"]
            .map(|machine| depot.head(machine, false, &[("vectors/0", fan(0, 5000))]));
        let reader = depot.seen_by("reader", root.path(), &Shown::All, &heads);
        let published = open(&reader, MAX_CACHED_BYTES).unwrap();
        // The farthest two of one machine, though both machines use these numbers.
        let wanted = MatchingRecords::from([("two".into(), vec![4000, 4999, 6000])]);
        let found = published[0].nearest(&first_axis(), 10, &wanted).unwrap();
        let found: Vec<_> = found.iter().map(|(_, name, id)| (*name, *id)).collect();
        assert_eq!(found, [("two", 4000), ("two", 4999)]);
    }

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
        let listed = super::shards(root.path(), |_| true).unwrap();
        assert_eq!(listed.len(), 2);
        // An update keeps what is unchanged, and a rebuild that reuses the ids does not.
        let mut updated = VectorIndex::open(root.path()).unwrap();
        updated.add(SHARD_IDS + 200, &embedding(9)).unwrap();
        updated.save().unwrap();
        let after = super::shards(root.path(), |_| true).unwrap();
        assert_eq!(
            (after[0] == listed[0], after[1] == listed[1]),
            (true, false)
        );
        let mut rebuilt = VectorIndex::empty_replacement(root.path(), 32, Some("minilm")).unwrap();
        for id in vectors.doc_ids() {
            rebuilt.add(id, &embedding(id + 1)).unwrap();
        }
        rebuilt.save().unwrap();
        let after = super::shards(root.path(), |_| true).unwrap();
        assert!(after[0] != listed[0] && after[1] != listed[1]);

        let depot = FakeDepot::start();
        let head = depot.head("author", false, &shards_of(&vectors));
        let reader = tempfile::tempdir().unwrap();
        let depot = depot.seen_by("reader", reader.path(), &Shown::All, &[head]);
        let wanted = MatchingRecords::from([("author".into(), sorted_ids(&vectors))]);
        let published = open(&depot, MAX_CACHED_BYTES).unwrap();
        for query in [3, 77, SHARD_IDS + 5] {
            let exact = vectors.search(&embedding(query), 5).unwrap();
            let found = published[0].nearest(&embedding(query), 5, &wanted).unwrap();
            assert_eq!(found[0].2, query);
            for ((id, distance), (near, _, found)) in exact.iter().zip(&found) {
                assert_eq!(id, found);
                assert!((distance - near).abs() < 0.01, "{distance} {near}");
            }
        }
    }
}
