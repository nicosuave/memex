use super::*;
use tantivy::{HasLen, SegmentMeta};

/// With at least four peers within a factor of two, a merge retires a tier
/// instead of repeatedly folding fresh appends into the previous output.
const MIN_BACKGROUND_PEERS: usize = 4;

impl SearchIndex {
    fn small_segments(&self, keep_largest: usize) -> Result<Vec<SegmentMeta>> {
        let mut segments = self.index.searchable_segment_metas()?;
        segments.sort_by_key(|segment| std::cmp::Reverse(segment.num_docs()));
        let total: u64 = segments.iter().map(|s| u64::from(s.num_docs())).sum();
        let ceiling = (total as f64 * COMPACTION_SMALL_SEGMENT_SHARE).ceil() as u64;
        Ok(segments
            .into_iter()
            .skip(keep_largest)
            .filter(|s| u64::from(s.num_docs()) < ceiling.max(1))
            .collect())
    }

    pub fn small_segment_count(&self, keep_largest: usize) -> Result<usize> {
        Ok(self.small_segments(keep_largest)?.len())
    }

    pub(crate) fn needs_compaction(&self) -> Result<bool> {
        let candidates = self.small_segments(COMPACTION_RETAINED_SEGMENTS)?;
        Ok(candidates.len() > SEARCH_REFRESH_COMPACTION_SMALL_SEGMENTS
            && self.compaction_peers(candidates)?.len() >= MIN_BACKGROUND_PEERS)
    }

    /// A single tool result can outweigh thousands of prompts. Use the actual
    /// component sizes, not the document count, to find the densest size tier.
    fn compaction_peers(&self, candidates: Vec<SegmentMeta>) -> Result<Vec<SegmentId>> {
        let mut sizes = Vec::with_capacity(candidates.len());
        for segment in candidates {
            let mut bytes = 0u64;
            for path in segment.list_files() {
                match self.index.directory().open_read(&path) {
                    Ok(file) => bytes += file.len() as u64,
                    // Tantivy lists optional components even when absent.
                    Err(OpenReadError::FileDoesNotExist(_)) => (),
                    Err(error) => return Err(error.into()),
                }
            }
            sizes.push((bytes, segment.id()));
        }
        sizes.sort_by_key(|&(bytes, _)| bytes);
        let mut best = 0..0;
        let mut start = 0;
        for end in 0..sizes.len() {
            while sizes[end].0 > sizes[start].0.saturating_mul(2) {
                start += 1;
            }
            if end + 1 - start > best.len() {
                best = start..end + 1;
            }
        }
        Ok(sizes[best].iter().map(|&(_, id)| id).collect())
    }

    /// Explicit compaction also permits a smaller group of peers.
    pub fn compact_small_segments(&self, keep_largest: usize) -> Result<usize> {
        let peers = self.compaction_peers(self.small_segments(keep_largest)?)?;
        if peers.len() < 2 {
            return Ok(0);
        }
        let mut writer: IndexWriter = self.index.writer_with_num_threads(1, 64_000_000)?;
        writer.set_merge_policy(Box::new(NoMergePolicy));
        writer.merge(&peers).wait()?;
        writer.wait_merging_threads()?;
        Ok(peers.len())
    }

    /// Called with the ingest lease held after a detached merge. Keep all
    /// concurrent commits if the merge inputs still have exactly the same
    /// live documents. In particular, never resurrect a concurrent deletion.
    pub(crate) fn publish_compaction(&self, base: &Self) -> Result<bool> {
        let pending = self
            .pending_generation
            .as_ref()
            .context("missing compaction staging")?;
        let current = Self::open_existing(&pending.index_root)?;
        if current.snapshot_version() != base.snapshot_version()
            && !self.rebase_compaction(base, &current, pending)?
        {
            return Ok(false);
        }
        self.publish_generation()?;
        Ok(true)
    }

    fn rebase_compaction(
        &self,
        base: &Self,
        current: &Self,
        pending: &PendingGeneration,
    ) -> Result<bool> {
        let original = base.index.load_metas()?;
        let compacted = self.index.load_metas()?;
        let mut latest = current.index.load_metas()?;
        if original.schema != latest.schema
            || original.index_settings != latest.index_settings
            || latest.opstamp < original.opstamp
        {
            return Ok(false);
        }

        let old_ids: HashSet<_> = original.segments.iter().map(SegmentMeta::id).collect();
        let kept: HashSet<_> = compacted.segments.iter().map(SegmentMeta::id).collect();
        let inputs: Vec<_> = original
            .segments
            .iter()
            .filter(|s| !kept.contains(&s.id()))
            .collect();
        for input in &inputs {
            if !latest.segments.iter().any(|s| {
                s.id() == input.id()
                    && s.max_doc() == input.max_doc()
                    && s.delete_opstamp() == input.delete_opstamp()
                    && s.num_deleted_docs() == input.num_deleted_docs()
            }) {
                return Ok(false);
            }
        }

        // Use the latest payload, opstamp and all unmerged segments (including
        // newer delete files). Only the merge output lives in our staging dir.
        latest
            .segments
            .retain(|s| !old_ids.contains(&s.id()) || kept.contains(&s.id()));
        latest.segments.extend(
            compacted
                .segments
                .into_iter()
                .filter(|s| !old_ids.contains(&s.id())),
        );
        let path = pending
            .index_root
            .join(GENERATIONS_DIR)
            .join(current.snapshot_version());
        if !pending.directory.inherit_compaction_files(&path, &inputs)? {
            return Ok(false);
        }
        let dir = &pending.directory;
        let mut managed = HashSet::new();
        for file in latest.segments.iter().flat_map(SegmentMeta::list_files) {
            if dir.exists(&file)? {
                managed.insert(file);
            }
        }
        dir.atomic_write(Path::new(".managed.json"), &serde_json::to_vec(&managed)?)?;
        dir.atomic_write(Path::new("meta.json"), &serde_json::to_vec(&latest)?)?;
        Ok(true)
    }
}
