use super::reclaim_backoff::ReclaimRule;
use super::*;
use tantivy::{HasLen, SegmentComponent, SegmentMeta};

/// With at least four peers within a factor of two, a merge retires a tier
/// instead of repeatedly folding fresh appends into the previous output.
const MIN_BACKGROUND_PEERS: usize = 4;

/// Rewrite a segment on its own once this share of its documents is deleted, whatever its
/// size. A segment has to lose this share again before its next rewrite, so reclaiming one
/// document costs copying at most 7/3 live ones over time, the largest segment included.
const RECLAIM_DELETED_SHARE: f64 = 0.3;
/// Leave segments with less than this to gain to peer merges, which also drop deletions.
pub(crate) const MIN_RECLAIM_BYTES: u64 = 32 * 1024 * 1024;

/// The docstore footer is a `u32` version, a `u64` offset, a `u8` codec and 15 reserved bytes.
const STORE_FOOTER_BYTES: usize = 28;
const STORE_FOOTER_VERSION: [u8; 4] = 1u32.to_le_bytes();
const STORE_FOOTER_CODEC: usize = 12;
const ZSTD_CODEC: u8 = 4;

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

    pub(crate) fn needs_compaction(&self, rule: &ReclaimRule) -> Result<bool> {
        Ok(self.has_background_tier()? || self.reclaimable_segment(rule)?.is_some())
    }

    fn has_background_tier(&self) -> Result<bool> {
        let candidates = self.small_segments(COMPACTION_RETAINED_SEGMENTS)?;
        Ok(candidates.len() > SEARCH_REFRESH_COMPACTION_SMALL_SEGMENTS
            && self.compaction_peers(candidates)?.len() >= MIN_BACKGROUND_PEERS)
    }

    pub(super) fn segment_bytes(&self, segment: &SegmentMeta) -> Result<u64> {
        let mut bytes = 0u64;
        for path in segment.list_files() {
            match self.index.directory().open_read(&path) {
                Ok(file) => bytes += file.len() as u64,
                // Tantivy lists optional components even when absent.
                Err(OpenReadError::FileDoesNotExist(_)) => (),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(bytes)
    }

    /// The cheapest segment to rewrite among those with enough deletions. Neither the retained
    /// segments nor the peer rule applies: a mostly deleted segment keeps its full size, so it
    /// may never find peers.
    pub(super) fn reclaimable_segment(&self, rule: &ReclaimRule) -> Result<Option<SegmentId>> {
        let mut segments = self.index.searchable_segment_metas()?;
        segments.sort_by_key(SegmentMeta::num_docs);
        for segment in segments {
            let deleted = f64::from(segment.num_deleted_docs()) / f64::from(segment.max_doc());
            if !rule.waiting.contains(&segment.id())
                && deleted >= RECLAIM_DELETED_SHARE
                && self.segment_bytes(&segment)? as f64 * deleted >= rule.min_bytes as f64
            {
                return Ok(Some(segment.id()));
            }
        }
        Ok(None)
    }

    /// The segment to rewrite on its own, unless a tier is due. Tiers go first, so a large
    /// rewrite that keeps losing to concurrent deletions cannot hold up small merges.
    pub(crate) fn segment_to_reclaim(&self, rule: &ReclaimRule) -> Result<Option<SegmentId>> {
        if self.has_background_tier()? {
            return Ok(None);
        }
        self.reclaimable_segment(rule)
    }

    /// Segments whose documents are not zstd-compressed, smallest first.
    pub(crate) fn segments_to_recompress(&self) -> Result<Vec<SegmentId>> {
        let mut segments = self.index.searchable_segment_metas()?;
        segments.sort_by_key(SegmentMeta::num_docs);
        let mut outdated = Vec::new();
        for segment in segments {
            let path = segment.relative_path(SegmentComponent::Store);
            let store = self.index.directory().open_read(&path)?;
            anyhow::ensure!(
                store.len() >= STORE_FOOTER_BYTES,
                "truncated document store {}",
                path.display()
            );
            let footer = store.slice_from_end(STORE_FOOTER_BYTES).read_bytes()?;
            anyhow::ensure!(
                footer[..4] == STORE_FOOTER_VERSION,
                "unknown document store version in {}",
                path.display()
            );
            if footer[STORE_FOOTER_CODEC] != ZSTD_CODEC {
                outdated.push(segment.id());
            }
        }
        Ok(outdated)
    }

    /// Rewrite one segment with the current document-store settings. Tantivy copies stored
    /// documents, so this needs no transcript. Publishing it moves the index to those settings.
    pub(crate) fn recompress_segment(&mut self, segment: SegmentId) -> Result<()> {
        *self.index.settings_mut() = docstore_settings();
        self.merge_segments(&[segment])
    }

    /// A single tool result can outweigh thousands of prompts. Use the actual
    /// component sizes, not the document count, to find the densest size tier.
    fn compaction_peers(&self, candidates: Vec<SegmentMeta>) -> Result<Vec<SegmentId>> {
        let mut sizes = Vec::with_capacity(candidates.len());
        for segment in candidates {
            sizes.push((self.segment_bytes(&segment)?, segment.id()));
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
        self.merge_segments(&peers)?;
        Ok(peers.len())
    }

    pub(crate) fn merge_segments(&self, segments: &[SegmentId]) -> Result<()> {
        let mut writer: IndexWriter = self.index.writer_with_num_threads(1, 64_000_000)?;
        writer.set_merge_policy(Box::new(NoMergePolicy));
        writer.merge(segments).wait()?;
        writer.wait_merging_threads()?;
        Ok(())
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
        // Older binaries must refuse the index if that output uses newer settings.
        latest.index_settings = compacted.index_settings;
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
