//! What a searcher sees: live heads, plus folded records whose machine has no live head.

use super::directory::{Contents, Placed};
use crate::index::deletion_list;
use anyhow::Result;
use memex_depot::{Blob, FOLDS, FileSpan, Fold, Head, Origin, Snapshot};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Machines whose indexes fit together. They open as one index, so that their scores use the
/// same term statistics.
#[derive(Default)]
pub(super) struct Layout {
    pub contents: Contents,
    /// By segment, in document order: where each origin's records end, and whose they are.
    pub owners: BTreeMap<String, Vec<(u32, Origin)>>,
}

/// Folded records count until their machine publishes again or is removed.
pub(super) fn is_current(snapshot: &Snapshot, origin: &Origin) -> bool {
    let live = snapshot
        .heads
        .iter()
        .any(|head| head.machine == origin.machine);
    let removed = snapshot.removed.get(&origin.machine);
    !live && removed.is_none_or(|at| *at < origin.committed_at_ms)
}

pub(super) fn origin_of(head: &Head) -> Origin {
    Origin {
        machine: head.machine.clone(),
        generation: head.generation,
        committed_at_ms: head.committed_at_ms,
        trusted: head.trusted,
        docs: 0,
    }
}

/// Indexes with the same key can be read and merged as one. Each segment says how its stored
/// records are compressed, so machines may differ in that.
pub(super) fn layout_key(meta: &serde_json::Value) -> String {
    serde_json::json!([meta["index_settings"]["sort_by_field"], meta["schema"]]).to_string()
}

fn uses_zstd(meta: &serde_json::Value) -> bool {
    meta["index_settings"]["docstore_compression"]
        .as_str()
        .is_some_and(|codec| codec.starts_with("zstd"))
}

fn segments(meta: &serde_json::Value) -> impl Iterator<Item = &serde_json::Value> {
    meta["segments"].as_array().into_iter().flatten()
}

/// Tantivy names a segment's files after its id without dashes.
pub(super) fn segment_name(segment: &serde_json::Value) -> String {
    segment["segment_id"]
        .as_str()
        .unwrap_or_default()
        .replace('-', "")
}

fn documents(segment: &serde_json::Value) -> u32 {
    segment["max_doc"].as_u64().unwrap_or(0) as u32
}

/// Combine `heads` with the parts of `folds` that `visible` accepts.
pub(super) fn layouts<'a>(
    heads: impl IntoIterator<Item = &'a Head>,
    folds: impl IntoIterator<Item = &'a Fold>,
    fold_blobs: &BTreeMap<String, Blob>,
    visible: impl Fn(&Origin) -> bool,
) -> Result<BTreeMap<String, Layout>> {
    let mut layouts: BTreeMap<String, Layout> = BTreeMap::new();
    for head in heads {
        if head.files.is_empty() {
            continue;
        }
        let layout = layouts.entry(layout_key(&head.meta)).or_default();
        layout.contents.meta_from(&head.meta);
        let machine: Arc<str> = head.machine.as_str().into();
        for segment in segments(&head.meta) {
            let owner = (documents(segment), origin_of(head));
            layout.owners.insert(segment_name(segment), vec![owner]);
            layout.contents.segments.push(segment.clone());
        }
        for (name, span) in &head.files {
            layout.contents.place(name, &machine, span, &head.blobs);
        }
    }
    let machine: Arc<str> = FOLDS.into();
    for fold in folds {
        if fold.files.is_empty() || !fold.origins.iter().any(&visible) {
            continue;
        }
        let layout = layouts.entry(layout_key(&fold.meta)).or_default();
        layout.contents.meta_from(&fold.meta);
        for (name, span) in &fold.files {
            layout.contents.place(name, &machine, span, fold_blobs);
        }
        // A fold is freshly merged: one segment, nothing deleted.
        for segment in segments(&fold.meta) {
            let mut end = 0;
            let owners: Vec<(u32, Origin)> = fold
                .origins
                .iter()
                .map(|origin| {
                    end += origin.docs as u32;
                    (end, origin.clone())
                })
                .collect();
            let mut segment = segment.clone();
            if !owners.iter().all(|(_, origin)| visible(origin)) {
                // Hide the rest the way Tantivy hides deleted records.
                let mut alive = Vec::with_capacity(documents(&segment) as usize);
                for (end, origin) in &owners {
                    alive.resize(*end as usize, visible(origin));
                }
                let hidden = alive.iter().filter(|alive| !**alive).count();
                let name = format!("{}.1.del", segment_name(&segment));
                let list = deletion_list(&name, &alive)?;
                layout.contents.synthetic.insert(name, list);
                segment["deletes"] = serde_json::json!({
                    "num_deleted_docs": hidden,
                    "opstamp": 1,
                });
            }
            layout.owners.insert(segment_name(&segment), owners);
            layout.contents.segments.push(segment);
        }
    }
    Ok(layouts)
}

impl Contents {
    /// A merge compresses with the codec named here, so zstd wins where machines differ.
    fn meta_from(&mut self, meta: &serde_json::Value) {
        if self.meta.is_null() || (uses_zstd(meta) && !uses_zstd(&self.meta)) {
            self.meta = meta.clone();
        }
    }

    fn place(
        &mut self,
        name: &str,
        machine: &Arc<str>,
        span: &FileSpan,
        blobs: &BTreeMap<String, Blob>,
    ) {
        let placed = Placed {
            machine: machine.clone(),
            span: span.clone(),
            blob_bytes: blobs.get(&span.blob).map_or(0, |blob| blob.bytes),
        };
        self.files.push((name.to_string(), placed));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zstd_wins_where_machines_compress_differently() {
        let span = FileSpan {
            blob: "blob".into(),
            offset: 0,
            bytes: 1,
            hot: Vec::new(),
            digest: None,
        };
        let head = |machine: &str, codec: &str| Head {
            machine: machine.into(),
            meta: serde_json::json!({
                "index_settings": {"docstore_compression": codec, "docstore_blocksize": 16384},
                "schema": [],
                "segments": [],
            }),
            files: [("a.store".to_string(), span.clone())].into(),
            ..Head::default()
        };
        for codecs in [["lz4", "zstd"], ["zstd", "lz4"]] {
            let heads = [head("a", codecs[0]), head("b", codecs[1])];
            let layouts = layouts(&heads, [], &BTreeMap::new(), |_| true).unwrap();
            assert_eq!(layouts.len(), 1);
            let layout = layouts.values().next().unwrap();
            assert_eq!(
                layout.contents.meta["index_settings"]["docstore_compression"],
                "zstd"
            );
        }
    }
}
