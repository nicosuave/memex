//! Read single segments of a published index, and write them again without some of their records.

use super::*;
use tantivy::directory::OwnedBytes;
use tantivy::fastfield::AliveBitSet;
use tantivy::indexer::merge_filtered_segments;
use tantivy::{DocSet, Segment, TERMINATED};

pub(crate) struct PublishedSegment {
    segment: Segment,
    reader: SegmentReader,
    fields: IndexFields,
}

/// What one record says about its session.
pub(crate) struct StoredTexts<'a> {
    pub source: Option<&'a str>,
    pub session_id: Option<&'a str>,
    pub parent_session_id: Option<&'a str>,
    pub project: Option<&'a str>,
    pub source_path: Option<&'a str>,
}

/// A segment written by [`PublishedSegment::rewrite`].
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct RewrittenSegment {
    pub id: SegmentId,
    pub files: Vec<(String, u64)>,
    pub hot: published::HotRanges,
}

impl PublishedFiles {
    pub(crate) fn open_segments(&self) -> Result<Vec<PublishedSegment>> {
        open_segments(&self.index)
    }
}

fn open_segments(index: &Index) -> Result<Vec<PublishedSegment>> {
    let schema = index.schema();
    let fields = load_fields(schema.clone())?;
    let segments = index.searchable_segments()?.into_iter();
    segments
        .map(|segment| {
            Ok(PublishedSegment {
                reader: SegmentReader::open(&segment)?,
                segment,
                fields: fields.clone(),
            })
        })
        .collect()
}

impl PublishedSegment {
    pub fn id(&self) -> SegmentId {
        self.segment.id()
    }

    /// Including deleted records, which are still in the files.
    pub fn len(&self) -> usize {
        self.reader.max_doc() as usize
    }

    pub fn is_deleted(&self, record: usize) -> bool {
        self.reader.is_deleted(record as DocId)
    }

    /// Visit all records, deleted ones too.
    pub fn read_all(&self, mut visit: impl FnMut(StoredTexts)) -> Result<()> {
        let store = self.reader.get_store_reader(1)?;
        let mut count = 0;
        for document in store.iter::<TantivyDocument>(None) {
            let document = document?;
            count += 1;
            let text = |field| document.get_first(field).and_then(|value| value.as_str());
            visit(StoredTexts {
                source: self.fields.source.and_then(text),
                session_id: text(self.fields.session_id),
                parent_session_id: text(self.fields.parent_session_id),
                project: text(self.fields.project),
                source_path: text(self.fields.source_path),
            });
        }
        if count != self.len() {
            bail!("segment {} is missing stored records", self.id());
        }
        Ok(())
    }

    /// Visit each session with the positions of its records, deleted ones too. Records without a
    /// session are not visited.
    pub fn each_session(&self, mut visit: impl FnMut(&str, &[u32])) -> Result<()> {
        let index = self.reader.inverted_index(self.fields.session_id)?;
        let mut sessions = index.terms().stream()?;
        let mut records = Vec::new();
        while sessions.advance() {
            let id = std::str::from_utf8(sessions.key())?;
            let mut postings =
                index.read_postings_from_terminfo(sessions.value(), IndexRecordOption::Basic)?;
            records.clear();
            while postings.doc() != TERMINATED {
                records.push(postings.doc());
                postings.advance();
            }
            visit(id, &records);
        }
        Ok(())
    }

    /// The number of the record at each position.
    pub fn doc_ids(&self) -> Result<impl Iterator<Item = Option<u64>>> {
        let numbers = self.reader.fast_fields().u64("doc_id")?;
        Ok((0..self.reader.max_doc()).map(move |record| numbers.first(record)))
    }

    /// Write the records for which `keep` is true, in order, to a new segment in the empty
    /// `directory`. Nothing of the others is left, not even in the dictionaries.
    pub fn rewrite(
        &self,
        keep: &[bool],
        directory: &Path,
    ) -> Result<(RewrittenSegment, PublishedSegment)> {
        let settings = docstore_settings();
        if self.segment.index().settings().sort_by_field != settings.sort_by_field {
            bail!("cannot leave records out of a sorted index");
        }
        let keep_list = AliveBitSet::open(OwnedBytes::new(remote::bit_list(keep)));
        let index = merge_filtered_segments(
            std::slice::from_ref(&self.segment),
            settings,
            vec![Some(keep_list)],
            MmapDirectory::open(directory)?,
        )?;
        let written = open_segments(&index)?
            .pop()
            .context("the rewritten segment is missing")?;
        let kept = self.doc_ids()?.zip(keep).filter(|(_, keep)| **keep);
        if !kept.map(|(number, _)| number).eq(written.doc_ids()?) {
            bail!("rewriting segment {} mixed up its records", self.id());
        }
        // The index's own directory would leave out the footers that Tantivy adds to files.
        let files = published::file_sizes(&index, &MmapDirectory::open(directory)?)?;
        let hot = hot_ranges_in(directory, &files)?;
        let id = written.id();
        Ok((RewrittenSegment { id, files, hot }, written))
    }
}
