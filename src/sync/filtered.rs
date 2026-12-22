//! What to publish of an index when some of its sessions are held back.
//!
//! Marking records as deleted would leave their text in the files. A segment that has some to hold
//! back is therefore written again without them, once, and that copy is published in its place.
//! Records deleted later are only marked in the copy, as in the original. Records that may be
//! published after all go to a second copy, so the first need not be written and uploaded again.

use super::SyncTarget;
use super::data::Selected;
use super::data::{compress, decompress};
use super::exclude::{self, JudgedSegment, Rules, Selection};
use crate::config::Paths;
use crate::index::{HotRanges, PublishedFiles, RewrittenSegment, deletion_list};
use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;

/// Copying more records than this takes long enough to say so.
const MANY_RECORDS: usize = 200_000;
/// The copy's files, until the depot has them.
const COPY: &str = "copy";
/// The second copy of a segment, below the first.
const LATER: &str = "later";
const VERSION: &str = "version";
const CLEARED: &str = "cleared";

/// Reads part of a file by name.
type ReadFile<'a> = Arc<dyn Fn(&str, Range<u64>) -> Result<Vec<u8>> + Send + Sync + 'a>;

/// The index as it will be published.
pub(super) struct Contents<'a> {
    /// Tantivy's `meta.json`.
    pub meta: serde_json::Value,
    pub segments: usize,
    pub files: Vec<(String, u64)>,
    pub hot: HotRanges,
    pub read: ReadFile<'a>,
}

impl<'a> Contents<'a> {
    pub fn whole(published: &'a PublishedFiles) -> Self {
        Self {
            meta: published.meta.clone(),
            segments: published.segments,
            files: published.files.clone(),
            hot: published.hot.clone(),
            read: Arc::new(|name, range| published.read(name, range)),
        }
    }
}

/// What was last published of one segment. Losing it costs a rewrite, never correctness.
#[derive(Serialize, Deserialize)]
struct Version {
    /// The settings that all its records were fine under.
    rules: String,
    /// Which of the segment's records it contains.
    records: Vec<bool>,
    /// `None` if that is all of them or none, which takes no copy.
    copy: Option<RewrittenSegment>,
}

impl Version {
    /// Whether it has no record that it must not have.
    fn is_fine(&self, judged: &JudgedSegment, rules: &str) -> bool {
        let verdict = &judged.verdict;
        self.records.len() == judged.segment.len()
            && self.records.iter().enumerate().all(|(record, contained)| {
                // Under other settings, nobody can tell any more whether one that is gone would
                // still be fine.
                !contained
                    || verdict.publish[record]
                    || (verdict.gone[record] && self.rules == rules)
            })
    }

    fn count(&self) -> usize {
        self.records.iter().filter(|contained| **contained).count()
    }
}

/// What the newest head was published under.
#[derive(PartialEq, Serialize, Deserialize)]
struct Cleared {
    depot: String,
    machine: String,
    rules: String,
    sessions: BTreeSet<String>,
}

impl Cleared {
    fn now(target: &SyncTarget, selection: &Selection) -> Self {
        let sessions = selection.rows.iter().map(|row| &row.session_id);
        Self {
            depot: target.url.clone(),
            machine: target.machine.clone(),
            rules: selection.rules.digest.clone(),
            sessions: sessions
                .filter(|id| selection.publishes(id))
                .cloned()
                .collect(),
        }
    }
}

struct Part {
    judged: Rc<JudgedSegment>,
    directory: PathBuf,
    version: Version,
}

pub(super) struct Filtered<'a> {
    pub selected: Rc<Selected>,
    published: &'a PublishedFiles,
    directory: PathBuf,
    parts: Vec<Part>,
}

/// Where the state of each segment is kept.
pub(super) fn directory_in(sync: &Path) -> PathBuf {
    sync.join("filtered")
}

/// Forget everything, because nothing is held back any more.
pub(super) fn remove(sync: &Path) -> Result<()> {
    remove_if_present(&directory_in(sync))
}

fn remove_if_present(directory: &Path) -> Result<()> {
    match fs::remove_dir_all(directory) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            Err(error).with_context(|| format!("remove {}", directory.display()))
        }
        _ => Ok(()),
    }
}

impl<'a> Filtered<'a> {
    /// Decide what to publish of each segment, and write the copies that takes.
    pub fn open(
        paths: &Paths,
        rules: Rules,
        published: &'a PublishedFiles,
        sync: &Path,
    ) -> Result<Self> {
        let directory = directory_in(sync);
        let (sessions, judged) = exclude::judge(paths, rules, published, &directory)?;
        let selected = Rc::new(Selected::new(sessions, published, &judged)?);
        let mut filtered = Self {
            selected: selected.clone(),
            published,
            directory,
            parts: Vec::new(),
        };
        let selection = &selected.sessions;
        // Free the space of segments that are gone before taking more.
        let current = judged
            .iter()
            .map(|judged| judged.segment.id().uuid_string());
        filtered.forget_all_but(&current.collect())?;
        for judged in judged {
            let directory = filtered.directory.join(judged.segment.id().uuid_string());
            let rules = &selection.rules.digest;
            let judged = Rc::new(judged);
            // What may be published and is in none of these copies yet.
            let mut missing = judged.verdict.publish.clone();
            for (record, missing) in missing.iter_mut().enumerate() {
                *missing &= !judged.segment.is_deleted(record);
            }
            let first = known_version(&directory, &judged, rules)?.filter(|first| {
                let left = missing.iter().zip(&first.records);
                let left = left.filter(|(missing, contained)| **missing && !**contained);
                // Many small records are better off in one copy again.
                left.count() <= first.count() / 2
            });
            let first = match first {
                Some(first) => first,
                None => write_version(&judged, &judged.verdict.publish, &directory, selection)?,
            };
            for (missing, contained) in missing.iter_mut().zip(&first.records) {
                *missing &= !contained;
            }
            let later = directory.join(LATER);
            let second = known_version(&later, &judged, rules)?.filter(|second| {
                let mut both = second.records.iter().zip(&first.records);
                let mut left = missing.iter().zip(&second.records);
                !both.any(|(second, first)| *second && *first)
                    && left.all(|(missing, contained)| !missing || *contained)
            });
            let second = match second {
                Some(second) => Some(second),
                None if missing.contains(&true) => {
                    Some(write_version(&judged, &missing, &later, selection)?)
                }
                None => {
                    remove_if_present(&later)?;
                    None
                }
            };
            let versions = [
                Some((directory, first)),
                second.map(|second| (later, second)),
            ];
            for (directory, version) in versions.into_iter().flatten() {
                filtered.parts.push(Part {
                    judged: judged.clone(),
                    directory,
                    version,
                });
            }
        }
        Ok(filtered)
    }

    pub fn contents(&self) -> Result<Contents<'a>> {
        let published = self.published;
        let mut contents = Contents {
            segments: 0,
            files: Vec::new(),
            hot: HotRanges::new(),
            ..Contents::whole(published)
        };
        let originals = published.meta["segments"].as_array();
        let mut entries = Vec::new();
        let mut on_disk: HashMap<String, PathBuf> = HashMap::new();
        let mut in_memory: HashMap<String, Vec<u8>> = HashMap::new();
        for Part {
            judged,
            directory,
            version,
        } in &self.parts
        {
            let id = judged.segment.id();
            let name = id.uuid_string();
            let id = serde_json::to_value(id)?;
            let original = originals
                .into_iter()
                .flatten()
                .find(|entry| entry["segment_id"] == id)
                .with_context(|| format!("segment {name} is not listed"))?;
            let Some(copy) = &version.copy else {
                if version.records.contains(&true) {
                    entries.push(original.clone());
                    for (file, bytes) in &published.files {
                        if file.split('.').next() == Some(&name) {
                            contents.files.push((file.clone(), *bytes));
                            if let Some(hot) = published.hot.get(file) {
                                contents.hot.insert(file.clone(), hot.clone());
                            }
                        }
                    }
                }
                continue;
            };
            let records = version.records.iter().enumerate();
            let alive: Vec<bool> = records
                .filter(|(_, contained)| **contained)
                .map(|(record, _)| !judged.segment.is_deleted(record))
                .collect();
            let deleted = alive.iter().filter(|alive| !**alive).count();
            if deleted == alive.len() {
                continue;
            }
            for (file, bytes) in &copy.files {
                contents.files.push((file.clone(), *bytes));
                on_disk.insert(file.clone(), directory.join(COPY).join(file));
            }
            contents.hot.extend(copy.hot.clone());
            let mut deletes = serde_json::Value::Null;
            if deleted > 0 {
                let opstamp = original["deletes"]["opstamp"].as_u64().unwrap_or(0);
                let file = format!("{}.{opstamp}.del", copy.id.uuid_string());
                let list = deletion_list(&file, &alive)?;
                let bytes = list.len() as u64;
                contents.files.push((file.clone(), bytes));
                contents.hot.insert(file.clone(), vec![(0, bytes)]);
                in_memory.insert(file, list);
                deletes = serde_json::json!({ "num_deleted_docs": deleted, "opstamp": opstamp });
            }
            entries.push(serde_json::json!({
                "segment_id": copy.id,
                "max_doc": alive.len(),
                "deletes": deletes,
            }));
        }
        contents.segments = entries.len();
        contents.files.sort();
        contents.meta["segments"] = entries.into();
        contents.read = Arc::new(move |name, range| {
            if let Some(list) = in_memory.get(name) {
                return Ok(list[range.start as usize..range.end as usize].to_vec());
            }
            let Some(path) = on_disk.get(name) else {
                return published.read(name, range);
            };
            let read = || {
                let mut file = fs::File::open(path)?;
                file.seek(SeekFrom::Start(range.start))?;
                let mut bytes = vec![0; (range.end - range.start) as usize];
                file.read_exact(&mut bytes)?;
                Ok(bytes)
            };
            read().map_err(|error: std::io::Error| {
                anyhow::Error::from(error).context(format!("read {}", path.display()))
            })
        });
        Ok(contents)
    }

    /// Write the copies again that have to be uploaded but are no longer here. Returns whether
    /// there were any. They have new names then.
    pub fn restore(&mut self, in_depot: impl Fn(&str) -> bool) -> Result<bool> {
        let mut restored = false;
        for part in &mut self.parts {
            let Some(copy) = &part.version.copy else {
                continue;
            };
            let in_depot = |(file, _): &(String, u64)| in_depot(file);
            if copy.files.iter().all(in_depot) || is_complete(copy, &part.directory) {
                continue;
            }
            // Its records were all deleted, so it is not published.
            let mut records = part.version.records.iter().enumerate();
            if records.all(|(record, kept)| !*kept || part.judged.segment.is_deleted(record)) {
                continue;
            }
            let records = part.version.records.clone();
            part.version = write_version(
                &part.judged,
                &records,
                &part.directory,
                &self.selected.sessions,
            )?;
            let copy = part.version.copy.as_ref();
            if copy.is_some_and(|copy| !is_complete(copy, &part.directory)) {
                bail!("the copy in {} is incomplete", part.directory.display());
            }
            restored = true;
        }
        Ok(restored)
    }

    /// Whether all that was published before may still be, in particular the leftovers in blobs
    /// of which only a part is in use: files share blobs, and nobody lists the unused ones.
    pub fn leftovers_are_fine(&self, target: &SyncTarget) -> bool {
        let selection = &self.selected.sessions;
        let now = Cleared::now(target, selection);
        load(&self.directory.join(CLEARED)).is_some_and(|before: Cleared| {
            // Under other settings, nobody can tell any more whether one that is gone is fine.
            let same_rules = before.rules == now.rules;
            let stays =
                |id: &String| selection.publishes(id) || (same_rules && selection.is_gone(id));
            (before.depot, before.machine) == (now.depot, now.machine)
                && before.sessions.iter().all(stays)
        })
    }

    /// The depot has everything now. Keep only what the next push needs to know.
    pub fn uploaded(&self, target: &SyncTarget) -> Result<()> {
        for part in &self.parts {
            remove_if_present(&part.directory.join(COPY))?;
        }
        let path = self.directory.join(CLEARED);
        let now = Cleared::now(target, &self.selected.sessions);
        if load(&path).is_none_or(|before: Cleared| before != now) {
            save(&path, &now)?;
        }
        Ok(())
    }

    fn forget_all_but(&self, segments: &HashSet<String>) -> Result<()> {
        let entries = match fs::read_dir(&self.directory) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            entries => entries?,
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            if name != CLEARED && !segments.contains(name.to_string_lossy().as_ref()) {
                remove_if_present(&entry.path())?;
            }
        }
        Ok(())
    }
}

/// Whether all files of the copy are here.
fn is_complete(copy: &RewrittenSegment, directory: &Path) -> bool {
    copy.files.iter().all(|(file, bytes)| {
        let found = fs::metadata(directory.join(COPY).join(file));
        found.is_ok_and(|found| found.len() == *bytes)
    })
}

/// What is known of an earlier copy in `directory`, if all its records may still be published.
fn known_version(directory: &Path, judged: &JudgedSegment, rules: &str) -> Result<Option<Version>> {
    let path = directory.join(VERSION);
    let known: Option<Version> = load(&path);
    let Some(mut known) = known.filter(|known| known.is_fine(judged, rules)) else {
        return Ok(None);
    };
    if known.rules != rules {
        known.rules = rules.into();
        save(&path, &known)?;
    }
    Ok(Some(known))
}

/// Write a copy with those of `records` that are not deleted.
fn write_version(
    judged: &JudgedSegment,
    records: &[bool],
    directory: &Path,
    selection: &Selection,
) -> Result<Version> {
    let segment = &judged.segment;
    let copy = directory.join(COPY);
    remove_if_present(&copy)?;
    let mut version = Version {
        rules: selection.rules.digest.clone(),
        records: records.to_vec(),
        copy: None,
    };
    if version.records.contains(&false) {
        for (record, keep) in version.records.iter_mut().enumerate() {
            *keep &= !segment.is_deleted(record);
        }
        if version.records.contains(&true) {
            let count = version.count();
            if count > MANY_RECORDS {
                eprintln!("sync: copying {count} records, without those held back");
            }
            fs::create_dir_all(&copy)?;
            let (rewritten, written) = segment.rewrite(&version.records, &copy)?;
            let mut leaked = None;
            written.each_session(|id, _| {
                if !selection.publishes(id) {
                    leaked = Some(id.to_string());
                }
            })?;
            if let Some(id) = leaked {
                bail!("the copy to publish still contains session {id}, which is held back");
            }
            version.copy = Some(rewritten);
        }
    }
    save(&directory.join(VERSION), &version)?;
    Ok(version)
}

/// Read what [`save`] wrote. `None` if there is nothing usable.
pub(super) fn load<T: DeserializeOwned>(path: &Path) -> Option<T> {
    let bytes = decompress(&fs::read(path).ok()?).ok()?;
    postcard::from_bytes(&bytes).ok()
}

/// The file is complete whenever it exists.
pub(super) fn save<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let directory = path.parent().context("no directory to save in")?;
    fs::create_dir_all(directory)?;
    let mut file = tempfile::NamedTempFile::new_in(directory)?;
    file.write_all(&compress(&postcard::to_stdvec(value)?)?)?;
    file.as_file().sync_data()?;
    file.persist(path)?;
    Ok(())
}
