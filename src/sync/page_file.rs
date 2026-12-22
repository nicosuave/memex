//! Pages kept on disk between searches.
//!
//! Two files that never move or get rewritten as a whole: `pages` has a place of fixed size for
//! each page, and `entries` says what is in each place. A new page takes a free place, or that of
//! the page that was not used for the longest time. An entry has a checksum over its page, so a
//! crash, a damaged file, or another process replacing a page while it is read only means that
//! the page is fetched again. Writers take turns, and readers wait for nobody.

use super::directory::{read_at, write_at};
use super::pages::{PAGE_BYTES, Page, extent};
use memex_depot::Head;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// 512 MB of pages.
pub(super) const MAX_PAGES: usize = (512 * 1024 * 1024 / PAGE_BYTES) as usize;
/// How exactly to remember when a page was used. More would write to disk on every search.
const USE_RESOLUTION: Duration = Duration::from_secs(60 * 60);
const ENTRY_BYTES: usize = 48;

type Id = [u8; 16];

#[derive(Clone, Copy, Default)]
struct Entry {
    blob: Id,
    number: u64,
    /// In seconds since 1970. Zero if the place is free.
    used_at: u64,
    checksum: Id,
}

impl Entry {
    fn from_bytes(bytes: &[u8; ENTRY_BYTES]) -> Self {
        let number = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let id = |at: usize| bytes[at..at + 16].try_into().unwrap();
        Self {
            blob: id(0),
            number: number(16),
            used_at: number(24),
            checksum: id(32),
        }
    }

    fn to_bytes(self) -> Vec<u8> {
        [
            &self.blob[..],
            &self.number.to_le_bytes(),
            &self.used_at.to_le_bytes(),
            &self.checksum,
        ]
        .concat()
    }
}

fn digest(parts: &[&[u8]]) -> Id {
    let mut hash = Sha256::new();
    parts.iter().for_each(|part| hash.update(part));
    hash.finalize()[..16].try_into().unwrap()
}

fn checksum(blob: &Id, number: u64, bytes: &[u8]) -> Id {
    digest(&[blob, &number.to_le_bytes(), bytes])
}

fn key((blob, number): &Page) -> (Id, u64) {
    (digest(&[blob.name.as_bytes()]), *number)
}

pub(super) struct PageFile {
    directory: PathBuf,
    capacity: usize,
    pages: Option<File>,
    /// Where each page was when this was opened.
    places: HashMap<(Id, u64), (usize, Entry)>,
}

impl PageFile {
    /// Drops pages of blobs that none of `heads` publishes any more.
    pub fn open(directory: &Path, capacity: usize, heads: &[Head]) -> Self {
        let mut file = Self {
            directory: directory.to_path_buf(),
            capacity,
            pages: File::open(directory.join("pages")).ok(),
            places: HashMap::new(),
        };
        let live: HashSet<Id> = heads
            .iter()
            .flat_map(|head| head.blobs.keys())
            .map(|blob| digest(&[blob.as_bytes()]))
            .collect();
        let dead = |entry: &Entry| entry.used_at > 0 && !live.contains(&entry.blob);
        let mut entries = file.entries();
        if entries.iter().any(dead) {
            // Failing that, the next process tries again.
            let _ = file.remove(dead);
            entries = file.entries();
        }
        file.places = entries
            .into_iter()
            .enumerate()
            .filter(|(_, entry)| entry.used_at > 0 && !dead(entry))
            .map(|(place, entry)| ((entry.blob, entry.number), (place, entry)))
            .collect();
        file
    }

    fn entries(&self) -> Vec<Entry> {
        let bytes = std::fs::read(self.directory.join("entries")).unwrap_or_default();
        bytes
            .as_chunks()
            .0
            .iter()
            .take(self.capacity)
            .map(Entry::from_bytes)
            .collect()
    }

    pub fn contains(&self, page: &Page) -> bool {
        self.places.contains_key(&key(page))
    }

    pub fn read(&self, page: &Page) -> Option<Arc<[u8]>> {
        let (place, entry) = self.places.get(&key(page))?;
        read_place(self.pages.as_ref()?, *place, entry, page)
    }

    /// Wait for other writers. Released when the file is dropped, however this process ends.
    fn take_turn(&self) -> io::Result<File> {
        std::fs::create_dir_all(&self.directory)?;
        let file = self.writable("lock")?;
        file.lock()?;
        Ok(file)
    }

    fn writable(&self, name: &str) -> io::Result<File> {
        let mut options = File::options();
        options.create(true).truncate(false).read(true).write(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options.open(self.directory.join(name))
    }

    /// Free the places of pages that are `dead`, and the disk space after the last other one.
    fn remove(&self, dead: impl Fn(&Entry) -> bool) -> io::Result<()> {
        let _turn = self.take_turn()?;
        let file = self.writable("entries")?;
        let mut entries = self.entries();
        for (place, entry) in entries.iter_mut().enumerate() {
            if dead(entry) {
                *entry = Entry::default();
                write_at(&file, &entry.to_bytes(), (place * ENTRY_BYTES) as u64)?;
            }
        }
        let last = entries.iter().rposition(|entry| entry.used_at > 0);
        let left = last.map_or(0, |place| place + 1) as u64;
        file.set_len(left * ENTRY_BYTES as u64)?;
        self.writable("pages")?.set_len(left * PAGE_BYTES)
    }

    /// Add pages that were `fetched`, and remember that others were `read` from here.
    pub fn update(
        &self,
        read: &[&Page],
        fetched: &[(&Page, &[u8])],
        now: SystemTime,
    ) -> io::Result<()> {
        let now = now.duration_since(UNIX_EPOCH).map_or(0, |at| at.as_secs());
        let outdated = |entry: &Entry| entry.used_at + USE_RESOLUTION.as_secs() < now;
        let read: Vec<_> = read
            .iter()
            .filter_map(|page| self.places.get(&key(page)))
            .collect();
        if fetched.is_empty() && !read.iter().any(|(_, entry)| outdated(entry)) {
            return Ok(());
        }
        let _turn = self.take_turn()?;
        let (pages, file) = (self.writable("pages")?, self.writable("entries")?);
        let write_entry = |place: usize, entry: &Entry| {
            write_at(&file, &entry.to_bytes(), (place * ENTRY_BYTES) as u64)
        };
        // Other processes may have changed what is where since this was opened.
        let mut entries = self.entries();
        entries.resize(self.capacity, Entry::default());
        let mut taken: HashSet<usize> = HashSet::new();
        for (place, known) in &read {
            let entry = &mut entries[*place];
            if entry.checksum != known.checksum {
                continue;
            }
            taken.insert(*place);
            if outdated(entry) {
                entry.used_at = now;
                write_entry(*place, entry)?;
            }
        }
        let places: HashMap<_, _> = entries
            .iter()
            .enumerate()
            .filter(|(_, entry)| entry.used_at > 0)
            .map(|(place, entry)| ((entry.blob, entry.number), place))
            .collect();
        let mut by_use: Vec<usize> = (0..self.capacity).collect();
        by_use.sort_by_key(|place| entries[*place].used_at);
        let mut by_use = by_use.into_iter();
        for (page, bytes) in fetched {
            let (blob, number) = key(page);
            let place = match places.get(&(blob, number)) {
                Some(&place) if !taken.contains(&place) => {
                    if read_place(&pages, place, &entries[place], page).is_some() {
                        continue;
                    }
                    place
                }
                // One search does not push out its own pages.
                _ => match by_use.find(|place| !taken.contains(place)) {
                    Some(place) => place,
                    None => break,
                },
            };
            taken.insert(place);
            let entry = Entry {
                blob,
                number,
                used_at: now,
                checksum: checksum(&blob, number, bytes),
            };
            write_at(&pages, bytes, place as u64 * PAGE_BYTES)?;
            write_entry(place, &entry)?;
        }
        Ok(())
    }
}

fn read_place(pages: &File, place: usize, entry: &Entry, page: &Page) -> Option<Arc<[u8]>> {
    let extent = extent(page);
    let mut bytes = vec![0; (extent.end - extent.start) as usize];
    read_at(pages, &mut bytes, place as u64 * PAGE_BYTES).ok()?;
    (checksum(&entry.blob, entry.number, &bytes) == entry.checksum).then(|| bytes.into())
}

#[cfg(test)]
mod tests {
    use super::super::pages::StoredBlob;
    use super::*;
    use memex_depot::Blob;

    const CAPACITY: usize = 4;

    fn page(blob: &str, number: u64) -> Page {
        let blob = StoredBlob {
            machine: "author".into(),
            name: blob.into(),
            bytes: 100 * PAGE_BYTES,
        };
        (Arc::new(blob), number)
    }

    fn contents((blob, number): &Page) -> Vec<u8> {
        let line = format!("{}/{number} ", blob.name);
        line.bytes().cycle().take(PAGE_BYTES as usize).collect()
    }

    fn publishing(blobs: &[&str]) -> [Head; 1] {
        let blob = |name: &&str| (name.to_string(), Blob { bytes: 1 });
        [Head {
            blobs: blobs.iter().map(blob).collect(),
            ..Head::default()
        }]
    }

    fn hours(hours: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_800_000_000 + hours * 60 * 60)
    }

    /// What one search at `time` does with the pages it needs.
    fn search(directory: &Path, pages: &[Page], time: SystemTime) {
        let file = PageFile::open(directory, CAPACITY, &publishing(&["a", "b"]));
        let (kept, missing): (Vec<_>, Vec<_>) = pages.iter().partition(|page| file.contains(page));
        let fetched: Vec<_> = missing.iter().map(|page| contents(page)).collect();
        let fetched: Vec<_> = missing
            .into_iter()
            .zip(fetched.iter().map(|b| &b[..]))
            .collect();
        file.update(&kept, &fetched, time).unwrap();
    }

    fn kept(directory: &Path, blobs: &[&str], pages: &[Page]) -> Vec<bool> {
        let file = PageFile::open(directory, CAPACITY, &publishing(blobs));
        let kept = pages.iter().map(|page| match file.read(page) {
            Some(bytes) => {
                assert!(bytes[..] == contents(page)[..]);
                true
            }
            None => false,
        });
        kept.collect()
    }

    #[test]
    fn a_full_cache_drops_what_was_not_used_for_the_longest_time() {
        let directory = tempfile::tempdir().unwrap();
        let directory = directory.path();
        let pages: Vec<Page> = (0..6).map(|number| page("a", number)).collect();
        search(directory, &pages[0..2], hours(0));
        search(directory, &pages[2..4], hours(2));
        search(directory, &pages[0..1], hours(4));
        search(directory, &pages[4..5], hours(6));
        let left = [true, false, true, true, true, false];
        assert_eq!(kept(directory, &["a"], &pages), left);
        let size = std::fs::metadata(directory.join("pages")).unwrap().len();
        assert_eq!(size, CAPACITY as u64 * PAGE_BYTES);

        // A search that needs more than fits keeps what does.
        search(directory, &pages, hours(8));
        let left = kept(directory, &["a"], &pages);
        assert_eq!(left.iter().filter(|kept| **kept).count(), CAPACITY);
        assert_eq!(
            std::fs::metadata(directory.join("pages")).unwrap().len(),
            size
        );
    }

    #[test]
    fn a_repeated_search_writes_nothing() {
        let directory = tempfile::tempdir().unwrap();
        let directory = directory.path();
        search(directory, &[page("a", 1)], hours(0));
        let entries = || std::fs::read(directory.join("entries")).unwrap();
        let before = entries();
        search(directory, &[page("a", 1)], hours(1));
        assert!(entries() == before);
        search(directory, &[page("a", 1)], hours(2));
        assert!(entries() != before);
    }

    #[test]
    fn pages_of_blobs_that_nobody_publishes_are_dropped() {
        let directory = tempfile::tempdir().unwrap();
        let directory = directory.path();
        let pages = [page("a", 1), page("b", 1), page("a", 2)];
        search(directory, &pages, hours(0));
        assert_eq!(kept(directory, &["a", "b"], &pages), [true, true, true]);
        assert_eq!(kept(directory, &["b"], &pages), [false, true, false]);
        // Not only hidden: they stay away when the blob is named again.
        assert_eq!(kept(directory, &["a", "b"], &pages), [false, true, false]);
        let size = || std::fs::metadata(directory.join("pages")).unwrap().len();
        assert_eq!(size(), 2 * PAGE_BYTES);
        assert_eq!(kept(directory, &[], &pages), [false; 3]);
        assert_eq!(size(), 0);
    }

    #[test]
    fn processes_that_replace_each_others_pages_never_read_wrong_ones() {
        let directory = tempfile::tempdir().unwrap();
        let directory = directory.path();
        std::thread::scope(|scope| {
            for searcher in 0..4 {
                scope.spawn(move || {
                    for round in 0..40 {
                        let numbers = [round % 7, (round + searcher) % 11];
                        let pages = numbers.map(|number| page("a", number));
                        kept(directory, &["a"], &pages);
                        search(directory, &pages, hours(round));
                    }
                });
            }
        });
        let pages: Vec<Page> = (0..11).map(|number| page("a", number)).collect();
        let left = kept(directory, &["a"], &pages);
        assert_eq!(left.iter().filter(|kept| **kept).count(), CAPACITY);
    }

    #[cfg(unix)]
    #[test]
    fn only_the_owner_can_read_kept_pages() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        search(directory.path(), &[page("a", 1)], hours(0));
        for name in ["pages", "entries", "lock"] {
            let file = std::fs::metadata(directory.path().join(name)).unwrap();
            assert_eq!(file.permissions().mode() & 0o777, 0o600, "{name}");
        }
    }
}
