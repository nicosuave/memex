//! Pages of blobs: fetched once, in few requests, and kept on disk for the next search.

use super::client::{DepotClient, GAP_BYTES, PARALLEL_REQUESTS};
use super::page_file::PageFile;
use anyhow::Result;
use memex_depot::Head;
use std::collections::{BTreeSet, HashMap};
use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use tantivy::directory::OwnedBytes;

/// About the size of a compressed block of a term dictionary or of stored records.
pub(super) const PAGE_BYTES: u64 = 4 * 1024;

#[derive(Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) struct StoredBlob {
    pub machine: Arc<str>,
    pub name: Arc<str>,
    pub bytes: u64,
}

pub(super) type Page = (Arc<StoredBlob>, u64);

/// The bytes that a page covers in its blob.
pub(super) fn extent((blob, number): &Page) -> Range<u64> {
    number * PAGE_BYTES..((number + 1) * PAGE_BYTES).min(blob.bytes)
}

enum State {
    /// Some thread is fetching it.
    Coming,
    Fetched(Arc<[u8]>),
    Kept(Arc<[u8]>),
}

#[derive(Default)]
struct States {
    by_page: HashMap<Page, State>,
    /// How often something came, or was given up.
    arrivals: u64,
    /// Why pages did not come that were fetched in the background.
    failure: Option<anyhow::Error>,
}

pub(super) struct Pages {
    client: DepotClient,
    states: Mutex<States>,
    changed: Condvar,
    /// What async reads wait for.
    awaited: Mutex<BTreeSet<Page>>,
    file: PageFile,
}

impl Pages {
    pub fn open(client: DepotClient, cache: &Path, heads: &[Head]) -> Self {
        Self {
            client,
            states: Mutex::default(),
            changed: Condvar::new(),
            awaited: Mutex::default(),
            file: PageFile::open(&cache.join("pages"), super::page_file::MAX_PAGES, heads),
        }
    }

    fn states(&self) -> MutexGuard<'_, States> {
        self.states.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Read a range, fetching all of `around` if part of the range is missing.
    pub fn read(
        &self,
        blob: &Arc<StoredBlob>,
        range: Range<u64>,
        around: &Range<u64>,
    ) -> io::Result<OwnedBytes> {
        if let Some(bytes) = self.in_memory(blob, range.clone()) {
            return Ok(bytes);
        }
        self.load(&covering(blob, around).collect())
            .map_err(|error| io::Error::other(format!("{error:#}")))?;
        self.in_memory(blob, range)
            .ok_or_else(|| io::Error::other("a fetched page is missing"))
    }

    /// Like [`Self::read`], but leave fetching to the next [`Self::start_awaited`].
    pub fn read_or_await(
        &self,
        blob: &Arc<StoredBlob>,
        range: Range<u64>,
        around: &Range<u64>,
    ) -> Option<OwnedBytes> {
        let bytes = self.in_memory(blob, range);
        if bytes.is_none() {
            self.request(blob, around);
        }
        bytes
    }

    pub fn request(&self, blob: &Arc<StoredBlob>, range: &Range<u64>) {
        let mut awaited = self.awaited.lock().unwrap_or_else(|e| e.into_inner());
        awaited.extend(covering(blob, range));
    }

    fn take_awaited(&self) -> BTreeSet<Page> {
        std::mem::take(&mut *self.awaited.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Fetch everything that was requested while this thread goes on. Reads that need it wait.
    pub fn start_awaited(self: &Arc<Self>) {
        let claimed = self.claim(&self.take_awaited());
        if claimed.is_empty() {
            return;
        }
        let pages = self.clone();
        std::thread::spawn(move || {
            pages.fulfil(claimed, |error, states| {
                states.failure = Some(error);
                Ok(())
            })
        });
    }

    pub fn arrivals(&self) -> u64 {
        self.states().arrivals
    }

    /// Wait until there were more than `seen` arrivals.
    pub fn wait(&self, seen: u64) -> Result<()> {
        let mut states = self.states();
        while states.arrivals == seen {
            states = self.changed.wait(states).unwrap_or_else(|e| e.into_inner());
        }
        states.failure.take().map_or(Ok(()), Err)
    }

    /// Add pages, and tell everyone who waits.
    fn arrive(&self, pages: HashMap<Page, State>) {
        let mut states = self.states();
        states.by_page.extend(pages);
        states.arrivals += 1;
        drop(states);
        self.changed.notify_all();
    }

    fn in_memory(&self, blob: &Arc<StoredBlob>, range: Range<u64>) -> Option<OwnedBytes> {
        let states = self.states();
        let mut out = Vec::with_capacity((range.end - range.start) as usize);
        for page in covering(blob, &range) {
            let (State::Fetched(bytes) | State::Kept(bytes)) = states.by_page.get(&page)? else {
                return None;
            };
            let base = extent(&page).start;
            let from = range.start.saturating_sub(base) as usize;
            let to = ((range.end - base) as usize).min(bytes.len());
            out.extend_from_slice(&bytes[from..to]);
        }
        Some(OwnedBytes::new(out))
    }

    /// Bring pages into memory. Pages that another thread is fetching are waited for.
    fn load(&self, wanted: &BTreeSet<Page>) -> Result<()> {
        loop {
            let claimed = self.claim(wanted);
            if !claimed.is_empty() {
                self.fulfil(claimed, |error, _| Err(error))?;
            }
            let mut states = self.states();
            let coming = |page| matches!(states.by_page.get(page), Some(State::Coming));
            if wanted.iter().any(coming) {
                states = self.changed.wait(states).unwrap_or_else(|e| e.into_inner());
            }
            if wanted.iter().all(|page| {
                matches!(
                    states.by_page.get(page),
                    Some(State::Fetched(_) | State::Kept(_))
                )
            }) {
                return Ok(());
            }
        }
    }

    /// Take over fetching those of the pages that nobody has fetched or is fetching.
    fn claim(&self, wanted: &BTreeSet<Page>) -> BTreeSet<Page> {
        let mut states = self.states();
        let claimed: BTreeSet<Page> = wanted
            .iter()
            .filter(|page| !states.by_page.contains_key(*page))
            .cloned()
            .collect();
        states
            .by_page
            .extend(claimed.iter().map(|page| (page.clone(), State::Coming)));
        claimed
    }

    fn fulfil(
        &self,
        mut claimed: BTreeSet<Page>,
        on_failure: impl Fn(anyhow::Error, &mut States) -> Result<()>,
    ) -> Result<()> {
        let result = self.fetch(claimed.clone(), &mut claimed);
        // After a failure, whoever else wants these pages has to try for themselves.
        let mut states = self.states();
        for page in &claimed {
            if matches!(states.by_page.get(page), Some(State::Coming)) {
                states.by_page.remove(page);
            }
        }
        states.arrivals += 1;
        let result = result.or_else(|error| on_failure(error, &mut states));
        drop(states);
        self.changed.notify_all();
        result
    }

    /// Get pages that this thread `claimed`, from disk or else from the depot.
    fn fetch(&self, pages: BTreeSet<Page>, claimed: &mut BTreeSet<Page>) -> Result<()> {
        let mut kept = HashMap::new();
        let mut requests: Vec<(Arc<StoredBlob>, Range<u64>)> = Vec::new();
        for page in pages {
            if let Some(bytes) = self.file.read(&page) {
                kept.insert(page, State::Kept(bytes));
                continue;
            }
            let (blob, number) = page;
            // Parts are separate objects, so a request cannot span two.
            let part = |number: u64| {
                self.client
                    .part_of(&blob.machine, &blob.name, number * PAGE_BYTES)
            };
            if let Some((last, numbers)) = requests.last_mut()
                && *last == blob
                && part(numbers.start) == part(number)
                && self.claim_gap(&blob, numbers.end..number, claimed)
            {
                numbers.end = number + 1;
                continue;
            }
            requests.push((blob, number..number + 1));
        }
        if !kept.is_empty() {
            self.arrive(kept);
        }
        crate::index::in_parallel(PARALLEL_REQUESTS, &requests, |(blob, numbers)| {
            let start = numbers.start * PAGE_BYTES;
            let end = (numbers.end * PAGE_BYTES).min(blob.bytes);
            let bytes = self.client.read(&blob.machine, &blob.name, start..end)?;
            let bytes = bytes.chunks(PAGE_BYTES as usize);
            let arrived = numbers.clone().zip(bytes);
            let page = |(number, bytes): (u64, &[u8])| {
                ((blob.clone(), number), State::Fetched(bytes.into()))
            };
            self.arrive(arrived.map(page).collect());
            Ok(())
        })
    }

    /// Whether to fetch the pages between two requests along with them.
    fn claim_gap(
        &self,
        blob: &Arc<StoredBlob>,
        gap: Range<u64>,
        claimed: &mut BTreeSet<Page>,
    ) -> bool {
        if (gap.end - gap.start) * PAGE_BYTES > GAP_BYTES {
            return false;
        }
        let gap: Vec<Page> = gap.map(|number| (blob.clone(), number)).collect();
        let mut states = self.states();
        if gap
            .iter()
            .any(|page| states.by_page.contains_key(page) || self.file.contains(page))
        {
            return false;
        }
        for page in gap {
            states.by_page.insert(page.clone(), State::Coming);
            claimed.insert(page);
        }
        true
    }

    /// Keep what was fetched on disk.
    pub fn keep(&self) {
        let states = self.states();
        let (mut kept, mut fetched) = (Vec::new(), Vec::new());
        for (page, state) in states.by_page.iter() {
            match state {
                State::Kept(_) => kept.push(page),
                State::Fetched(bytes) => fetched.push((page, &**bytes)),
                State::Coming => {}
            }
        }
        fetched.sort_unstable();
        // This only saves time later, so a search succeeds without it.
        let _ = self
            .file
            .update(&kept, &fetched, std::time::SystemTime::now());
    }
}

fn covering(blob: &Arc<StoredBlob>, range: &Range<u64>) -> impl Iterator<Item = Page> {
    let numbers = range.start / PAGE_BYTES..range.end.div_ceil(PAGE_BYTES);
    let blob = blob.clone();
    numbers.map(move |number| (blob.clone(), number))
}

#[cfg(test)]
mod tests {
    use super::super::Shown;
    use super::super::testing::FakeDepot;
    use super::*;
    use std::time::Duration;

    fn noise(pages: u64) -> Vec<u8> {
        let mut bytes = vec![0; (pages * PAGE_BYTES) as usize + 100];
        getrandom::fill(&mut bytes).unwrap();
        bytes
    }

    fn published(depot: &FakeDepot, bytes: &[u8]) -> (Head, Arc<StoredBlob>) {
        let head = depot.head("author", true, &[("data", bytes.to_vec())]);
        let blob = StoredBlob {
            machine: "author".into(),
            name: head.data["data"].blob.as_str().into(),
            bytes: bytes.len() as u64,
        };
        (head, Arc::new(blob))
    }

    #[test]
    fn threads_that_need_the_same_page_share_one_request() {
        let depot = FakeDepot::start();
        let bytes = noise(1);
        let (head, blob) = published(&depot, &bytes);
        let root = tempfile::tempdir().unwrap();
        let reader = depot.seen_by("reader", root.path(), &Shown::All, &[head]);
        depot.before_sending(&bytes, || std::thread::sleep(Duration::from_millis(300)));
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let read = reader.pages.read(&blob, 10..20, &(10..20)).unwrap();
                    assert_eq!(&read[..], &bytes[10..20]);
                });
            }
        });
        assert_eq!(depot.take_sent(), PAGE_BYTES);
    }

    #[test]
    fn a_failed_request_leaves_nobody_waiting() {
        let depot = FakeDepot::start();
        let root = tempfile::tempdir().unwrap();
        let reader = depot.seen_by("reader", root.path(), &Shown::All, &[]);
        let gone = Arc::new(StoredBlob {
            machine: "author".into(),
            name: "gone".into(),
            bytes: 5 * PAGE_BYTES,
        });
        std::thread::scope(|scope| {
            for page in [0, 0, 2, 2] {
                let (reader, gone) = (&reader, &gone);
                let start = page * PAGE_BYTES;
                let range = start..start + 9;
                scope.spawn(move || {
                    assert!(reader.pages.read(gone, range.clone(), &range).is_err());
                });
            }
        });
        assert!(reader.client.take_missing());
    }

    #[test]
    fn awaited_reads_are_fetched_together_and_near_ones_in_one_request() {
        let depot = FakeDepot::start();
        let far = GAP_BYTES / PAGE_BYTES + 5;
        let bytes = noise(far);
        let (head, blob) = published(&depot, &bytes);
        let root = tempfile::tempdir().unwrap();
        let reader = depot.seen_by("reader", root.path(), &Shown::All, &[head]);
        let last = far * PAGE_BYTES;
        let ranges = [0..5, 3 * PAGE_BYTES..3 * PAGE_BYTES + 5, last..last + 100];
        let read = |range: &Range<u64>| reader.pages.read_or_await(&blob, range.clone(), range);
        for range in &ranges {
            assert!(read(range).is_none());
        }
        reader.pages.start_awaited();
        for range in &ranges {
            let bytes = &bytes[range.start as usize..range.end as usize];
            let fetched = loop {
                let seen = reader.pages.arrivals();
                match read(range) {
                    Some(fetched) => break fetched,
                    None => reader.pages.wait(seen).unwrap(),
                }
            };
            assert_eq!(&fetched[..], bytes);
        }
        assert_eq!(depot.take_requests(), 2);
        assert_eq!(depot.take_sent(), 4 * PAGE_BYTES + 100);
    }

    #[test]
    fn whoever_waits_for_a_failed_request_hears_of_it() {
        let depot = FakeDepot::start();
        let root = tempfile::tempdir().unwrap();
        let reader = depot.seen_by("reader", root.path(), &Shown::All, &[]);
        let gone = Arc::new(StoredBlob {
            machine: "author".into(),
            name: "gone".into(),
            bytes: PAGE_BYTES,
        });
        let seen = reader.pages.arrivals();
        reader.pages.request(&gone, &(0..9));
        reader.pages.start_awaited();
        assert!(reader.pages.wait(seen).is_err());
        assert!(reader.client.take_missing());
    }

    #[test]
    fn pages_are_fetched_once_and_again_if_their_copy_is_damaged() {
        let depot = FakeDepot::start();
        let bytes = noise(4);
        let (head, blob) = published(&depot, &bytes);
        let root = tempfile::tempdir().unwrap();
        // Each reader starts with what the last one left on disk.
        let fetched = || {
            let reader = depot.seen_by(
                "reader",
                root.path(),
                &Shown::All,
                std::slice::from_ref(&head),
            );
            let read = reader
                .pages
                .read(&blob, 0..blob.bytes, &(0..blob.bytes))
                .unwrap();
            assert!(read[..] == bytes[..]);
            reader.pages.keep();
            depot.take_sent()
        };
        assert_eq!((fetched(), fetched()), (blob.bytes, 0));

        let directory = root.path().join("sync/cache/pages");
        let damage = |name: &str, change: &dyn Fn(&mut Vec<u8>)| {
            let path = directory.join(name);
            let mut contents = std::fs::read(&path).unwrap();
            change(&mut contents);
            std::fs::write(path, contents).unwrap();
        };
        let page = PAGE_BYTES as usize;
        damage("pages", &|pages| pages.truncate(2 * page + 1));
        assert_eq!((fetched(), fetched()), (2 * PAGE_BYTES + 100, 0));
        damage("pages", &|pages| pages[page] ^= 1);
        assert_eq!((fetched(), fetched()), (PAGE_BYTES, 0));
        damage("pages", &|pages| pages[..2 * page].rotate_left(page));
        assert_eq!((fetched(), fetched()), (2 * PAGE_BYTES, 0));
        damage("entries", &|entries| entries.truncate(3 * 48 - 1));
        assert_eq!((fetched(), fetched()), (2 * PAGE_BYTES + 100, 0));
        damage("entries", &|entries| entries.fill(0xff));
        assert_eq!((fetched(), fetched()), (blob.bytes, 0));
        damage("pages", &|pages| pages.clear());
        damage("entries", &|entries| entries.clear());
        assert_eq!((fetched(), fetched()), (blob.bytes, 0));
    }
}
