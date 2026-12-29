//! Share history between machines through a depot. See docs/sync.md.
//!
//! This machine already keeps its index as immutable segments, so publishing is copying the
//! files the depot does not have yet, and searching is reading those files in place.

mod bucket;
mod client;
mod crypto;
mod data;
mod directory;
mod exclude;
mod filtered;
mod fold;
mod mirror;
mod page_file;
mod pages;
mod preview;
mod push;
pub mod schedule;
pub mod serve;
#[cfg(test)]
mod testing;
mod vectors;
mod view;

pub use client::DepotClient;
pub use crypto::{KeyRing, VaultPrivateKey, VaultPublicKey};
pub use data::Freshness;
pub use fold::{FoldOptions, FoldReport, fold};
pub use preview::{Listing, preview};
pub use push::{PushReport, push};
pub use vectors::PublishedVectors;

use crate::config::{Paths, SyncConfig, UserConfig};
use crate::index::{QueryOptions, SearchIndex, SessionScopeKey};
use crate::session_meta::{SessionMetaStore, session_meta_path};
use crate::usage::HourlyUsage;
use anyhow::{Context, Result, anyhow, bail};
use memex_depot::{FOLDS, Fold, Head, Origin, Scope, Snapshot};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use tantivy::DocAddress;

/// The machine id for everything in the depot.
pub const DEPOT_MACHINE_ID: &str = "sync";

/// Which of the machines in the depot to show.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Shown {
    All,
    /// Every machine but this one, whose local index already answers for it.
    Others,
    One(String),
}

impl Shown {
    /// What a machine id asks for: `sync`, `sync/*` or `sync/<name>`.
    pub fn by(id: &str) -> Self {
        match id.split_once('/') {
            Some((_, "*")) => Self::Others,
            Some((_, name)) => Self::One(name.to_string()),
            None => Self::All,
        }
    }

    /// The machine id that asks for this, if `depot` is the one of the depot.
    pub fn id_in(&self, depot: &str) -> String {
        match self {
            Self::All => depot.to_string(),
            Self::Others => format!("{depot}/*"),
            Self::One(name) => format!("{depot}/{name}"),
        }
    }
}

/// Where this machine publishes, resolved from `[sync]` and `MEMEX_SYNC_*`.
#[derive(Clone)]
pub struct SyncTarget {
    pub url: String,
    pub token: String,
    pub machine: String,
}

impl SyncTarget {
    /// Whether this machine names a depot at all.
    pub fn is_configured(config: &SyncConfig) -> bool {
        config.url.is_some() || std::env::var_os("MEMEX_SYNC_URL").is_some()
    }

    pub fn resolve(config: &SyncConfig) -> Result<Self> {
        let setting = |variable: &str, configured: &Option<String>| {
            std::env::var(variable)
                .ok()
                .filter(|value| !value.is_empty())
                .or_else(|| configured.clone())
        };
        let url = setting("MEMEX_SYNC_URL", &config.url)
            .ok_or_else(|| anyhow!("sync is not set up: set `[sync] url` or MEMEX_SYNC_URL"))?;
        if !url.starts_with("https://") && !plain_http_is_private(&url) {
            bail!("the sync URL must use https, except on localhost or Tailscale");
        }
        let token = setting("MEMEX_SYNC_TOKEN", &config.token)
            .ok_or_else(|| anyhow!("no sync token: set `[sync] token` or MEMEX_SYNC_TOKEN"))?;
        let machine = match setting("MEMEX_SYNC_MACHINE", &config.machine) {
            Some(machine) => machine,
            None => host_name()?,
        };
        if machine == FOLDS {
            bail!("the name '{FOLDS}' is reserved; set another `[sync] machine`");
        }
        Ok(Self {
            url: url.trim_end_matches('/').to_string(),
            token: token.trim().to_string(),
            machine,
        })
    }
}

/// Loopback stays on this machine, and Tailscale encrypts its own traffic.
fn plain_http_is_private(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("http://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    // Anything before an `@` would be mistaken for the host.
    if authority.contains('@') {
        return false;
    }
    let host = authority.split(':').next().unwrap_or_default();
    if host == "localhost" || host.ends_with(".ts.net") {
        return true;
    }
    host.parse::<std::net::Ipv4Addr>().is_ok_and(|address| {
        let [first, second, ..] = address.octets();
        address.is_loopback() || (first == 100 && (64..128).contains(&second))
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn host_name() -> Result<String> {
    let output = std::process::Command::new("hostname")
        .output()
        .context("read this machine's host name; set `[sync] machine` instead")?;
    let name = String::from_utf8_lossy(&output.stdout);
    let name: String = name
        .trim()
        .split('.')
        .next()
        .unwrap_or_default()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    if name.is_empty() {
        bail!("this machine has no host name; set `[sync] machine`");
    }
    Ok(name)
}

/// Published history may contain credentials unless the index was redacted.
fn check_redaction(config: &UserConfig) -> Result<()> {
    if !config.redacts_index() && !config.sync.allow_unredacted.unwrap_or(false) {
        bail!(
            "refusing to publish unredacted history: this index can contain credentials that \
             appeared in sessions. Set `[redaction] enabled = true` and run `memex index`, or \
             set `[sync] allow_unredacted = true` to publish it as it is"
        );
    }
    Ok(())
}

/// Where sync keeps its cache and temporary files.
fn directory_of(paths: &Paths) -> Result<PathBuf> {
    let directory = paths.root.join("sync");
    std::fs::create_dir_all(&directory)?;
    Ok(directory)
}

/// How a machine in the depot is named on this one.
pub fn machine_id(name: &str) -> String {
    format!("{DEPOT_MACHINE_ID}/{name}")
}

pub fn is_depot_id(id: &str) -> bool {
    id.split('/').next() == Some(DEPOT_MACHINE_ID)
}

const SNAPSHOT_ATTEMPTS: usize = 3;

/// The published history of machines, as of one moment.
pub struct Depot {
    client: DepotClient,
    cache: PathBuf,
    pages: Arc<pages::Pages>,
    paths: Paths,
    /// Wire snapshot as received from the depot (kept untouched for `adopt_edits` -> `fold`).
    raw_snapshot: Snapshot,
    /// Opened snapshot with decrypted manifests and plaintext blob lengths.
    snapshot: Snapshot,
    /// Encrypted heads that could not be decrypted with the configured keys, by machine name.
    locked: HashMap<String, String>,
    this_machine: String,
    shown: Shown,
    indexes: OnceLock<Vec<DepotIndex>>,
    catalog: OnceLock<Paths>,
}

/// Machines whose records share one index.
pub struct DepotIndex {
    pub index: SearchIndex,
    /// By segment: where each machine's records end.
    owners: Vec<Vec<(u32, Origin)>>,
}

impl DepotIndex {
    /// The machine that published a record.
    pub fn machine(&self, address: DocAddress) -> &str {
        let runs = &self.owners[address.segment_ord as usize];
        let run = runs.partition_point(|(end, _)| *end <= address.doc_id);
        runs.get(run).map_or("", |(_, origin)| &origin.machine)
    }
}

/// Run `read` over the published history of the `shown` machines, starting over from a new snapshot if files
/// disappear underneath it.
pub fn with_depot<T>(
    paths: &Paths,
    config: &SyncConfig,
    shown: &Shown,
    read: impl Fn(&Depot) -> Result<T>,
) -> Result<T> {
    let target = SyncTarget::resolve(config)?;
    let keyring = KeyRing::resolve(config)?;
    let client = DepotClient::new(&target);
    let mut attempt = 1;
    loop {
        let result = Depot::open(paths, &target, &keyring, &client, shown).and_then(|depot| {
            let result = read(&depot);
            depot.pages.keep();
            result
        });
        if result.is_err() && client.take_missing() && attempt < SNAPSHOT_ATTEMPTS {
            attempt += 1;
            continue;
        }
        return result;
    }
}

impl Depot {
    fn open(
        paths: &Paths,
        target: &SyncTarget,
        keyring: &KeyRing,
        client: &DepotClient,
        shown: &Shown,
    ) -> Result<Self> {
        let raw_snapshot = client.snapshot()?;
        let mut opened_heads = Vec::with_capacity(raw_snapshot.heads.len());
        let mut locked = HashMap::new();
        for wire in &raw_snapshot.heads {
            match keyring.open_head(wire, None) {
                Ok(opened) => {
                    client.register_ciphers(&wire.machine, opened.ciphers);
                    opened_heads.push(opened.head);
                }
                Err(error) => {
                    let message = format!("{error:#}");
                    client.register_missing_head(wire, &message);
                    locked.insert(wire.machine.clone(), message);
                    opened_heads.push(wire.clone());
                }
            }
        }
        let snapshot = Snapshot {
            heads: opened_heads,
            removed: raw_snapshot.removed.clone(),
        };
        let cache = paths.root.join("sync").join("cache");
        directory::prune_cache(&cache, &raw_snapshot.heads);
        let pages = pages::Pages::open(client.clone(), &cache, &raw_snapshot.heads);
        let depot = Self {
            client: client.clone(),
            cache,
            pages: Arc::new(pages),
            paths: paths.clone(),
            raw_snapshot,
            snapshot,
            locked,
            this_machine: target.machine.clone(),
            shown: shown.clone(),
            indexes: OnceLock::new(),
            catalog: OnceLock::new(),
        };
        depot.check_locked()?;
        if let Shown::One(name) = shown
            && !depot.machines().contains(name.as_str())
        {
            bail!("no machine named '{name}' has published history; see `memex sync status`");
        }
        Ok(depot)
    }

    /// Fail with a clear decryption error if any selected machine (or `FOLDS` covering a selected
    /// machine) has an encrypted manifest this machine cannot unlock.
    fn check_locked(&self) -> Result<()> {
        for head in self.heads() {
            if let Some(error) = self.locked.get(&head.machine) {
                bail!("{error}");
            }
        }
        if let Some(error) = self.locked.get(FOLDS) {
            let shared = self
                .raw_snapshot
                .heads
                .iter()
                .find(|head| head.machine == FOLDS);
            let touches_selected = shared
                .into_iter()
                .flat_map(|head| &head.folded_origins)
                .any(|origin| {
                    let live = self
                        .raw_snapshot
                        .heads
                        .iter()
                        .any(|head| head.machine == origin.machine);
                    let removed = self.raw_snapshot.removed.get(&origin.machine);
                    self.selected(&origin.machine)
                        && !live
                        && removed.is_none_or(|at| *at < origin.committed_at_ms)
                });
            if touches_selected {
                bail!("{error}");
            }
        }
        Ok(())
    }

    fn selected(&self, machine: &str) -> bool {
        match &self.shown {
            Shown::All => true,
            Shown::Others => machine != self.this_machine,
            Shown::One(name) => name == machine,
        }
    }

    fn heads(&self) -> impl Iterator<Item = &Head> {
        let heads = self.snapshot.heads.iter();
        heads.filter(|head| head.machine != FOLDS && self.selected(&head.machine))
    }

    fn folds(&self) -> impl Iterator<Item = &Fold> {
        self.snapshot
            .heads
            .iter()
            .filter(|head| head.machine == FOLDS)
            .flat_map(|head| &head.folds)
    }

    fn shows(&self, origin: &Origin) -> bool {
        self.selected(&origin.machine) && view::is_current(&self.snapshot, origin)
    }

    /// The machines this depot is showing.
    pub fn machines(&self) -> BTreeSet<&str> {
        let origins = self.folds().flat_map(|fold| &fold.origins);
        let folded = origins
            .filter(|origin| self.shows(origin))
            .map(|origin| &*origin.machine);
        self.heads()
            .map(|head| &*head.machine)
            .chain(folded)
            .collect()
    }

    pub fn indexes(&self) -> Result<&[DepotIndex]> {
        if self.indexes.get().is_none() {
            let _ = self.indexes.set(self.open_indexes()?);
        }
        Ok(self.indexes.get().map_or(&[], Vec::as_slice))
    }

    fn open_indexes(&self) -> Result<Vec<DepotIndex>> {
        let shared = self
            .snapshot
            .heads
            .iter()
            .find(|head| head.machine == FOLDS);
        let blobs = shared.map(|head| head.blobs.clone()).unwrap_or_default();
        let layouts = view::layouts(self.heads(), self.folds(), &blobs, |origin| {
            self.shows(origin)
        })?;
        let mut indexes = Vec::new();
        for view::Layout {
            contents,
            mut owners,
        } in layouts.into_values()
        {
            let pages = self.pages.clone();
            let directory =
                directory::DepotDirectory::open(&self.client, &self.cache, pages, contents)?;
            let ranking = directory.with_stub_store(crate::index::stub_store()?);
            let index = SearchIndex::open_remote(directory, Box::new(ranking), "depot".into())
                .context("open published history")?;
            let owners = index
                .segment_names()?
                .iter()
                .map(|segment| owners.remove(segment).unwrap_or_default())
                .collect();
            indexes.push(DepotIndex { index, owners });
        }
        Ok(indexes)
    }

    /// Session lists, tags and projects of the shown machines, as databases that the readers of
    /// local ones can open.
    pub fn catalog(&self) -> Result<&Paths> {
        if self.catalog.get().is_none() {
            let _ = self.catalog.set(mirror::refresh(self)?);
        }
        self.catalog
            .get()
            .ok_or_else(|| anyhow!("published session lists are unavailable"))
    }

    /// Whether anyone changed a tag or project, so that the catalog can differ from the index.
    pub(crate) fn has_edits(&self) -> Result<bool> {
        if session_meta_path(&self.paths.state).exists()
            && !SessionMetaStore::open(&self.paths.state)?
                .edits()?
                .is_empty()
        {
            return Ok(true);
        }
        let published = mirror::items(self, |machine, trusted, kind| {
            kind == data::EDITS && (trusted || self.selected(machine))
        })?;
        Ok(!published.is_empty())
    }

    /// Hourly token usage of the shown machines, as far as `wanted` accepts a machine's hour.
    pub(crate) fn usage(
        &self,
        wanted: impl Fn(&str, &HourlyUsage) -> bool,
    ) -> Result<Arc<Vec<HourlyUsage>>> {
        let items = mirror::items(self, |machine, _, kind| {
            self.selected(machine) && kind == data::USAGE
        })?;
        let mut hours = Vec::new();
        for (item, bytes) in items
            .iter()
            .zip(mirror::read_cached(self, &self.cache, &items)?)
        {
            let published = data::decode::<HourlyUsage>(&item.machine, &bytes)?;
            hours.extend(
                published
                    .into_iter()
                    .filter(|hour| wanted(&item.machine, hour)),
            );
        }
        Ok(Arc::new(hours))
    }

    /// Where a session ran on its own machine, if that was published.
    pub fn session_directory(&self, session_id: &str) -> Result<Option<PathBuf>> {
        mirror::session_directory(self.catalog()?, session_id)
    }

    /// The published vectors, by embedding model.
    pub fn vectors(&self) -> Result<Vec<PublishedVectors>> {
        vectors::open(self, vectors::MAX_CACHED_BYTES)
    }
}

/// By machine, the numbers of some of its records in ascending order.
pub type MatchingRecords = HashMap<String, Vec<u64>>;

/// Some sessions of each machine.
pub(crate) type MachineSessions = HashMap<String, HashSet<SessionScopeKey>>;

/// Find the records that the filters of `options` accept, without reading them. Those filters
/// cannot tell machines apart, so `sessions` limits each machine to its own where that matters.
pub(crate) fn matching_records(
    indexes: &[DepotIndex],
    options: &QueryOptions,
    sessions: Option<&MachineSessions>,
) -> Result<MatchingRecords> {
    let mut matching = MatchingRecords::new();
    for shared in indexes {
        let searcher = shared.index.reader()?.searcher();
        let numbers = searcher
            .segment_readers()
            .iter()
            .map(|segment| Ok(segment.fast_fields().u64("doc_id")?))
            .collect::<Result<Vec<_>>>()?;
        let mut addresses = shared.index.addresses_matching_filters(options)?;
        if let Some(sessions) = sessions {
            let owner = |address| shared.machine(address);
            let wanted = |machine: &str, session: &SessionScopeKey| {
                let of_machine = sessions.get(machine);
                of_machine.is_some_and(|sessions| sessions.contains(session))
            };
            addresses = shared.index.of_sessions(addresses, owner, wanted)?;
        }
        for address in addresses {
            let Some(number) = numbers[address.segment_ord as usize].first(address.doc_id) else {
                continue;
            };
            let machine = shared.machine(address);
            match matching.get_mut(machine) {
                Some(numbers) => numbers.push(number),
                None => drop(matching.insert(machine.to_string(), vec![number])),
            }
        }
    }
    matching
        .values_mut()
        .for_each(|numbers| numbers.sort_unstable());
    Ok(matching)
}

/// Whether this machine may edit any session, and the depot will tell the others to believe it.
pub fn is_trusted(target: &SyncTarget) -> bool {
    memex_depot::peek(&target.token).is_some_and(|claims| claims.scope == Scope::Full)
}

/// Take over edits of tags and projects that other trusted machines made. This machine publishes
/// them too, so they outlive the machine that made them. Returns what the depot holds.
pub fn adopt_edits(paths: &Paths, config: &UserConfig) -> Result<Snapshot> {
    with_depot(paths, &config.sync, &Shown::Others, |depot| {
        let edits = mirror::trusted_edits(depot)?;
        if !edits.is_empty() {
            SessionMetaStore::open(&paths.state)?.merge(&edits)?;
        }
        Ok(depot.raw_snapshot.clone())
    })
}

/// What each machine has published, for `memex sync status`.
pub fn status(config: &SyncConfig) -> Result<Vec<serde_json::Value>> {
    let target = SyncTarget::resolve(config)?;
    let keyring = KeyRing::resolve(config)?;
    let snapshot = DepotClient::new(&target).snapshot()?;
    let mut rows = Vec::new();
    for head in snapshot.heads.iter().filter(|head| head.machine != FOLDS) {
        let encrypted = head.manifest.is_some();
        let records = match keyring.open_head(head, None) {
            Ok(opened) => {
                let segments = opened.head.meta["segments"].as_array();
                let count: u64 = segments
                    .into_iter()
                    .flatten()
                    .map(|segment| {
                        let deleted = segment["deletes"]["num_deleted_docs"].as_u64();
                        segment["max_doc"].as_u64().unwrap_or(0) - deleted.unwrap_or(0)
                    })
                    .sum();
                serde_json::Value::from(count)
            }
            Err(_) => serde_json::Value::Null,
        };
        rows.push(serde_json::json!({
            "machine": head.machine,
            "this_machine": head.machine == target.machine,
            "records": records,
            "bytes": head.blobs.values().map(|blob| blob.bytes).sum::<u64>(),
            "published_at_ms": head.committed_at_ms,
            "merged": false,
            "encrypted": encrypted,
        }));
    }
    let mut merged: BTreeMap<String, (serde_json::Value, u64, bool)> = BTreeMap::new();
    if let Some(shared) = snapshot.heads.iter().find(|head| head.machine == FOLDS) {
        let encrypted = shared.manifest.is_some();
        match keyring.open_head(shared, None) {
            Ok(opened) => {
                for origin in opened.head.folds.iter().flat_map(|fold| &fold.origins) {
                    if view::is_current(&snapshot, origin) {
                        let entry = merged
                            .entry(origin.machine.clone())
                            .or_insert_with(|| (serde_json::Value::from(0u64), 0, encrypted));
                        let total = entry.0.as_u64().unwrap_or(0) + origin.docs;
                        *entry = (
                            serde_json::Value::from(total),
                            origin.committed_at_ms,
                            entry.2 || encrypted,
                        );
                    }
                }
            }
            Err(_) => {
                for origin in &shared.folded_origins {
                    let live = snapshot
                        .heads
                        .iter()
                        .any(|head| head.machine == origin.machine);
                    let removed = snapshot.removed.get(&origin.machine);
                    if !live && removed.is_none_or(|at| *at < origin.committed_at_ms) {
                        merged.insert(
                            origin.machine.clone(),
                            (serde_json::Value::Null, origin.committed_at_ms, true),
                        );
                    }
                }
            }
        }
    }
    for (machine, (records, published_at_ms, encrypted)) in merged {
        rows.push(serde_json::json!({
            "machine": machine,
            "this_machine": machine == target.machine,
            "records": records,
            "published_at_ms": published_at_ms,
            "merged": true,
            "encrypted": encrypted,
        }));
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn a_search_starts_over_when_a_machine_disappears_underneath_it() {
        let snapshots = Arc::new(AtomicUsize::new(0));
        let seen = snapshots.clone();
        // The first snapshot names a blob that is already gone; the next one is empty.
        let snapshot = axum::routing::get(move || async move {
            let mut heads = Vec::new();
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                heads.push(Head {
                    machine: "removed".into(),
                    files: BTreeMap::from([(
                        "a.idx".into(),
                        memex_depot::FileSpan {
                            blob: "gone".into(),
                            offset: 0,
                            bytes: 4,
                            hot: Vec::new(),
                            digest: None,
                        },
                    )]),
                    blobs: BTreeMap::from([("gone".into(), memex_depot::Blob { bytes: 4 })]),
                    ..Head::default()
                });
            }
            let removed = BTreeMap::new();
            axum::Json(Snapshot { heads, removed })
        });
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let config = SyncConfig {
            url: Some(format!("http://{}", listener.local_addr().unwrap())),
            token: Some("token".into()),
            machine: Some("reader".into()),
            ..SyncConfig::default()
        };
        let router = axum::Router::new().route("/v1/snapshot", snapshot);
        runtime.spawn(async move { axum::serve(listener, router).await });
        let root = tempfile::tempdir().unwrap();
        let paths = Paths::new(Some(root.path().to_path_buf())).unwrap();
        let read = |depot: &Depot| {
            let files = |head: &'_ Head| head.files.clone().into_values();
            let spans: Vec<_> = depot.snapshot.heads.iter().flat_map(files).collect();
            let spans: Vec<_> = spans.iter().map(|span| ("removed", span)).collect();
            Ok(directory::cached_files(&depot.client, &depot.cache, &spans)?.len())
        };
        assert_eq!(with_depot(&paths, &config, &Shown::All, read).unwrap(), 0);
        assert_eq!(snapshots.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn tokens_never_travel_in_the_clear() {
        for url in [
            "http://localhost:4711",
            "http://127.0.0.1:4711/",
            "http://100.64.0.1:4711",
            "http://home.example.ts.net",
        ] {
            assert!(plain_http_is_private(url), "{url}");
        }
        for url in [
            "http://example.com",
            "http://100.20.0.1",
            "http://100.64.0.1.example.com",
            "http://localhost:x@example.com",
            "http://example.com/.ts.net",
            "ftp://localhost",
        ] {
            assert!(!plain_http_is_private(url), "{url}");
        }
    }
}
