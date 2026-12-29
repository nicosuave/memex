//! A depot in memory, for tests that decide what each reader finds, and when.

use super::client::DepotClient;
use super::pages::Pages;
use super::{Depot, Shown, SyncTarget, hex};
use crate::config::Paths;
use axum::extract::{Path as Route, State};
use axum::http::{HeaderMap, StatusCode};
use memex_depot::{Blob, FileSpan, Head, Snapshot};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

type Action = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Contents {
    blobs: Mutex<HashMap<String, Vec<u8>>>,
    before: Mutex<HashMap<String, Action>>,
    sent: AtomicU64,
    requests: AtomicU64,
}

pub(super) struct FakeDepot {
    contents: Arc<Contents>,
    url: String,
    _runtime: tokio::runtime::Runtime,
}

impl FakeDepot {
    pub fn start() -> Self {
        let contents = Arc::new(Contents::default());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let router = axum::Router::new()
            .route(
                "/v1/blobs/{machine}/{blob}/{part}",
                axum::routing::get(read),
            )
            .with_state(contents.clone());
        runtime.spawn(async move { axum::serve(listener, router).await });
        Self {
            contents,
            url,
            _runtime: runtime,
        }
    }

    /// A machine that published `data`, each item in a blob of its own.
    pub fn head(&self, machine: &str, trusted: bool, data: &[(&str, Vec<u8>)]) -> Head {
        let mut head = Head {
            machine: machine.into(),
            trusted,
            ..Head::default()
        };
        for (name, bytes) in data {
            let blob = blob_of(bytes);
            let span = FileSpan {
                blob: blob.clone(),
                offset: 0,
                bytes: bytes.len() as u64,
                hot: Vec::new(),
                digest: Some(blob.clone()),
            };
            head.data.insert(name.to_string(), span);
            let size = bytes.len() as u64;
            head.blobs.insert(blob.clone(), Blob { bytes: size });
            let mut blobs = self.contents.blobs.lock().unwrap();
            blobs.insert(blob, bytes.clone());
        }
        head
    }

    /// Do something when `bytes` are next asked for, before they are sent.
    pub fn before_sending(&self, bytes: &[u8], action: impl FnOnce() + Send + 'static) {
        let mut before = self.contents.before.lock().unwrap();
        before.insert(blob_of(bytes), Box::new(action));
    }

    /// Bytes of blobs sent since the last call.
    pub fn take_sent(&self) -> u64 {
        self.contents.sent.swap(0, Ordering::SeqCst)
    }

    /// Requests for blobs since the last call.
    pub fn take_requests(&self) -> u64 {
        self.contents.requests.swap(0, Ordering::SeqCst)
    }

    /// What the machine `reader`, which keeps its files in `root`, sees of `heads`.
    pub fn seen_by(&self, reader: &str, root: &Path, shown: &Shown, heads: &[Head]) -> Depot {
        let target = SyncTarget {
            url: self.url.clone(),
            token: "token".into(),
            machine: reader.into(),
        };
        let client = DepotClient::new(&target);
        let cache = root.join("sync").join("cache");
        let pages = Pages::open(client.clone(), &cache, heads);
        let snapshot = Snapshot {
            heads: heads.to_vec(),
            removed: Default::default(),
        };
        Depot {
            client,
            cache,
            pages: Arc::new(pages),
            paths: Paths::new(Some(root.to_path_buf())).unwrap(),
            raw_snapshot: snapshot.clone(),
            snapshot,
            locked: HashMap::new(),
            this_machine: reader.into(),
            shown: shown.clone(),
            indexes: OnceLock::new(),
            catalog: OnceLock::new(),
        }
    }
}

fn blob_of(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))[..32].to_string()
}

async fn read(
    State(contents): State<Arc<Contents>>,
    Route((_, blob, part)): Route<(String, String, u64)>,
    headers: HeaderMap,
) -> (StatusCode, Vec<u8>) {
    let range = headers["range"].to_str().unwrap().to_string();
    contents.requests.fetch_add(1, Ordering::SeqCst);
    // Actions make requests of their own.
    let sent = tokio::task::spawn_blocking(move || {
        let action = contents.before.lock().unwrap().remove(&blob);
        if let Some(action) = action {
            action();
        }
        let (start, end) = range.trim_start_matches("bytes=").split_once('-').unwrap();
        let base = (part * memex_depot::PART_BYTES) as usize;
        let at = |position: &str| base + position.parse::<usize>().unwrap();
        let blobs = contents.blobs.lock().unwrap();
        let bytes = blobs.get(&blob)?[at(start)..=at(end)].to_vec();
        let count = bytes.len() as u64;
        contents.sent.fetch_add(count, Ordering::SeqCst);
        Some(bytes)
    });
    match sent.await.unwrap() {
        Some(bytes) => (StatusCode::PARTIAL_CONTENT, bytes),
        None => (StatusCode::NOT_FOUND, Vec::new()),
    }
}
