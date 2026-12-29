use futures_executor::block_on;
use memex_depot::*;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::ops::Range;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

const SECRET: &[u8] = b"0123456789abcdef0123456789abcdef";
const HOUR: u64 = 60 * 60 * 1000;

#[derive(Default)]
struct Memory(
    RefCell<BTreeMap<String, Vec<u8>>>,
    /// The next operation to hold up once, such as `list heads/`.
    RefCell<Option<String>>,
    /// Creating and deleting anything below this fails.
    RefCell<Option<String>>,
);

impl Memory {
    async fn pause(&self, operation: &str, key: &str) {
        let here = format!("{operation} {key}");
        if self.1.borrow().as_ref() != Some(&here) {
            return;
        }
        self.1.take();
        let mut held = false;
        poll_fn(|_| {
            if std::mem::replace(&mut held, true) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    fn check(&self, key: &str) -> Result<(), String> {
        match &*self.2.borrow() {
            Some(prefix) if key.starts_with(prefix) => Err("the disk is on fire".into()),
            _ => Ok(()),
        }
    }

    fn has(&self, prefix: &str) -> bool {
        self.count(prefix) > 0
    }

    fn count(&self, prefix: &str) -> usize {
        let objects = self.0.borrow();
        objects.keys().filter(|key| key.starts_with(prefix)).count()
    }
}

impl Store for Memory {
    type Error = String;
    async fn get(&self, key: &str, range: Option<Range<u64>>) -> Result<Option<Vec<u8>>, String> {
        Ok(self.0.borrow().get(key).map(|body| match range {
            Some(range) => body[range.start as usize..range.end as usize].to_vec(),
            None => body.clone(),
        }))
    }
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<bool, String> {
        self.pause("create", key).await;
        self.check(key)?;
        let mut objects = self.0.borrow_mut();
        let free = !objects.contains_key(key);
        if free {
            objects.insert(key.into(), body);
        }
        Ok(free)
    }
    async fn list(&self, prefix: &str) -> Result<Vec<(String, u64)>, String> {
        let found = self
            .0
            .borrow()
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, body)| (key.clone(), body.len() as u64))
            .collect();
        self.pause("list", prefix).await;
        Ok(found)
    }
    async fn delete(&self, key: &str) -> Result<(), String> {
        self.check(key)?;
        self.0.borrow_mut().remove(key);
        Ok(())
    }
    async fn persist(&self) -> Result<(), String> {
        Ok(())
    }
}

fn depot() -> Depot<Memory> {
    Depot {
        store: Memory::default(),
        secret: SECRET.to_vec(),
    }
}

fn token(scope: Scope, machine: &str) -> String {
    let claims = Claims {
        scope,
        machine: machine.into(),
        expires_at_ms: None,
    };
    mint(SECRET, &claims).unwrap()
}

fn call(
    depot: &Depot<Memory>,
    token: &str,
    method: Method,
    path: &str,
    body: &[u8],
    now: u64,
) -> Reply {
    block_on(send(depot, token, method, path, body, now))
}

async fn send(
    depot: &Depot<Memory>,
    token: &str,
    method: Method,
    path: &str,
    body: &[u8],
    now: u64,
) -> Reply {
    let authorization = format!("Bearer {token}");
    let request = Request {
        method,
        path,
        authorization: Some(&authorization),
        range: None,
        body: body.to_vec(),
        now_ms: now,
    };
    depot.handle(request).await
}

/// Handle a request up to `point`, where its server stalls. Block on the result to let it go on.
fn stall<'a>(
    depot: &'a Depot<Memory>,
    point: &str,
    request: impl Future<Output = Reply> + 'a,
) -> Pin<Box<dyn Future<Output = Reply> + 'a>> {
    let mut request: Pin<Box<dyn Future<Output = Reply> + 'a>> = Box::pin(request);
    depot.store.1.replace(Some(point.into()));
    let mut context = Context::from_waker(Waker::noop());
    assert!(request.as_mut().poll(&mut context).is_pending(), "{point}");
    request
}

/// Upload a blob of four bytes.
fn upload(depot: &Depot<Memory>, machine: &str, blob: &str, now: u64) {
    let token = token(Scope::Push, machine);
    let path = format!("/v1/blobs/{machine}/{blob}/0");
    let reply = call(depot, &token, Method::Put, &path, b"data", now);
    assert_eq!(reply.status, 200);
}

/// Publish a head that uses only `blob`.
fn commit(depot: &Depot<Memory>, machine: &str, generation: u64, blob: &str, now: u64) -> u16 {
    let token = token(Scope::Push, machine);
    let path = format!("/v1/heads/{machine}");
    let body = head(machine, generation, &[(blob, 4)]);
    call(depot, &token, Method::Put, &path, &body, now).status
}

fn commit_fold(depot: &Depot<Memory>, generation: u64, origins: &[(&str, u64, u64)], now: u64) {
    let (token, body) = (token(Scope::Full, "laptop"), fold(generation, origins));
    let reply = call(depot, &token, Method::Put, "/v1/heads/folds", &body, now);
    assert_eq!(reply.status, 200);
}

fn clean_up(depot: &Depot<Memory>, token: &str, path: &str, now: u64) -> u16 {
    call(depot, token, Method::Delete, path, b"", now).status
}

fn snapshot(depot: &Depot<Memory>) -> BTreeMap<String, u64> {
    let token = token(Scope::Full, "laptop");
    let reply = call(depot, &token, Method::Get, "/v1/snapshot", b"", 0);
    let snapshot: Snapshot = serde_json::from_slice(&reply.body).unwrap();
    let heads = snapshot.heads.into_iter();
    heads.map(|head| (head.machine, head.generation)).collect()
}

fn head(machine: &str, generation: u64, blobs: &[(&str, u64)]) -> Vec<u8> {
    let head = Head {
        machine: machine.into(),
        generation,
        blobs: blobs
            .iter()
            .map(|(id, bytes)| (id.to_string(), Blob { bytes: *bytes }))
            .collect(),
        ..Head::default()
    };
    serde_json::to_vec(&head).unwrap()
}

#[test]
fn a_sandbox_token_publishes_only_its_machines_and_reads_nothing() {
    let depot = depot();
    let sandbox = token(Scope::Push, "sandbox-*");
    let put = |path: &str| call(&depot, &sandbox, Method::Put, path, b"data", 0).status;
    assert_eq!(put("/v1/blobs/sandbox-1/a/0"), 200);
    assert_eq!(put("/v1/blobs/laptop/a/0"), 403);
    let get = |path: &str| call(&depot, &sandbox, Method::Get, path, b"", 0).status;
    assert_eq!(get("/v1/snapshot"), 403);
    assert_eq!(get("/v1/blobs/sandbox-1/a/0"), 403);
    let removed = call(&depot, &sandbox, Method::Delete, "/v1/heads/laptop", b"", 0);
    assert_eq!(removed.status, 403);
}

#[test]
fn the_depot_says_which_machines_are_trusted() {
    let depot = depot();
    let commit = |scope: Scope, machine: &str| {
        let claimed = Head {
            machine: machine.into(),
            generation: 1,
            trusted: true,
            ..Head::default()
        };
        let path = format!("/v1/heads/{machine}");
        let body = serde_json::to_vec(&claimed).unwrap();
        let reply = call(&depot, &token(scope, machine), Method::Put, &path, &body, 0);
        serde_json::from_slice::<Head>(&reply.body).unwrap().trusted
    };
    assert!(commit(Scope::Full, "laptop"));
    assert!(!commit(Scope::Push, "sandbox"), "whatever it claims");
}

#[test]
fn forged_and_expired_tokens_are_refused() {
    let claims = Claims {
        scope: Scope::Read,
        machine: "*".into(),
        expires_at_ms: Some(100),
    };
    let token = mint(SECRET, &claims).unwrap();
    assert_eq!(verify(SECRET, &token, 99).unwrap(), claims);
    assert!(verify(SECRET, &token, 100).is_err());
    assert!(verify(b"another-secret-another-secret-32", &token, 0).is_err());
    let other = mint(
        SECRET,
        &Claims {
            scope: Scope::Full,
            ..claims
        },
    )
    .unwrap();
    let spliced = format!(
        "mxd1.{}.{}",
        other.split('.').nth(1).unwrap(),
        token.split('.').nth(2).unwrap()
    );
    assert!(verify(SECRET, &spliced, 0).is_err());
    assert!(verify(b"short", &token, 0).is_err());
}

#[test]
fn a_head_commits_only_after_its_parts_and_only_in_order() {
    let depot = depot();
    let full = token(Scope::Full, "laptop");
    let commit = |body: &[u8]| call(&depot, &full, Method::Put, "/v1/heads/laptop", body, 0).status;
    assert_eq!(
        commit(&head("laptop", 1, &[("1-a", 4)])),
        409,
        "no parts yet"
    );
    call(
        &depot,
        &full,
        Method::Put,
        "/v1/blobs/laptop/1-a/0",
        b"dat",
        0,
    );
    assert_eq!(commit(&head("laptop", 1, &[("1-a", 4)])), 409, "short part");
    call(
        &depot,
        &full,
        Method::Put,
        "/v1/blobs/laptop/1-b/0",
        b"data",
        0,
    );
    assert_eq!(commit(&head("laptop", 2, &[("1-b", 4)])), 409, "skips one");
    assert_eq!(commit(&head("laptop", 1, &[("1-b", 4)])), 200);
    assert_eq!(commit(&head("laptop", 1, &[("1-b", 4)])), 409, "replayed");
    assert_eq!(commit(&head("desktop", 2, &[("1-b", 4)])), 400);
}

#[test]
fn dropped_blobs_outlive_running_searches_then_are_deleted() {
    let depot = depot();
    let full = token(Scope::Full, "laptop");
    for blob in ["1-a", "2-b"] {
        let path = format!("/v1/blobs/laptop/{blob}/0");
        call(&depot, &full, Method::Put, &path, b"data", 0);
    }
    let commit = |generation, blob, now| {
        let body = head("laptop", generation, &[(blob, 4)]);
        assert_eq!(
            call(&depot, &full, Method::Put, "/v1/heads/laptop", &body, now).status,
            200
        );
    };
    let has_a = || {
        depot
            .store
            .0
            .borrow()
            .contains_key("blobs/laptop/1-a/00000000")
    };
    commit(1, "1-a", 0);
    commit(2, "2-b", HOUR);
    commit(3, "2-b", 2 * HOUR - 1);
    assert!(has_a());
    commit(4, "2-b", 2 * HOUR);
    assert!(!has_a());
    let snapshot = call(&depot, &full, Method::Get, "/v1/snapshot", b"", 0);
    let snapshot: Snapshot = serde_json::from_slice(&snapshot.body).unwrap();
    assert_eq!(snapshot.heads.len(), 1);
    assert_eq!(snapshot.heads[0].generation, 4);
    assert_eq!(depot.store.list_heads(), 2);

    // What later heads keep using stays, however long that is.
    commit(5, "2-b", 4 * HOUR);
    commit(6, "2-b", 6 * HOUR);
    assert_eq!(clean_up(&depot, &full, "/v1/retired", 8 * HOUR), 200);
    assert!(depot.store.has("blobs/laptop/2-b/"));
}

fn fold(generation: u64, origins: &[(&str, u64, u64)]) -> Vec<u8> {
    let folds = vec![Fold {
        origins: origins
            .iter()
            .map(|&(machine, generation, committed_at_ms)| Origin {
                machine: machine.into(),
                generation,
                committed_at_ms,
                trusted: false,
                docs: 1,
            })
            .collect(),
        ..Fold::default()
    }];
    let head = Head {
        machine: FOLDS.into(),
        generation,
        folds,
        ..Head::default()
    };
    serde_json::to_vec(&head).unwrap()
}

#[test]
fn folding_replaces_unchanged_heads_and_keeps_blobs_still_in_use() {
    let depot = depot();
    let (sandbox, full) = (token(Scope::Push, "s*"), token(Scope::Full, "laptop"));
    let keys = |prefix: &str| {
        let objects = depot.store.0.borrow();
        objects.keys().filter(|key| key.starts_with(prefix)).count()
    };
    let publish = |machine: &str, generation, now| {
        call(
            &depot,
            &sandbox,
            Method::Put,
            &format!("/v1/blobs/{machine}/{generation}-a/0"),
            b"data",
            now,
        );
        let path = format!("/v1/heads/{machine}");
        let body = head(machine, generation, &[(&format!("{generation}-a"), 4)]);
        assert_eq!(
            call(&depot, &sandbox, Method::Put, &path, &body, now).status,
            200
        );
    };
    let commit = |token: &str, body: &[u8], now| {
        call(&depot, token, Method::Put, "/v1/heads/folds", body, now).status
    };
    publish("s1", 1, 10);
    publish("s2", 1, 10);
    publish("s3", 1, 10);
    // s3 publishes again after the fold read it.
    publish("s3", 2, 20);
    let folded = [("s1", 1, 10), ("s2", 1, 10), ("s3", 1, 10)];
    assert_eq!(
        commit(&sandbox, &fold(1, &folded), 30),
        403,
        "sandboxes cannot fold"
    );
    assert_eq!(commit(&full, &fold(1, &folded), 30), 200);
    assert_eq!(
        (keys("heads/s1/"), keys("heads/s2/"), keys("heads/s3/")),
        (1, 1, 2),
        "a mark where the next number would have been"
    );

    // s2 comes back with the same content before its old blobs expire.
    publish("s2", 3, 40);
    assert_eq!(commit(&full, &fold(2, &folded), HOUR + 30), 200);
    assert_eq!(
        (keys("blobs/s1/"), keys("blobs/s2/"), keys("blobs/s3/")),
        (0, 1, 1)
    );

    // Removal is remembered until no fold mentions the machine.
    let path = "/v1/heads/s1";
    let shared = "/v1/heads/folds";
    let other = token(Scope::Push, "other");
    let now = HOUR + 50;
    assert_eq!(
        call(&depot, &full, Method::Delete, shared, b"", now).status,
        400
    );
    assert_eq!(
        call(&depot, &other, Method::Delete, path, b"", now).status,
        403
    );
    assert_eq!(
        call(&depot, &full, Method::Delete, path, b"", now).status,
        200
    );
    let snapshot = call(&depot, &full, Method::Get, "/v1/snapshot", b"", 0);
    let snapshot: Snapshot = serde_json::from_slice(&snapshot.body).unwrap();
    assert_eq!(snapshot.removed.get("s1"), Some(&(HOUR + 50)));
    assert_eq!(commit(&full, &fold(3, &folded[1..]), HOUR + 60), 200);
    assert_eq!(keys("removed/"), 0);
}

#[test]
fn abandoned_uploads_are_swept_eventually() {
    let depot = depot();
    let push = token(Scope::Push, "laptop");
    let put = |path: &str, body: &[u8]| call(&depot, &push, Method::Put, path, body, 0).status;
    assert_eq!(put("/v1/blobs/laptop/1-abandoned/0", b"data"), 200);
    for generation in 1..=16 {
        if generation == 16 {
            let objects = depot.store.0.borrow();
            assert!(
                objects
                    .keys()
                    .any(|key| key.starts_with("blobs/laptop/1-abandoned/"))
            );
        }
        let blob = format!("{generation}-b");
        assert_eq!(put(&format!("/v1/blobs/laptop/{blob}/0"), b"data"), 200);
        assert_eq!(
            put(
                "/v1/heads/laptop",
                &head("laptop", generation, &[(&blob, 4)])
            ),
            200
        );
    }
    let objects = depot.store.0.borrow();
    let has = |blob: &str| {
        let prefix = format!("blobs/laptop/{blob}/");
        objects.keys().any(|key| key.starts_with(&prefix))
    };
    assert!(!has("1-abandoned"));
    assert!(has("16-b"), "in use");
    assert!(has("15-b"), "a running search may still read it");
}

#[test]
fn removing_a_machine_leaves_the_others() {
    let depot = depot();
    for machine in ["laptop", "laptop-2"] {
        let full = token(Scope::Full, machine);
        call(
            &depot,
            &full,
            Method::Put,
            &format!("/v1/blobs/{machine}/1-a/0"),
            b"data",
            0,
        );
        let path = format!("/v1/heads/{machine}");
        call(
            &depot,
            &full,
            Method::Put,
            &path,
            &head(machine, 1, &[("1-a", 4)]),
            0,
        );
    }
    call(
        &depot,
        &token(Scope::Full, "laptop"),
        Method::Delete,
        "/v1/heads/laptop",
        b"",
        0,
    );
    let mut keys: Vec<_> = depot.store.0.borrow().keys().cloned().collect();
    keys.retain(|key| !key.starts_with("removed/"));
    keys.retain(|key| !key.contains("/laptop-2/"));
    assert_eq!(keys, ["heads/laptop/00000000000000000002"], "only a mark");
    assert_eq!(depot.store.count("heads/laptop-2/"), 1);
    assert_eq!(depot.store.count("blobs/laptop-2/"), 1);

    // It can come back, but never under a number that someone may still be deleting.
    let push = token(Scope::Push, "laptop");
    let reply = call(&depot, &push, Method::Get, "/v1/heads/laptop", b"", 0);
    let previous: Head = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!((previous.generation, previous.blobs.len()), (2, 0));
    upload(&depot, "laptop", "3-a", 0);
    assert_eq!(commit(&depot, "laptop", 1, "3-a", 0), 409);
    assert_eq!(commit(&depot, "laptop", 3, "3-a", 0), 200);
}

#[test]
fn a_slow_sweep_spares_what_a_later_head_uses() {
    let depot = depot();
    for generation in 1..=15 {
        let blob = format!("{generation}-b");
        upload(&depot, "laptop", &blob, 0);
        assert_eq!(commit(&depot, "laptop", generation, &blob, 0), 200);
    }
    upload(&depot, "laptop", "16-b", 0);
    upload(&depot, "laptop", "17-b", 0);
    let push = token(Scope::Push, "laptop");
    let body = head("laptop", 16, &[("16-b", 4)]);
    let sixteenth = send(&depot, &push, Method::Put, "/v1/heads/laptop", &body, 0);
    // It has seen that nothing uses 17-b.
    let sixteenth = stall(&depot, "list blobs/laptop/", sixteenth);
    assert_eq!(commit(&depot, "laptop", 17, "17-b", 0), 200);
    assert_eq!(block_on(sixteenth).status, 200);
    assert!(depot.store.has("blobs/laptop/17-b/"));

    // What makes that safe: nothing can start to be used once its generation has passed.
    upload(&depot, "laptop", "3-late", 0);
    assert_eq!(commit(&depot, "laptop", 18, "3-late", 0), 400);
    assert_eq!(commit(&depot, "laptop", 18, "15-b", 0), 400);
    assert_eq!(commit(&depot, "laptop", 18, "17-b", 0), 200);
}

#[test]
fn a_push_that_lost_cannot_take_the_place_of_a_deleted_head() {
    let depot = depot();
    upload(&depot, "laptop", "1-a", 0);
    assert_eq!(commit(&depot, "laptop", 1, "1-a", 0), 200);
    upload(&depot, "laptop", "2-slow", 0);
    upload(&depot, "laptop", "2-fast", 0);
    let push = token(Scope::Push, "laptop");
    let body = head("laptop", 2, &[("2-slow", 4)]);
    let slow = send(&depot, &push, Method::Put, "/v1/heads/laptop", &body, 0);
    let slow = stall(&depot, "create heads/laptop/00000000000000000002", slow);
    for generation in 2..=4 {
        assert_eq!(commit(&depot, "laptop", generation, "2-fast", 0), 200);
    }
    assert!(!depot.store.has("heads/laptop/00000000000000000002"));
    assert_eq!(block_on(slow).status, 409);
    assert_eq!(snapshot(&depot)["laptop"], 4);
    assert_eq!(clean_up(&depot, &push, "/v1/retired/laptop", HOUR), 200);
    assert!(depot.store.has("blobs/laptop/2-fast/"));
    assert!(!depot.store.has("blobs/laptop/2-slow/"));
    assert_eq!(depot.store.count("heads/laptop/"), 1);
}

#[test]
fn a_push_cannot_keep_using_blobs_that_were_folded_meanwhile() {
    let depot = depot();
    upload(&depot, "s1", "1-a", 0);
    assert_eq!(commit(&depot, "s1", 1, "1-a", 10), 200);
    let (push, full) = (token(Scope::Push, "s1"), token(Scope::Full, "laptop"));
    let body = head("s1", 2, &[("1-a", 4)]);
    let slow = send(&depot, &push, Method::Put, "/v1/heads/s1", &body, 20);
    let slow = stall(&depot, "create heads/s1/00000000000000000002", slow);
    commit_fold(&depot, 1, &[("s1", 1, 10)], 20);
    assert_eq!(block_on(slow).status, 409);

    // Nothing else has to be published for the blobs of folded machines to go.
    assert_eq!(clean_up(&depot, &full, "/v1/retired", HOUR + 19), 200);
    assert!(
        depot.store.has("blobs/s1/1-a/"),
        "a search may be reading it"
    );
    assert_eq!(clean_up(&depot, &full, "/v1/retired", HOUR + 20), 200);
    assert!(!depot.store.has("blobs/s1/"));
    assert_eq!(commit(&depot, "s1", 3, "1-a", HOUR + 30), 400);
    upload(&depot, "s1", "3-a", HOUR + 30);
    assert_eq!(commit(&depot, "s1", 3, "3-a", HOUR + 30), 200);
}

#[test]
fn a_head_that_could_not_be_deleted_after_a_fold_is_deleted_later() {
    let origins = [("s1", 1, 10)];
    let folded = |failing: &str| {
        let depot = depot();
        upload(&depot, "s1", "1-a", 0);
        assert_eq!(commit(&depot, "s1", 1, "1-a", 10), 200);
        depot.store.2.replace(Some(failing.into()));
        commit_fold(&depot, 1, &origins, 20);
        assert!(depot.store.has("heads/s1/00000000000000000001"));
        depot.store.2.take();
        depot
    };
    let full = token(Scope::Full, "laptop");
    for failing in ["heads/s1/", "heads/s1/00000000000000000001"] {
        // By the next fold, or by a cleanup that publishes nothing.
        let depot = folded(failing);
        commit_fold(&depot, 2, &origins, 30);
        assert!(!snapshot(&depot).contains_key("s1"));

        let depot = folded(failing);
        assert_eq!(clean_up(&depot, &full, "/v1/retired", 30), 200);
        assert_eq!(snapshot(&depot), BTreeMap::from([("folds".into(), 1)]));
        assert!(!depot.store.has("heads/s1/00000000000000000001"));
        assert!(
            depot.store.has("blobs/s1/1-a/"),
            "a search may be reading it"
        );
        assert_eq!(clean_up(&depot, &full, "/v1/retired", HOUR + 30), 200);
        assert!(!depot.store.has("blobs/s1/"));
    }
}

#[test]
fn unused_files_go_without_another_commit() {
    let depot = depot();
    for (generation, blob) in [(1, "1-a"), (2, "2-b")] {
        upload(&depot, "laptop", blob, 0);
        assert_eq!(commit(&depot, "laptop", generation, blob, 0), 200);
    }
    upload(&depot, "laptop", "2-abandoned", 0);
    upload(&depot, "laptop", "3-under-way", 0);
    let push = token(Scope::Push, "laptop");
    let clean = |now| {
        assert_eq!(clean_up(&depot, &push, "/v1/retired/laptop", now), 200);
        ["1-a", "2-b", "2-abandoned", "3-under-way"]
            .map(|blob| depot.store.has(&format!("blobs/laptop/{blob}/")))
    };
    assert_eq!(clean(HOUR - 1), [true, true, false, true]);
    assert_eq!(depot.store.count("heads/laptop/"), 2);
    assert_eq!(clean(HOUR), [false, true, false, true]);
    assert_eq!(depot.store.count("heads/laptop/"), 1);
    assert_eq!(snapshot(&depot)["laptop"], 2, "nothing was published");

    let other = token(Scope::Push, "other");
    assert_eq!(clean_up(&depot, &other, "/v1/retired/laptop", HOUR), 403);
    assert_eq!(clean_up(&depot, &push, "/v1/retired", HOUR), 403);
}

#[test]
fn manifest_folds_close_sources_and_reject_mixed_plaintext() {
    use memex_depot::{FOLDS, FoldedOrigin};

    let depot = depot();
    let sandbox = token(Scope::Push, "sandbox");
    let full = token(Scope::Full, "laptop");

    // A head mixing `manifest` with plaintext `meta` is refused.
    let mixed = Head {
        machine: "sandbox".into(),
        generation: 1,
        meta: serde_json::json!({ "segments": [] }),
        manifest: Some("mxm1.opaque".into()),
        ..Head::default()
    };
    let reply = call(
        &depot,
        &sandbox,
        Method::Put,
        "/v1/heads/sandbox",
        &serde_json::to_vec(&mixed).unwrap(),
        10,
    );
    assert_eq!(reply.status, 400);

    // Commit an encrypted sandbox head, then fold it via `manifest` + `folded_origins`.
    upload(&depot, "sandbox", "1-a", 10);
    let sandbox_head = Head {
        machine: "sandbox".into(),
        generation: 1,
        blobs: [("1-a".to_string(), Blob { bytes: 4 })].into(),
        manifest: Some("mxm1.sandbox".into()),
        ..Head::default()
    };
    let reply = call(
        &depot,
        &sandbox,
        Method::Put,
        "/v1/heads/sandbox",
        &serde_json::to_vec(&sandbox_head).unwrap(),
        10,
    );
    assert_eq!(reply.status, 200);

    let put = call(
        &depot,
        &full,
        Method::Put,
        &format!("/v1/blobs/{FOLDS}/1-f/0"),
        b"data",
        20,
    );
    assert_eq!(put.status, 200);
    let fold_head = Head {
        machine: FOLDS.into(),
        generation: 1,
        blobs: [("1-f".to_string(), Blob { bytes: 4 })].into(),
        manifest: Some("mxm1.folds".into()),
        folded_origins: vec![FoldedOrigin {
            machine: "sandbox".into(),
            generation: 1,
            committed_at_ms: 10,
        }],
        ..Head::default()
    };
    let reply = call(
        &depot,
        &full,
        Method::Put,
        &format!("/v1/heads/{FOLDS}"),
        &serde_json::to_vec(&fold_head).unwrap(),
        20,
    );
    assert_eq!(reply.status, 200);
    // The folded sandbox head was closed, and its retired blob is cleaned up after grace.
    assert!(!snapshot(&depot).contains_key("sandbox"));
    assert_eq!(clean_up(&depot, &full, "/v1/retired", HOUR + 25), 200);
    assert!(!depot.store.has("blobs/sandbox/"));
}

impl Memory {
    fn list_heads(&self) -> usize {
        let objects = self.0.borrow();
        objects
            .keys()
            .filter(|key| key.starts_with("heads/"))
            .count()
    }
}
