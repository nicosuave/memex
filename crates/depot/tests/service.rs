use futures_executor::block_on;
use memex_depot::*;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ops::Range;

const SECRET: &[u8] = b"0123456789abcdef0123456789abcdef";
const HOUR: u64 = 60 * 60 * 1000;

#[derive(Default)]
struct Memory(RefCell<BTreeMap<String, Vec<u8>>>);

impl Store for Memory {
    type Error = String;
    async fn get(&self, key: &str, range: Option<Range<u64>>) -> Result<Option<Vec<u8>>, String> {
        Ok(self.0.borrow().get(key).map(|body| match range {
            Some(range) => body[range.start as usize..range.end as usize].to_vec(),
            None => body.clone(),
        }))
    }
    async fn create(&self, key: &str, body: Vec<u8>) -> Result<bool, String> {
        let mut objects = self.0.borrow_mut();
        let free = !objects.contains_key(key);
        if free {
            objects.insert(key.into(), body);
        }
        Ok(free)
    }
    async fn list(&self, prefix: &str) -> Result<Vec<(String, u64)>, String> {
        let objects = self.0.borrow();
        Ok(objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, body)| (key.clone(), body.len() as u64))
            .collect())
    }
    async fn delete(&self, key: &str) -> Result<(), String> {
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
    let authorization = format!("Bearer {token}");
    block_on(depot.handle(Request {
        method,
        path,
        authorization: Some(&authorization),
        range: None,
        body: body.to_vec(),
        now_ms: now,
    }))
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
    assert_eq!(commit(&head("laptop", 1, &[("a", 4)])), 409, "no parts yet");
    call(
        &depot,
        &full,
        Method::Put,
        "/v1/blobs/laptop/a/0",
        b"dat",
        0,
    );
    assert_eq!(commit(&head("laptop", 1, &[("a", 4)])), 409, "short part");
    call(
        &depot,
        &full,
        Method::Put,
        "/v1/blobs/laptop/b/0",
        b"data",
        0,
    );
    assert_eq!(commit(&head("laptop", 2, &[("b", 4)])), 409, "skips one");
    assert_eq!(commit(&head("laptop", 1, &[("b", 4)])), 200);
    assert_eq!(commit(&head("laptop", 1, &[("b", 4)])), 409, "replayed");
    assert_eq!(commit(&head("desktop", 2, &[("b", 4)])), 400);
}

#[test]
fn dropped_blobs_outlive_running_searches_then_are_deleted() {
    let depot = depot();
    let full = token(Scope::Full, "laptop");
    for blob in ["a", "b"] {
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
            .contains_key("blobs/laptop/a/00000000")
    };
    commit(1, "a", 0);
    commit(2, "b", HOUR);
    commit(3, "b", 2 * HOUR - 1);
    assert!(has_a());
    commit(4, "b", 2 * HOUR);
    assert!(!has_a());
    let snapshot = call(&depot, &full, Method::Get, "/v1/snapshot", b"", 0);
    let snapshot: Snapshot = serde_json::from_slice(&snapshot.body).unwrap();
    assert_eq!(snapshot.heads.len(), 1);
    assert_eq!(snapshot.heads[0].generation, 4);
    assert_eq!(depot.store.list_heads(), 2);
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
            &format!("/v1/blobs/{machine}/a/0"),
            b"data",
            now,
        );
        let path = format!("/v1/heads/{machine}");
        let body = head(machine, generation, &[("a", 4)]);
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
        (0, 0, 2)
    );

    // s2 comes back with the same content before its old blobs expire.
    publish("s2", 1, 40);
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
    assert_eq!(put("/v1/blobs/laptop/abandoned/0", b"data"), 200);
    for generation in 1..=16 {
        if generation == 16 {
            let objects = depot.store.0.borrow();
            assert!(
                objects
                    .keys()
                    .any(|key| key.starts_with("blobs/laptop/abandoned/"))
            );
        }
        let blob = format!("b{generation}");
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
    assert!(!has("abandoned"));
    assert!(has("b16"), "in use");
    assert!(has("b15"), "a running search may still read it");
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
            &format!("/v1/blobs/{machine}/a/0"),
            b"data",
            0,
        );
        let path = format!("/v1/heads/{machine}");
        call(
            &depot,
            &full,
            Method::Put,
            &path,
            &head(machine, 1, &[("a", 4)]),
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
    assert_eq!(keys.len(), 2);
    assert!(keys.iter().all(|key| key.contains("/laptop-2/")));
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
