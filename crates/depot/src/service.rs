use crate::model::{
    FOLDS, FileSpan, Head, PART_BYTES, RETIRED_GRACE_MS, Retired, Snapshot, generation_of,
    part_count, part_len, valid_name,
};
use crate::{Claims, Scope, Store, verify};
use futures_util::future::join_all;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

const MAX_HEAD_BYTES: usize = 8 * 1024 * 1024;
const PARALLEL_READS: usize = 32;
/// How often a commit also looks for abandoned uploads, which costs some listings.
const SWEEP_GENERATIONS: u64 = 16;
/// Stored in place of a head to end a machine's sequence of them, when it is removed or folded.
/// A push that was still under way finds its generation taken, and the next one continues the
/// numbers. Listings show sizes, and no head is this small, so nobody has to read it.
const CLOSED: &[u8] = b"closed";
/// Hosts limit how many storage operations one request may make.
const MAX_SWEPT: usize = 500;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Get,
    Put,
    Delete,
}

/// A host's HTTP request, reduced to what the depot looks at.
pub struct Request<'a> {
    pub method: Method,
    pub path: &'a str,
    /// The `Authorization` header.
    pub authorization: Option<&'a str>,
    /// The `Range` header.
    pub range: Option<&'a str>,
    pub body: Vec<u8>,
    pub now_ms: u64,
}

#[derive(Debug, PartialEq)]
pub struct Reply {
    pub status: u16,
    pub json: bool,
    pub body: Vec<u8>,
}

impl Reply {
    fn json(status: u16, value: &impl serde::Serialize) -> Self {
        Self {
            status,
            json: true,
            body: serde_json::to_vec(value).unwrap_or_default(),
        }
    }
    fn error(status: u16, message: impl std::fmt::Display) -> Self {
        Self::json(status, &serde_json::json!({ "error": message.to_string() }))
    }
}

type Answer = Result<Reply, Reply>;

pub struct Depot<S> {
    pub store: S,
    pub secret: Vec<u8>,
}

impl<S: Store> Depot<S> {
    pub async fn handle(&self, request: Request<'_>) -> Reply {
        match self.route(request).await {
            Ok(reply) | Err(reply) => reply,
        }
    }

    async fn route(&self, request: Request<'_>) -> Answer {
        let path: Vec<&str> = request.path.trim_matches('/').split('/').collect();
        if path == ["v1", "health"] && request.method == Method::Get {
            return Ok(Reply::json(200, &serde_json::json!({ "depot": 1 })));
        }
        let token = request
            .authorization
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or_else(|| Reply::error(401, "missing bearer token"))?;
        let claims = verify(&self.secret, token.trim(), request.now_ms)
            .map_err(|error| Reply::error(401, error))?;
        match (request.method, path.as_slice()) {
            (Method::Get, ["v1", "snapshot"]) => {
                readable(&claims)?;
                self.snapshot().await
            }
            (Method::Get, ["v1", "heads", machine]) => {
                pushable(&claims, machine)?;
                let latest = self.latest(machine).await?;
                let head = (latest.generation > 0).then(|| latest.or_empty(machine));
                Ok(Reply::json(200, &head))
            }
            (Method::Put, ["v1", "heads", machine]) => {
                pushable(&claims, machine)?;
                let trusted = claims.scope == Scope::Full;
                self.commit(machine, request.body, trusted, request.now_ms)
                    .await
            }
            (Method::Delete, ["v1", "heads", machine]) => {
                if *machine == FOLDS {
                    return Err(Reply::error(
                        400,
                        "remove the machines merged there instead",
                    ));
                }
                // A token that decides what is folded can already hide any machine.
                if claims.scope != Scope::Full || !valid_name(machine) {
                    pushable(&claims, machine)?;
                }
                self.remove(machine, request.now_ms).await
            }
            (Method::Delete, ["v1", "retired"]) => {
                if claims.scope != Scope::Full {
                    return Err(Reply::error(
                        403,
                        "this token cannot clean up every machine",
                    ));
                }
                self.sweep(None, request.now_ms).await
            }
            (Method::Delete, ["v1", "retired", machine]) => {
                pushable(&claims, machine)?;
                self.sweep(Some(machine), request.now_ms).await
            }
            (Method::Get, ["v1", "blobs", machine, blob]) => {
                pushable(&claims, machine)?;
                Ok(Reply::json(200, &self.parts(machine, blob).await?))
            }
            (Method::Put, ["v1", "blobs", machine, blob, part]) => {
                pushable(&claims, machine)?;
                let key = part_key(machine, blob, part)?;
                if request.body.is_empty() || request.body.len() as u64 > PART_BYTES {
                    return Err(Reply::error(413, "a part holds 1 byte to 8 MiB"));
                }
                let created = self
                    .store
                    .create(&key, request.body)
                    .await
                    .map_err(internal)?;
                Ok(Reply::json(200, &serde_json::json!({ "created": created })))
            }
            (Method::Get, ["v1", "blobs", machine, blob, part]) => {
                readable(&claims)?;
                let range = request.range.map(parse_range).transpose()?;
                let status = if range.is_some() { 206 } else { 200 };
                let body = self
                    .store
                    .get(&part_key(machine, blob, part)?, range)
                    .await
                    .map_err(internal)?
                    .ok_or_else(|| Reply::error(404, "no such part"))?;
                Ok(Reply {
                    status,
                    json: false,
                    body,
                })
            }
            _ => Err(Reply::error(404, "no such endpoint")),
        }
    }

    /// Every machine's newest head.
    async fn snapshot(&self) -> Answer {
        const ATTEMPTS: usize = 3;
        for attempt in 1..=ATTEMPTS {
            let (heads, vanished) = self.newest_heads().await?;
            // A vanished head may just have been folded, into a shared head newer than the one
            // read here. Listing again finds its records there.
            if vanished && attempt < ATTEMPTS {
                continue;
            }
            let removed = self.removed().await?;
            return Ok(Reply::json(200, &Snapshot { heads, removed }));
        }
        Err(Reply::error(503, "the depot is changing too quickly"))
    }

    /// Every machine's head, and whether any listed machine's was gone when it was read.
    async fn newest_heads(&self) -> Result<(Vec<Head>, bool), Reply> {
        let keys = self.list("heads/").await?;
        let live: Vec<_> = newest(&keys)
            .into_values()
            .filter(|slot| !slot.closed)
            .collect();
        let reads = live.iter().map(|slot| async move {
            match self.read_head(slot.key).await? {
                Some(head) => Ok(Some(head)),
                // Two commits landed since the listing.
                None => Ok(self.latest(slot.machine).await?.head),
            }
        });
        let heads: Vec<Head> = in_batches(reads).await?.into_iter().flatten().collect();
        let vanished = heads.len() < live.len();
        Ok((heads, vanished))
    }

    async fn removed(&self) -> Result<BTreeMap<String, u64>, Reply> {
        let keys = self.store.list("removed/").await.map_err(internal)?;
        // Later markers of the same machine replace earlier ones.
        Ok(keys
            .iter()
            .filter_map(|(key, _)| {
                let (machine, at) = key.strip_prefix("removed/")?.split_once('/')?;
                Some((machine.to_string(), at.parse().ok()?))
            })
            .collect())
    }

    async fn latest(&self, machine: &str) -> Result<Latest, Reply> {
        for _ in 0..3 {
            let keys = self.list(&format!("heads/{machine}/")).await?;
            let Some(slot) = newest(&keys).remove(machine) else {
                return Ok(Latest::default());
            };
            let generation = slot.generation;
            if slot.closed {
                let head = None;
                return Ok(Latest { generation, head });
            }
            if let Some(head) = self.read_head(slot.key).await? {
                let head = Some(head);
                return Ok(Latest { generation, head });
            }
        }
        Err(Reply::error(503, "head kept changing; retry"))
    }

    async fn list(&self, prefix: &str) -> Result<Vec<(String, u64)>, Reply> {
        self.store.list(prefix).await.map_err(internal)
    }

    /// Tries every key even if some fail.
    async fn delete_all(&self, keys: impl IntoIterator<Item = String>) -> Result<(), Reply> {
        let deletions = keys
            .into_iter()
            .map(|key| async move { self.store.delete(&key).await.map_err(internal) });
        in_batches(deletions).await.map(drop)
    }

    async fn read_head(&self, key: &str) -> Result<Option<Head>, Reply> {
        let Some(bytes) = self.store.get(key, None).await.map_err(internal)? else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| Reply::error(500, format!("unreadable head {key}: {error}")))
    }

    async fn parts(&self, machine: &str, blob: &str) -> Result<Vec<(u64, u64)>, Reply> {
        let prefix = blob_prefix(machine, blob)?;
        let keys = self.store.list(&prefix).await.map_err(internal)?;
        Ok(keys
            .iter()
            .filter_map(|(key, bytes)| Some((key[prefix.len()..].parse().ok()?, *bytes)))
            .collect())
    }

    async fn commit(&self, machine: &str, body: Vec<u8>, trusted: bool, now_ms: u64) -> Answer {
        if body.len() > MAX_HEAD_BYTES {
            return Err(Reply::error(413, "head too large"));
        }
        let mut head: Head =
            serde_json::from_slice(&body).map_err(|error| Reply::error(400, error))?;
        if head.machine != machine {
            return Err(Reply::error(400, "head names another machine"));
        }
        let previous = self.latest(machine).await?.or_empty(machine);
        let expected = previous.generation + 1;
        if head.generation != expected {
            return Err(Reply::error(
                409,
                format!("expected generation {expected}, got {}", head.generation),
            ));
        }
        if machine != FOLDS && (!head.folds.is_empty() || !head.folded_origins.is_empty()) {
            return Err(Reply::error(400, "only the shared head holds folds"));
        }
        if head.manifest.is_some()
            && (!head.meta.is_null()
                || !head.files.is_empty()
                || !head.data.is_empty()
                || !head.folds.is_empty())
        {
            return Err(Reply::error(
                400,
                "a head with a manifest must not also carry plaintext index fields",
            ));
        }
        for (name, span) in spans(&head) {
            let fits = head.blobs.get(&span.blob).is_some_and(|blob| {
                span.offset
                    .checked_add(span.bytes)
                    .is_some_and(|end| end <= blob.bytes)
            });
            if !fits {
                return Err(Reply::error(400, format!("{name} is outside its blob")));
            }
        }
        for (id, blob) in &head.blobs {
            if previous.blobs.get(id) == Some(blob) {
                continue;
            }
            if generation_of(id) != head.generation {
                return Err(Reply::error(
                    400,
                    format!("new blob {id} is not named for this generation"),
                ));
            }
            // A host may have lost parts it acknowledged but had not yet persisted.
            let parts = self.parts(machine, id).await?;
            let whole = (0..part_count(blob.bytes))
                .all(|part| parts.contains(&(part, part_len(blob.bytes, part))));
            if !whole {
                return Err(Reply::error(409, format!("blob {id} is incomplete")));
            }
        }

        let (mut expired, mut retired) = (Vec::new(), Vec::new());
        let dropped = previous
            .blobs
            .iter()
            .filter(|(id, _)| !head.blobs.contains_key(*id))
            .map(|(id, blob)| Retired {
                machine: None,
                blob: id.clone(),
                bytes: blob.bytes,
                at_ms: now_ms,
            });
        let folded = self.folded_heads(&head).await?;
        let replaced = folded.iter().flat_map(|source| {
            let current = source.blobs.iter().map(|(id, blob)| (id, blob.bytes));
            let retired = source
                .retired
                .iter()
                .map(|entry| (&entry.blob, entry.bytes));
            current.chain(retired).map(|(id, bytes)| Retired {
                machine: Some(source.machine.clone()),
                blob: id.clone(),
                bytes,
                at_ms: now_ms,
            })
        });
        for entry in previous
            .retired
            .iter()
            .cloned()
            .chain(dropped)
            .chain(replaced)
        {
            if entry.at_ms + RETIRED_GRACE_MS <= now_ms {
                expired.push(entry);
            } else {
                retired.push(entry);
            }
        }
        head.retired = retired;
        head.trusted = trusted;
        head.committed_at_ms = now_ms;

        // Parts first, so no durable head can name a part that was lost.
        self.store.persist().await.map_err(internal)?;
        let bytes = serde_json::to_vec(&head).map_err(|error| Reply::error(500, error))?;
        let key = head_key(machine, head.generation);
        if !self.store.create(&key, bytes).await.map_err(internal)? {
            return Err(Reply::error(409, "another push committed first"));
        }
        self.store.persist().await.map_err(internal)?;

        // Old heads are deleted, so this push may have filled the place of one after others had
        // moved on. The newest is never deleted, so it tells.
        let keys = self.list(&format!("heads/{machine}/")).await?;
        if newest(&keys)
            .get(machine)
            .is_none_or(|slot| slot.generation != head.generation)
        {
            return Err(Reply::error(409, "another push committed first"));
        }

        // The commit stands from here on. What cleanup fails to delete, a later sweep will.
        // The previous head stays for searches that listed it just before this commit.
        let old = slots(&keys).filter(|slot| slot.generation + 1 < head.generation);
        let _ = self.delete_all(old.map(|slot| slot.key.to_string())).await;
        let _ = self.close(&folded).await;
        let (foreign, own): (Vec<_>, Vec<_>) = expired
            .into_iter()
            .partition(|entry| entry.machine.is_some());
        let parts = own.iter().flat_map(|entry| {
            (0..part_count(entry.bytes))
                .filter_map(|part| part_key(machine, &entry.blob, &part.to_string()).ok())
        });
        let _ = self.delete_all(parts).await;
        if machine == FOLDS
            && (head.folds != previous.folds || head.folded_origins != previous.folded_origins)
        {
            let _ = self.forget_removals(&head).await;
        }
        if !foreign.is_empty() {
            let _ = self.sweep(None, now_ms).await;
        } else if head.generation.is_multiple_of(SWEEP_GENERATIONS) {
            let _ = self.sweep(Some(machine), now_ms).await;
        }
        Ok(Reply::json(200, &head))
    }

    /// Delete what nothing can use any more, of one machine or of all: retired blobs, uploads
    /// that were given up, old heads, and heads that were folded but could not be deleted then.
    ///
    /// Everything here can be out of date by the time of a deletion. That is safe, because a
    /// blob is deleted only if its generation has passed without its machine's head using it,
    /// and that cannot change any more: see [`crate::blob_name`].
    async fn sweep(&self, only: Option<&str>, now_ms: u64) -> Answer {
        let under = |kind: &str| match only {
            Some(machine) => format!("{kind}/{machine}/"),
            None => format!("{kind}/"),
        };
        let keys = self.list(&under("heads")).await?;
        let mut heads = newest(&keys);
        let live = heads.values().filter(|slot| !slot.closed);
        let reads =
            live.map(|slot| async move { Ok((slot.machine, self.read_head(slot.key).await?)) });
        let bodies: BTreeMap<&str, Head> = in_batches(reads)
            .await?
            .into_iter()
            .filter_map(|(machine, head)| Some((machine, head?)))
            .collect();
        if let (None, Some(shared)) = (only, bodies.get(FOLDS)) {
            let folded = bodies.values().filter(|head| holds(shared, head));
            self.close(&folded.cloned().collect::<Vec<_>>()).await?;
        }
        // An old head's place can be filled again by a push that lost. A head that is still the
        // newest after it was read never left its place, so it is the one that was committed.
        let again = self.list(&under("heads")).await?;
        let again = newest(&again);
        heads.retain(|machine, slot| {
            again
                .get(machine)
                .is_some_and(|now| now.generation == slot.generation)
                && (slot.closed || bodies.contains_key(machine))
        });

        let recent = |at_ms: u64| at_ms + RETIRED_GRACE_MS > now_ms;
        let mut used: BTreeSet<(&str, &str)> = BTreeSet::new();
        // Read after the listing, so it knows of every machine that was closed by then.
        let shared = self.latest(FOLDS).await?.head;
        for head in bodies.values().chain(&shared) {
            let machine = head.machine.as_str();
            used.extend(head.blobs.keys().map(|blob| (machine, blob.as_str())));
            let retired = head.retired.iter().filter(|entry| recent(entry.at_ms));
            used.extend(retired.map(|entry| {
                let owner = entry.machine.as_deref().unwrap_or(machine);
                (owner, entry.blob.as_str())
            }));
        }
        let old = slots(&keys).filter(|slot| {
            heads.get(slot.machine).is_some_and(|newest| {
                let previous_counts = bodies
                    .get(slot.machine)
                    .is_some_and(|head| recent(head.committed_at_ms));
                slot.generation + u64::from(previous_counts) < newest.generation
            })
        });
        let mut unused: Vec<String> = old.map(|slot| slot.key.to_string()).collect();
        for (key, _) in self.list(&under("blobs")).await? {
            let mut path = key.split('/').skip(1);
            let (Some(machine), Some(blob)) = (path.next(), path.next()) else {
                continue;
            };
            let passed = heads
                .get(machine)
                .is_some_and(|newest| generation_of(blob) <= newest.generation);
            if passed && !used.contains(&(machine, blob)) {
                unused.push(key);
            }
        }
        let more = unused.len() > MAX_SWEPT;
        unused.truncate(MAX_SWEPT);
        let deleted = unused.len();
        self.delete_all(unused).await?;
        Ok(Reply::json(
            200,
            &serde_json::json!({ "deleted": deleted, "more": more }),
        ))
    }

    /// The live heads whose exact contents `shared` holds as folds.
    async fn folded_heads(&self, shared: &Head) -> Result<Vec<Head>, Reply> {
        if shared.folds.is_empty() && shared.folded_origins.is_empty() {
            return Ok(Vec::new());
        }
        if origins(shared).any(|(machine, ..)| machine == FOLDS || !valid_name(machine)) {
            return Err(Reply::error(400, "invalid machine in a fold"));
        }
        let keys = self.list("heads/").await?;
        let newest = newest(&keys);
        let folded: BTreeSet<&str> = origins(shared)
            .filter(|(machine, generation, _)| {
                newest
                    .get(machine)
                    .is_some_and(|slot| !slot.closed && slot.generation == *generation)
            })
            .map(|(machine, ..)| newest[machine].key)
            .collect();
        let heads = in_batches(folded.into_iter().map(|key| self.read_head(key))).await?;
        Ok(heads
            .into_iter()
            .flatten()
            .filter(|head| holds(shared, head))
            .collect())
    }

    /// End the sequences of these heads and delete them, except where a newer one exists.
    async fn close(&self, heads: &[Head]) -> Result<(), Reply> {
        if heads.is_empty() {
            return Ok(());
        }
        let ends = heads.iter().map(|head| async move {
            let key = head_key(&head.machine, head.generation + 1);
            let created = self.store.create(&key, CLOSED.to_vec()).await;
            created.map(drop).map_err(internal)
        });
        let ended = in_batches(ends).await;
        // Before anything is deleted because of them.
        self.store.persist().await.map_err(internal)?;
        let deletions = heads.iter().map(|head| async move {
            let keys = self.list(&format!("heads/{}/", head.machine)).await?;
            let newest = newest(&keys).remove(head.machine.as_str());
            let Some(end) = newest.filter(|slot| slot.closed) else {
                return Ok(());
            };
            let old = slots(&keys).filter(|slot| slot.generation < end.generation);
            self.delete_all(old.map(|slot| slot.key.to_string())).await
        });
        in_batches(deletions).await?;
        ended.map(drop)
    }

    /// Drop the markers of removed machines that nothing folded mentions any more.
    async fn forget_removals(&self, head: &Head) -> Result<(), Reply> {
        let folded: BTreeSet<&str> = origins(head).map(|(machine, ..)| machine).collect();
        for (key, _) in self.store.list("removed/").await.map_err(internal)? {
            let machine = key.split('/').nth(1).unwrap_or_default();
            if !folded.contains(machine) {
                self.store.delete(&key).await.map_err(internal)?;
            }
        }
        Ok(())
    }

    /// Forget a machine and everything it uploaded, including unfinished uploads.
    async fn remove(&self, machine: &str, now_ms: u64) -> Answer {
        // First, so that records folded into the shared head disappear too.
        let marker = format!("removed/{machine}/{now_ms:020}");
        self.store
            .create(&marker, b"removed".to_vec())
            .await
            .map_err(internal)?;
        let blobs = format!("blobs/{machine}/");
        let mut end = None;
        for _ in 0..5 {
            let latest = self.latest(machine).await?;
            if latest.head.is_none() && latest.generation > 0 {
                end = Some(latest.generation);
                break;
            }
            if latest.generation == 0 && self.list(&blobs).await?.is_empty() {
                return Ok(Reply::json(200, &serde_json::json!({ "bytes": 0 })));
            }
            // Heads go first, so no search finds a head whose blobs are gone.
            self.close(&[latest.or_empty(machine)]).await?;
        }
        let Some(end) = end else {
            return Err(Reply::error(503, "the machine kept publishing; retry"));
        };
        // What an interrupted removal left. A push that comes after this one uses later numbers.
        let heads = self.list(&format!("heads/{machine}/")).await?;
        let mut unused: Vec<String> = slots(&heads)
            .filter(|slot| slot.generation < end)
            .map(|slot| slot.key.to_string())
            .collect();
        let mut removed = 0u64;
        for (key, bytes) in self.list(&blobs).await? {
            if generation_of(key.split('/').nth(2).unwrap_or_default()) <= end {
                removed += bytes;
                unused.push(key);
            }
        }
        self.delete_all(unused).await?;
        self.store.persist().await.map_err(internal)?;
        Ok(Reply::json(200, &serde_json::json!({ "bytes": removed })))
    }
}

/// Where a machine's sequence of heads stands.
#[derive(Default)]
struct Latest {
    /// Zero for a machine that never published.
    generation: u64,
    /// `None` too when the sequence was closed.
    head: Option<Head>,
}

impl Latest {
    /// What the next head replaces, which is nothing but a number once the sequence was closed.
    fn or_empty(self, machine: &str) -> Head {
        self.head.unwrap_or_else(|| Head {
            machine: machine.to_string(),
            generation: self.generation,
            ..Head::default()
        })
    }
}

/// The key of a head, taken apart.
#[derive(Clone, Copy)]
struct Slot<'a> {
    key: &'a str,
    machine: &'a str,
    generation: u64,
    closed: bool,
}

fn slots(keys: &[(String, u64)]) -> impl Iterator<Item = Slot<'_>> {
    keys.iter().filter_map(|(key, bytes)| {
        let (machine, generation) = key.strip_prefix("heads/")?.split_once('/')?;
        Some(Slot {
            key,
            machine,
            generation: generation.parse().ok()?,
            closed: *bytes == CLOSED.len() as u64,
        })
    })
}

/// Each machine's newest head. Keys sort by zero-padded generation, so it comes last.
fn newest(keys: &[(String, u64)]) -> BTreeMap<&str, Slot<'_>> {
    slots(keys).map(|slot| (slot.machine, slot)).collect()
}

/// Whether `shared` folded exactly this head, not an earlier or later one of the same machine.
fn holds(shared: &Head, head: &Head) -> bool {
    origins(shared)
        .any(|origin| origin == (head.machine.as_str(), head.generation, head.committed_at_ms))
}

/// Run all of them, a few at a time, then report the first failure if there was one.
async fn in_batches<T, F: Future<Output = Result<T, Reply>>>(
    tasks: impl Iterator<Item = F>,
) -> Result<Vec<T>, Reply> {
    let mut tasks = tasks.peekable();
    let mut results = Vec::new();
    while tasks.peek().is_some() {
        results.extend(join_all(tasks.by_ref().take(PARALLEL_READS)).await);
    }
    results.into_iter().collect()
}

/// Every range a head points at, with a name for errors.
fn spans(head: &Head) -> impl Iterator<Item = (&str, &FileSpan)> {
    let folds = head.folds.iter().flat_map(|fold| {
        let archive = fold.archive.iter().map(|span| ("archive", span));
        fold.files
            .iter()
            .map(|(name, span)| (name.as_str(), span))
            .chain(archive)
    });
    let own = head.files.iter().chain(&head.data);
    own.map(|(name, span)| (name.as_str(), span)).chain(folds)
}

fn origins(head: &Head) -> impl Iterator<Item = (&str, u64, u64)> {
    let plain = head
        .folds
        .iter()
        .flat_map(|fold| &fold.origins)
        .map(|origin| {
            (
                origin.machine.as_str(),
                origin.generation,
                origin.committed_at_ms,
            )
        });
    let encrypted = head.folded_origins.iter().map(|origin| {
        (
            origin.machine.as_str(),
            origin.generation,
            origin.committed_at_ms,
        )
    });
    plain.chain(encrypted)
}

fn internal(error: impl std::fmt::Display) -> Reply {
    Reply::error(500, error)
}

fn readable(claims: &Claims) -> Result<(), Reply> {
    if claims.scope.can_read() {
        Ok(())
    } else {
        Err(Reply::error(403, "this token cannot read history"))
    }
}

fn pushable(claims: &Claims, machine: &str) -> Result<(), Reply> {
    if !valid_name(machine) {
        return Err(Reply::error(400, "invalid machine name"));
    }
    let allowed = if machine == FOLDS {
        claims.scope == Scope::Full
    } else {
        claims.scope.can_push() && claims.covers(machine)
    };
    if allowed {
        Ok(())
    } else {
        Err(Reply::error(403, "this token cannot publish that machine"))
    }
}

fn head_key(machine: &str, generation: u64) -> String {
    format!("heads/{machine}/{generation:020}")
}

fn blob_prefix(machine: &str, blob: &str) -> Result<String, Reply> {
    if valid_name(machine) && valid_name(blob) {
        Ok(format!("blobs/{machine}/{blob}/"))
    } else {
        Err(Reply::error(400, "invalid blob name"))
    }
}

fn part_key(machine: &str, blob: &str, part: &str) -> Result<String, Reply> {
    let part: u32 = part
        .parse()
        .map_err(|_| Reply::error(400, "invalid part number"))?;
    Ok(format!("{}{part:08}", blob_prefix(machine, blob)?))
}

/// `bytes=start-end`, the only form Memex sends.
fn parse_range(header: &str) -> Result<Range<u64>, Reply> {
    header
        .strip_prefix("bytes=")
        .and_then(|range| range.split_once('-'))
        .and_then(|(start, end)| Some((start.parse().ok()?, end.parse::<u64>().ok()?)))
        .filter(|(start, end)| start <= end && *end < PART_BYTES)
        .map(|(start, end)| start..end + 1)
        .ok_or_else(|| Reply::error(416, "unsupported range"))
}
