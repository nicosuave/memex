use crate::model::{
    FOLDS, FileSpan, Head, PART_BYTES, Retired, Snapshot, part_count, part_len, valid_name,
};
use crate::{Claims, Scope, Store, verify};
use futures_util::future::join_all;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

/// How long an unused blob outlives the head that dropped it.
const RETIRED_GRACE_MS: u64 = 60 * 60 * 1000;
const MAX_HEAD_BYTES: usize = 8 * 1024 * 1024;
const PARALLEL_READS: usize = 32;
/// How often a commit also looks for abandoned uploads, which costs a listing.
const SWEEP_GENERATIONS: u64 = 16;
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
                let head = self.latest(machine).await?;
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
        let keys = self.store.list("heads/").await.map_err(internal)?;
        let mut newest: Vec<(&str, &str)> = Vec::new();
        // Keys sort by machine, then by zero-padded generation.
        for (key, _) in &keys {
            let machine = key.split('/').nth(1).unwrap_or_default();
            match newest.last_mut() {
                Some(last) if last.0 == machine => last.1 = key,
                _ => newest.push((machine, key)),
            }
        }
        let mut heads = Vec::with_capacity(newest.len());
        for batch in newest.chunks(PARALLEL_READS) {
            let reads = batch.iter().map(|(machine, key)| async move {
                match self.read_head(key).await? {
                    Some(head) => Ok(Some(head)),
                    // Two commits landed since the listing.
                    None => self.latest(machine).await,
                }
            });
            for head in join_all(reads).await {
                heads.extend(head?);
            }
        }
        let vanished = heads.len() < newest.len();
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

    async fn latest(&self, machine: &str) -> Result<Option<Head>, Reply> {
        for _ in 0..3 {
            let prefix = format!("heads/{machine}/");
            let keys = self.store.list(&prefix).await.map_err(internal)?;
            let Some((key, _)) = keys.last() else {
                return Ok(None);
            };
            if let Some(head) = self.read_head(key).await? {
                return Ok(Some(head));
            }
        }
        Err(Reply::error(503, "head kept changing; retry"))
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
        let previous = self.latest(machine).await?;
        let expected = previous.as_ref().map_or(1, |head| head.generation + 1);
        if head.generation != expected {
            return Err(Reply::error(
                409,
                format!("expected generation {expected}, got {}", head.generation),
            ));
        }
        if machine != FOLDS && !head.folds.is_empty() {
            return Err(Reply::error(400, "only the shared head holds folds"));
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
        let previous = previous.unwrap_or_default();
        for (id, blob) in &head.blobs {
            if previous.blobs.get(id) == Some(blob) {
                continue;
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
        let dropped = previous.blobs.iter().map(|(id, blob)| Retired {
            machine: None,
            blob: id.clone(),
            bytes: blob.bytes,
            at_ms: now_ms,
        });
        let folded = self.newly_folded(&head, &previous).await?;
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
            if entry.machine.is_none() && head.blobs.contains_key(&entry.blob) {
                continue;
            }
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

        // The commit stands from here on. Failed cleanup only leaves unused objects behind.
        // The previous head stays for searches that listed it just before this commit.
        if head.generation > 2 {
            let _ = self
                .store
                .delete(&head_key(machine, head.generation - 2))
                .await;
        }
        for source in &folded {
            // Only the head that was folded: a newer one must survive.
            for generation in source.generation.saturating_sub(1)..=source.generation {
                let _ = self
                    .store
                    .delete(&head_key(&source.machine, generation))
                    .await;
            }
        }
        for entry in expired {
            let _ = self.delete_blob(machine, &entry).await;
        }
        if machine == FOLDS && head.folds != previous.folds {
            let _ = self.forget_removals(&head).await;
        }
        if head.generation.is_multiple_of(SWEEP_GENERATIONS) {
            let _ = self.sweep(&head).await;
        }
        Ok(Reply::json(200, &head))
    }

    /// Delete parts that no head of this machine names: uploads that were given up.
    ///
    /// This can also hit an upload in progress. Its commit then finds the parts missing and is
    /// refused, and the push sends them again.
    async fn sweep(&self, head: &Head) -> Result<(), Reply> {
        let own = head.retired.iter().filter(|entry| entry.machine.is_none());
        let known: BTreeSet<&str> = head
            .blobs
            .keys()
            .chain(own.map(|entry| &entry.blob))
            .map(String::as_str)
            .collect();
        let prefix = format!("blobs/{}/", head.machine);
        let keys = self.store.list(&prefix).await.map_err(internal)?;
        let stray = keys.iter().map(|(key, _)| key).filter(|key| {
            let blob = key.split('/').nth(2).unwrap_or_default();
            !known.contains(blob)
        });
        for key in stray.take(MAX_SWEPT) {
            self.store.delete(key).await.map_err(internal)?;
        }
        Ok(())
    }

    /// The heads that `head` folds in and that have not changed since they were read.
    async fn newly_folded(&self, head: &Head, previous: &Head) -> Result<Vec<Head>, Reply> {
        let known: BTreeSet<_> = origins(previous).collect();
        let new: BTreeSet<_> = origins(head)
            .filter(|origin| !known.contains(origin))
            .collect();
        let mut folded = Vec::new();
        for (machine, generation, committed_at_ms) in new {
            if machine == FOLDS || !valid_name(machine) {
                return Err(Reply::error(400, "invalid machine in a fold"));
            }
            if let Some(source) = self.latest(machine).await?
                && (source.generation, source.committed_at_ms) == (generation, committed_at_ms)
            {
                folded.push(source);
            }
        }
        Ok(folded)
    }

    async fn delete_blob(&self, owner: &str, entry: &Retired) -> Result<(), Reply> {
        let machine = match &entry.machine {
            Some(machine) => {
                // The machine may have published again and be using the same blob.
                let head = self.latest(machine).await?;
                if head.is_some_and(|head| head.blobs.contains_key(&entry.blob)) {
                    return Ok(());
                }
                machine
            }
            None => owner,
        };
        for part in 0..part_count(entry.bytes) {
            let key = part_key(machine, &entry.blob, &part.to_string())?;
            self.store.delete(&key).await.map_err(internal)?;
        }
        Ok(())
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
        let mut removed = 0u64;
        // Heads go first, so no search finds a head whose blobs are gone.
        for prefix in [format!("heads/{machine}/"), format!("blobs/{machine}/")] {
            for (key, bytes) in self.store.list(&prefix).await.map_err(internal)? {
                self.store.delete(&key).await.map_err(internal)?;
                removed += bytes;
            }
        }
        self.store.persist().await.map_err(internal)?;
        Ok(Reply::json(200, &serde_json::json!({ "bytes": removed })))
    }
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
    head.folds
        .iter()
        .flat_map(|fold| &fold.origins)
        .map(|origin| {
            (
                origin.machine.as_str(),
                origin.generation,
                origin.committed_at_ms,
            )
        })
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
