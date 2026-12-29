use super::SyncTarget;
use super::crypto::BlobCipher;
use anyhow::{Context, Result, anyhow, bail};
use crossbeam_channel::{Receiver, Sender, bounded};
use memex_depot::{Head, PART_BYTES, Snapshot};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, RwLock};
use std::time::Duration;
use ureq::Agent;
use ureq::tls::{RootCerts, TlsConfig, TlsProvider};

/// Enough for each step of a search to take about one trip to the depot.
pub(super) const PARALLEL_REQUESTS: usize = 128;
/// Fetch up to this many unasked-for bytes between two ranges where that saves a request. Depots
/// answer a limited number of requests per second, so a request costs more than these bytes.
pub(super) const GAP_BYTES: u64 = 128 * 1024;
const ATTEMPTS: u32 = 4;
/// The depot deletes a limited number of objects per request.
const MAX_CLEANUPS: usize = 20;
const MAX_JSON_BYTES: u64 = 256 * 1024 * 1024;

/// Holds one item per read under way in this process.
static READS: LazyLock<(Sender<()>, Receiver<()>)> = LazyLock::new(|| bounded(PARALLEL_REQUESTS));

/// macOS lets background processes have only 256 files and connections open, unless they ask.
#[cfg(unix)]
fn allow_connections() {
    const WANTED: libc::rlim_t = 2048;
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: both calls only read or write `limit`.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) == 0 && limit.rlim_cur < WANTED {
            limit.rlim_cur = WANTED.min(limit.rlim_max);
            libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
        }
    }
}

#[derive(Clone)]
enum BlobEntry {
    Cipher(BlobCipher),
    MissingKey(String),
}

#[derive(Clone)]
pub struct DepotClient {
    agent: Agent,
    base: String,
    authorization: String,
    missing: Arc<AtomicBool>,
    /// Unwrapped per-blob ciphers (or missing-key diagnostics) for encrypted blobs in the snapshot.
    ciphers: Arc<RwLock<HashMap<(String, String), BlobEntry>>>,
}

struct Answer {
    status: u16,
    body: Vec<u8>,
}

pub(super) fn agent() -> Agent {
    #[cfg(unix)]
    allow_connections();
    let tls = TlsConfig::builder()
        .provider(TlsProvider::NativeTls)
        .root_certs(RootCerts::PlatformVerifier)
        .build();
    Agent::config_builder()
        .tls_config(tls)
        .http_status_as_error(false)
        // Credentials go to the configured host and nowhere else.
        .max_redirects(0)
        .timeout_connect(Some(Duration::from_secs(10)))
        .timeout_global(Some(Duration::from_secs(120)))
        .max_idle_connections(PARALLEL_REQUESTS)
        .max_idle_connections_per_host(PARALLEL_REQUESTS)
        .build()
        .new_agent()
}

impl DepotClient {
    pub fn new(target: &SyncTarget) -> Self {
        Self {
            agent: agent(),
            base: format!("{}/v1", target.url),
            authorization: format!("Bearer {}", target.token),
            missing: Arc::default(),
            ciphers: Arc::default(),
        }
    }

    /// Register unwrapped per-blob ciphers for an opened head.
    pub(super) fn register_ciphers(&self, machine: &str, ciphers: HashMap<String, BlobCipher>) {
        if ciphers.is_empty() {
            return;
        }
        let mut map = self
            .ciphers
            .write()
            .unwrap_or_else(|error| error.into_inner());
        for (blob_id, cipher) in ciphers {
            map.insert((machine.to_string(), blob_id), BlobEntry::Cipher(cipher));
        }
    }

    /// Mark every blob of an undecryptable head as missing its key so any attempted read fails
    /// loudly with the exact key error.
    pub(super) fn register_missing_head(&self, head: &Head, error: &str) {
        if head.blobs.is_empty() {
            return;
        }
        let mut map = self
            .ciphers
            .write()
            .unwrap_or_else(|error| error.into_inner());
        for blob_id in head.blobs.keys() {
            map.insert(
                (head.machine.clone(), blob_id.clone()),
                BlobEntry::MissingKey(error.to_string()),
            );
        }
    }

    fn entry_for(&self, machine: &str, blob: &str) -> Option<BlobEntry> {
        self.ciphers
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .get(&(machine.to_string(), blob.to_string()))
            .cloned()
    }

    /// Which stored 8 MiB part holds the start of `plain_offset` (ciphertext-aware).
    pub(super) fn part_of(&self, machine: &str, blob: &str, plain_offset: u64) -> u64 {
        let offset = match self.entry_for(machine, blob) {
            Some(BlobEntry::Cipher(cipher)) => cipher.cipher_offset(plain_offset),
            _ => plain_offset,
        };
        offset / PART_BYTES
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        self.json("snapshot")
    }

    pub fn head(&self, machine: &str) -> Result<Option<Head>> {
        self.json(&format!("heads/{machine}"))
    }

    /// `false` when the depot refused because its state moved on or parts are missing.
    pub fn commit(&self, head: &Head) -> Result<bool> {
        let body = serde_json::to_vec(head)?;
        let path = format!("heads/{}", head.machine);
        // A retry after a lost reply would report a conflict with ourselves, so send it once.
        let answer = self.put(&path, &body)?;
        if answer.status == 409 {
            return Ok(false);
        }
        expect(&path, answer, 200)?;
        Ok(true)
    }

    pub fn remove(&self, machine: &str) -> Result<()> {
        let path = format!("heads/{machine}");
        expect(&path, self.delete(&path)?, 200)?;
        Ok(())
    }

    /// Have the depot delete what `machine`, or every machine, no longer uses. This publishes
    /// nothing, and repeating or interrupting it is harmless.
    pub fn clean_up(&self, machine: Option<&str>) -> Result<()> {
        let path = machine.map_or("retired".into(), |machine| format!("retired/{machine}"));
        for _ in 0..MAX_CLEANUPS {
            let answer = retrying(|| self.delete(&path))?;
            let answer: serde_json::Value = serde_json::from_slice(&expect(&path, answer, 200)?)?;
            if answer["more"] != true {
                break;
            }
        }
        Ok(())
    }

    /// The parts of a blob already uploaded, with their sizes.
    pub fn parts(&self, machine: &str, blob: &str) -> Result<Vec<(u64, u64)>> {
        self.json(&format!("blobs/{machine}/{blob}"))
    }

    pub fn put_part(&self, machine: &str, blob: &str, part: u64, body: &[u8]) -> Result<()> {
        let path = format!("blobs/{machine}/{blob}/{part}");
        let answer = retrying(|| self.put(&path, body))?;
        expect(&path, answer, 200)?;
        Ok(())
    }

    /// Read part of a blob in plaintext coordinates. Encrypted blobs are fetched at enclosing
    /// chunk boundaries, verified, decrypted, and sliced to `range`.
    pub fn read(&self, machine: &str, blob: &str, range: Range<u64>) -> Result<Vec<u8>> {
        match self.entry_for(machine, blob) {
            Some(BlobEntry::Cipher(cipher)) => {
                let (cipher_range, first_chunk, end_chunk) =
                    cipher.cipher_range_for(range.clone())?;
                if cipher_range.is_empty() {
                    return Ok(Vec::new());
                }
                let ciphertext = self.read_raw(machine, blob, cipher_range)?;
                cipher.decrypt_range(first_chunk, end_chunk, &ciphertext, range)
            }
            Some(BlobEntry::MissingKey(error)) => bail!("{error}"),
            None => self.read_raw(machine, blob, range),
        }
    }

    /// Read raw stored bytes of a blob. The range may cross stored parts.
    fn read_raw(&self, machine: &str, blob: &str, range: Range<u64>) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity((range.end - range.start) as usize);
        let mut at = range.start;
        while at < range.end {
            let part = at / PART_BYTES;
            let base = part * PART_BYTES;
            let end = range.end.min(base + PART_BYTES);
            let path = format!("blobs/{machine}/{blob}/{part}");
            let bytes = format!("bytes={}-{}", at - base, end - 1 - base);
            let answer = retrying(|| {
                READS.0.send(())?;
                let answer = self
                    .agent
                    .get(format!("{}/{path}", self.base))
                    .header("Authorization", &self.authorization)
                    .header("Range", &bytes)
                    .call()
                    .context("contact the depot")
                    .and_then(read);
                READS.1.recv()?;
                answer
            })?;
            if answer.status == 404 {
                self.missing.store(true, Ordering::Relaxed);
            }
            let body = expect(&path, answer, 206)?;
            if body.len() as u64 != end - at {
                bail!("depot returned {} of {} bytes", body.len(), end - at);
            }
            out.extend_from_slice(&body);
            at = end;
        }
        Ok(out)
    }

    /// Whether a blob was gone since the last call: its machine published again or was removed
    /// after the snapshot naming it was taken.
    pub(super) fn take_missing(&self) -> bool {
        self.missing.swap(false, Ordering::Relaxed)
    }

    fn delete(&self, path: &str) -> Result<Answer> {
        let response = self
            .agent
            .delete(format!("{}/{path}", self.base))
            .header("Authorization", &self.authorization)
            .call()
            .context("contact the depot")?;
        read(response)
    }

    fn put(&self, path: &str, body: &[u8]) -> Result<Answer> {
        let response = self
            .agent
            .put(format!("{}/{path}", self.base))
            .header("Authorization", &self.authorization)
            .header("Content-Type", "application/octet-stream")
            .send(body)
            .context("contact the depot")?;
        read(response)
    }

    fn json<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        let answer = retrying(|| {
            let response = self
                .agent
                .get(format!("{}/{path}", self.base))
                .header("Authorization", &self.authorization)
                .call()
                .context("contact the depot")?;
            read(response)
        })?;
        serde_json::from_slice(&expect(path, answer, 200)?)
            .with_context(|| format!("unexpected answer from the depot for {path}"))
    }
}

fn read(mut response: ureq::http::Response<ureq::Body>) -> Result<Answer> {
    Ok(Answer {
        status: response.status().as_u16(),
        body: response
            .body_mut()
            .with_config()
            .limit(MAX_JSON_BYTES)
            .read_to_vec()
            .context("read the depot's answer")?,
    })
}

fn expect(path: &str, answer: Answer, status: u16) -> Result<Vec<u8>> {
    if answer.status == status {
        return Ok(answer.body);
    }
    let message = serde_json::from_slice::<serde_json::Value>(&answer.body)
        .ok()
        .and_then(|value| value["error"].as_str().map(str::to_owned))
        .unwrap_or_else(|| "no explanation".into());
    Err(anyhow!(
        "depot answered {} for {path}: {message}",
        answer.status
    ))
}

/// Retry what a repeat can fix: lost connections, timeouts, rate limits and server errors.
fn retrying(attempt: impl Fn() -> Result<Answer>) -> Result<Answer> {
    let mut wait = Duration::from_millis(250);
    for _ in 1..ATTEMPTS {
        match attempt() {
            Ok(answer) if ![408, 429].contains(&answer.status) && answer.status < 500 => {
                return Ok(answer);
            }
            _ => std::thread::sleep(wait),
        }
        wait *= 3;
    }
    attempt()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn only_what_a_repeat_can_fix_is_retried() {
        for (status, tries) in [(408, 2), (429, 2), (503, 2), (403, 1), (409, 1)] {
            let tried = Cell::new(0);
            let answer = retrying(|| {
                tried.set(tried.get() + 1);
                let status = if tried.get() == 1 { status } else { 200 };
                Ok(Answer {
                    status,
                    body: Vec::new(),
                })
            });
            let expected = if tries == 1 { status } else { 200 };
            assert_eq!((answer.unwrap().status, tried.get()), (expected, tries));
        }
    }
}
