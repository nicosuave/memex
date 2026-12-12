//! Full-duplex SSH transport for one pinned reader. A worker owns both pipes
//! so the timeout covers blocked writes as well as a silent peer.
use super::{MAX_FRAME, Request, Response};
use crate::config::{MachineConfig, Paths};
use crate::machine::{MAX_RPC_REQUEST_BYTES, spawn_rpc};
use anyhow::{Context, Result, bail, ensure};
use serde::{Serialize, de::DeserializeOwned};
use std::io::{Read, Write};
use std::process::Child;
use std::sync::{Mutex, mpsc};
use std::time::Duration;

// Lengths exclude the header. The high bit marks a Zstandard payload.
// Limit both wire bytes and decoded bytes before JSON deserialization.
const COMPRESSED: u32 = 1 << 31;
const COMPRESS_AT: usize = 4096;

pub(super) fn receive<T: DeserializeOwned>(
    input: &mut impl Read,
    limit: usize,
) -> Result<Option<T>> {
    let mut len = [0; 4];
    if input.read(&mut len[..1])? == 0 {
        return Ok(None);
    }
    input.read_exact(&mut len[1..])?;
    let header = u32::from_le_bytes(len);
    let size = (header & !COMPRESSED) as usize;
    ensure!(size <= limit, "SQL frame exceeds {limit} bytes");
    let mut bytes = vec![0; size];
    input.read_exact(&mut bytes)?;
    if header & COMPRESSED != 0 {
        bytes = zstd::bulk::decompress(&bytes, limit)?;
    }
    Ok(Some(serde_json::from_slice(&bytes)?))
}

pub(super) fn send(out: &mut impl Write, value: &impl Serialize, limit: usize) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    ensure!(bytes.len() <= limit, "SQL frame exceeds {limit} bytes");
    let (bytes, flags) = if bytes.len() >= COMPRESS_AT {
        let compressed = zstd::bulk::compress(&bytes, 1)?;
        if compressed.len() < bytes.len() {
            (compressed, COMPRESSED)
        } else {
            (bytes, 0)
        }
    } else {
        (bytes, 0)
    };
    out.write_all(&(u32::try_from(bytes.len())? | flags).to_le_bytes())?;
    out.write_all(&bytes)?;
    out.flush()?;
    Ok(())
}

struct Session {
    child: Child,
    requests: mpsc::Sender<Request>,
    responses: mpsc::Receiver<Result<Response>>,
}

impl Drop for Session {
    fn drop(&mut self) {
        // LIMIT and errors can end a query with open cursors. Closing the SSH
        // channel releases all peer snapshots without another round trip.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub(super) struct Channel {
    machine: String,
    timeout: Duration,
    session: Mutex<Session>,
}

impl Channel {
    pub fn new(paths: &Paths, machine: &MachineConfig, timeout: Duration) -> Result<Self> {
        let mut child = spawn_rpc(paths, machine, timeout, true)?;
        let mut input = child.stdout.take().context("missing peer stdout")?;
        let mut out = child.stdin.take().context("missing peer stdin")?;
        let (requests, rx) = mpsc::channel();
        let (tx, responses) = mpsc::channel();
        let session = Session {
            child,
            requests,
            responses,
        };
        std::thread::Builder::new()
            .name("memex-sql-ssh".into())
            .spawn(move || {
                for request in rx {
                    let result = send(&mut out, &request, MAX_RPC_REQUEST_BYTES)
                        .and_then(|()| receive(&mut input, MAX_FRAME))
                        .and_then(|r| r.context("SQL peer closed the stream"));
                    let failed = result.is_err();
                    if tx.send(result).is_err() || failed {
                        break;
                    }
                }
            })?;
        Ok(Self {
            machine: machine.id.clone(),
            timeout,
            session: Mutex::new(session),
        })
    }

    pub fn request(&self, request: Request) -> Result<Response> {
        self.exchange(request)
            .with_context(|| format!("SQL scan on '{}'", self.machine))
    }

    fn exchange(&self, request: Request) -> Result<Response> {
        // Multiple DuckDB pipelines can interleave pages, but there is only
        // one outstanding request per peer so replies cannot be misrouted.
        let mut session = self
            .session
            .lock()
            .map_err(|_| anyhow::anyhow!("SQL peer lock poisoned"))?;
        session
            .requests
            .send(request)
            .map_err(|_| anyhow::anyhow!("SQL peer stopped"))?;
        match session.responses.recv_timeout(self.timeout) {
            Ok(Ok(Response::Error(message))) => bail!("{message}"),
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let _ = session.child.kill();
                bail!("SQL peer timed out after {}s", self.timeout.as_secs())
            }
            Err(_) => bail!("SQL transport stopped"),
        }
    }
}
