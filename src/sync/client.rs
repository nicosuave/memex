//! HTTP client for talking to a running `memex sync serve` hub (`http://` / `https://`)
//! with Bearer token auth, retries on transient errors, and zstd-compressed pushes.

use super::cas::{CasIndexManifest, CasSegmentEntry};
use super::hub::{
    BlobCheckRequest, BlobCheckResponse, CloudCompactCommitRequest, CloudCompactCommitResponse,
    CloudPushRequest, HubHealth, HubMetadataResponse, HubPruneRequest, HubPushRequest,
    HubPushResponse, HubRecordLogResponse, HubSearchRequest, HubSessionMatch, MachinesReport,
    PruneReport, PushStateResponse, RemoteSearchReport, RemoteSessionEntry,
};
use super::vectors::VectorShardRef;
use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::io::Read;
use std::ops::Range;
use std::time::Duration;
use ureq::Agent;

const MAX_RESPONSE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_RETRIES: u32 = 3;

#[derive(Clone)]
pub struct HubClient {
    base_url: String,
    token: Option<String>,
    agent: Agent,
}

impl HubClient {
    pub fn new(url: &str, token: Option<String>) -> Result<Self> {
        let trimmed = url.trim().trim_end_matches('/');
        let parsed = url::Url::parse(trimmed).with_context(|| format!("parse hub URL {url:?}"))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            bail!("hub URL must use http:// or https://, got {url:?}");
        }
        let config = ureq::config::Config::builder()
            .timeout_global(Some(Duration::from_secs(120)))
            .http_status_as_error(false)
            .build();
        Ok(Self {
            base_url: trimmed.to_string(),
            token: token.filter(|t| !t.trim().is_empty()),
            agent: Agent::new_with_config(config),
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn endpoint_url(&self, path: &str, extra_query: &[(&str, &str)]) -> Result<String> {
        let mut parsed = url::Url::parse(&self.base_url)?;
        let base_path = parsed.path().trim_end_matches('/');
        let rel = path.trim_start_matches('/');
        parsed.set_path(&format!("{base_path}/{rel}"));
        if !extra_query.is_empty() {
            let mut pairs = parsed.query_pairs_mut();
            for (k, v) in extra_query {
                pairs.append_pair(k, v);
            }
        }
        Ok(parsed.into())
    }

    pub fn token_fingerprint(&self) -> String {
        match &self.token {
            Some(tok) => super::sha256_hex(tok.as_bytes()),
            None => "none".to_string(),
        }
    }

    pub fn health(&self) -> Result<HubHealth> {
        self.get_json("/v1/health")
    }

    /// Fetch authoritative remote publisher incarnation, revision, server_epoch, and optional
    /// idempotent receipt for a pending `op_id` in one read-only GET.
    pub fn push_state(&self, machine_id: &str, op_id: Option<&str>) -> Result<PushStateResponse> {
        let mut q = vec![("machine_id", machine_id)];
        if let Some(oid) = op_id {
            q.push(("op_id", oid));
        }
        let url = self.endpoint_url("/v1/push/state", &q)?;
        self.get_json_url(&url)
    }

    pub fn metadata(&self) -> Result<HubMetadataResponse> {
        self.get_json("/v1/metadata")
    }

    pub fn is_cloud_backend(&self) -> Result<bool> {
        let h = self.health()?;
        Ok(h.backend.as_deref() == Some("cloudflare-do-r2"))
    }

    pub fn cloud_index(&self) -> Result<CasIndexManifest> {
        self.get_json("/v1/cloud/index")
    }

    pub fn cloud_push(&self, payload: &CloudPushRequest) -> Result<HubPushResponse> {
        self.post_json("/v1/cloud/push", payload)
    }

    /// Returns `Ok(None)` when the control plane rejects the commit with `409 Conflict`
    /// (stale `base_generation` due to concurrent tombstones or already-retired peers),
    /// signaling the caller to re-fetch `/v1/cloud/index` and rebuild.
    pub fn cloud_compact_commit(
        &self,
        req: &CloudCompactCommitRequest,
    ) -> Result<Option<CloudCompactCommitResponse>> {
        let url = self.endpoint_url("/v1/cloud/compact/commit", &[])?;
        for attempt in 1..=MAX_RETRIES {
            let mut http_req = self.agent.post(&url);
            if let Some(token) = &self.token {
                http_req = http_req.header("Authorization", format!("Bearer {token}"));
            }
            match http_req.send_json(req) {
                Ok(mut r) => {
                    let status = r.status().as_u16();
                    if status == 409 {
                        let raw = r.body_mut().read_to_string().unwrap_or_default();
                        let parsed = serde_json::from_str::<serde_json::Value>(&raw).ok();
                        let is_retryable = parsed
                            .as_ref()
                            .and_then(|v| v.get("retryable").and_then(|b| b.as_bool()))
                            .unwrap_or(false);
                        if is_retryable {
                            return Ok(None);
                        }
                        let msg = parsed
                            .as_ref()
                            .and_then(|v| v.get("error").and_then(|e| e.as_str()))
                            .map(ToString::to_string)
                            .unwrap_or(raw);
                        bail!("hub POST /v1/cloud/compact/commit rejected (HTTP 409): {msg}");
                    }
                    if (200..300).contains(&status) {
                        return Ok(Some(parse_json_body(r)?));
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub POST /v1/cloud/compact/commit failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => return Err(anyhow!("hub POST /v1/cloud/compact/commit: {err}")),
            }
        }
        unreachable!()
    }

    pub fn vectors(&self) -> Result<Vec<VectorShardRef>> {
        self.get_json("/v1/vectors")
    }

    pub fn register_vector_shard(&self, shard: &VectorShardRef) -> Result<()> {
        let _: serde_json::Value = self.post_json("/v1/vectors/register", shard)?;
        Ok(())
    }

    pub fn put_vector_shard(&self, shard_sha: &str, compressed: &[u8]) -> Result<()> {
        let url = self.endpoint_url(&format!("/v1/vectors/shards/{shard_sha}"), &[])?;
        for attempt in 1..=MAX_RETRIES {
            let mut req = self.agent.put(&url);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            match req
                .header("Content-Type", "application/zstd")
                .send(compressed)
            {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if (200..300).contains(&status) {
                        return Ok(());
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub PUT /v1/vectors/shards/{shard_sha} failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => {
                    return Err(anyhow!("hub PUT /v1/vectors/shards/{shard_sha}: {err}"));
                }
            }
        }
        unreachable!()
    }

    pub fn get_vector_shard(&self, shard_sha: &str) -> Result<Option<Bytes>> {
        let url = self.endpoint_url(&format!("/v1/vectors/shards/{shard_sha}"), &[])?;
        for attempt in 1..=MAX_RETRIES {
            let mut req = self.agent.get(&url);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            match req.call() {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if status == 404 {
                        return Ok(None);
                    }
                    if (200..300).contains(&status) {
                        let mut bytes = Vec::new();
                        r.into_body()
                            .as_reader()
                            .take(MAX_RESPONSE_BYTES)
                            .read_to_end(&mut bytes)?;
                        return Ok(Some(Bytes::from(bytes)));
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub GET /v1/vectors/shards/{shard_sha} failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => {
                    return Err(anyhow!("hub GET /v1/vectors/shards/{shard_sha}: {err}"));
                }
            }
        }
        unreachable!()
    }

    pub fn put_r2(&self, key: &str, data: &[u8]) -> Result<()> {
        let trimmed = key.trim_start_matches('/');
        let url = self.endpoint_url(&format!("/v1/r2/{trimmed}"), &[])?;
        for attempt in 1..=MAX_RETRIES {
            let mut req = self.agent.put(&url);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            match req
                .header("Content-Type", "application/octet-stream")
                .send(data)
            {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if (200..300).contains(&status) {
                        return Ok(());
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub PUT /v1/r2/{trimmed} failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => return Err(anyhow!("hub PUT /v1/r2/{trimmed}: {err}")),
            }
        }
        unreachable!()
    }

    pub fn get_r2(&self, key: &str) -> Result<Option<Bytes>> {
        let trimmed = key.trim_start_matches('/');
        let url = self.endpoint_url(&format!("/v1/r2/{trimmed}"), &[])?;
        for attempt in 1..=MAX_RETRIES {
            let mut req = self.agent.get(&url);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            match req.call() {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if status == 404 {
                        return Ok(None);
                    }
                    if (200..300).contains(&status) {
                        let mut bytes = Vec::new();
                        r.into_body()
                            .as_reader()
                            .take(MAX_RESPONSE_BYTES)
                            .read_to_end(&mut bytes)?;
                        return Ok(Some(Bytes::from(bytes)));
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub GET /v1/r2/{trimmed} failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => return Err(anyhow!("hub GET /v1/r2/{trimmed}: {err}")),
            }
        }
        unreachable!()
    }

    pub fn get_r2_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        if range.start >= range.end {
            return Ok(Bytes::new());
        }
        let trimmed = key.trim_start_matches('/');
        let url = self.endpoint_url(&format!("/v1/r2/{trimmed}"), &[])?;
        let expected = (range.end - range.start) as usize;
        let range_hdr = format!("bytes={}-{}", range.start, range.end - 1);
        let expected_prefix = format!("bytes {}-{}/", range.start, range.end - 1);
        for attempt in 1..=MAX_RETRIES {
            let mut req = self.agent.get(&url).header("Range", &range_hdr);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            match req.call() {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if status == 206 || status == 200 {
                        if status == 206 {
                            let cr = r
                                .headers()
                                .get("content-range")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            if !cr.starts_with(&expected_prefix) {
                                bail!(
                                    "ranged GET /v1/r2/{trimmed} returned unexpected or missing Content-Range {cr:?}, expected prefix {expected_prefix:?}"
                                );
                            }
                        }
                        let mut bytes = Vec::with_capacity(expected);
                        r.into_body()
                            .as_reader()
                            .take(MAX_RESPONSE_BYTES)
                            .read_to_end(&mut bytes)?;
                        if status == 200 {
                            if bytes.len() < range.end as usize {
                                bail!(
                                    "unranged fallback GET /v1/r2/{trimmed} returned {} bytes, shorter than requested end {}",
                                    bytes.len(),
                                    range.end
                                );
                            }
                            return Ok(Bytes::copy_from_slice(
                                &bytes[range.start as usize..range.end as usize],
                            ));
                        }
                        if bytes.len() != expected {
                            bail!(
                                "ranged GET /v1/r2/{trimmed} {range_hdr} returned {} bytes, expected {expected}",
                                bytes.len()
                            );
                        }
                        return Ok(Bytes::from(bytes));
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub GET /v1/r2/{trimmed} ({range_hdr}) failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => return Err(anyhow!("hub GET /v1/r2/{trimmed} ({range_hdr}): {err}")),
            }
        }
        unreachable!()
    }

    /// Reference type anchor so `CasSegmentEntry` stays visible to callers.
    #[allow(dead_code)]
    fn _segment_marker(_: &CasSegmentEntry) {}

    pub fn records(
        &self,
        since: i64,
        limit: usize,
        exclude_machine: Option<&str>,
    ) -> Result<HubRecordLogResponse> {
        let since_s = since.to_string();
        let limit_s = limit.to_string();
        let mut q: Vec<(&str, &str)> = vec![("since", &since_s), ("limit", &limit_s)];
        if let Some(m) = exclude_machine {
            q.push(("exclude_machine", m));
        }
        let url = self.endpoint_url("/v1/records", &q)?;
        self.get_json_url(&url)
    }

    pub fn check_blobs(&self, sha256s: Vec<String>) -> Result<Vec<String>> {
        if sha256s.is_empty() {
            return Ok(Vec::new());
        }
        let resp: BlobCheckResponse =
            self.post_json("/v1/blobs/check", &BlobCheckRequest { sha256s })?;
        Ok(resp.missing)
    }

    pub fn put_blob(&self, sha256: &str, compressed: &[u8]) -> Result<()> {
        let url = self.endpoint_url(&format!("/v1/blobs/{sha256}"), &[])?;
        for attempt in 1..=MAX_RETRIES {
            let mut req = self.agent.put(&url);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            let resp = req
                .header("Content-Type", "application/zstd")
                .send(compressed);
            match resp {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if (200..300).contains(&status) {
                        return Ok(());
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub PUT /v1/blobs/{sha256} failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => {
                    return Err(anyhow!("hub PUT /v1/blobs/{sha256}: {err}"));
                }
            }
        }
        unreachable!()
    }

    pub fn get_blob(&self, sha256: &str) -> Result<Vec<u8>> {
        let url = self.endpoint_url(&format!("/v1/blobs/{sha256}"), &[])?;
        for attempt in 1..=MAX_RETRIES {
            let mut req = self.agent.get(&url);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            match req.call() {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if (200..300).contains(&status) {
                        let mut bytes = Vec::new();
                        r.into_body()
                            .as_reader()
                            .take(MAX_RESPONSE_BYTES)
                            .read_to_end(&mut bytes)?;
                        return Ok(bytes);
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub GET /v1/blobs/{sha256} failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => return Err(anyhow!("hub GET /v1/blobs/{sha256}: {err}")),
            }
        }
        unreachable!()
    }

    pub fn push(&self, payload: &HubPushRequest) -> Result<HubPushResponse> {
        let json = serde_json::to_vec(payload)?;
        let compressed = zstd::encode_all(json.as_slice(), 3)?;
        let url = self.endpoint_url("/v1/push", &[])?;
        for attempt in 1..=MAX_RETRIES {
            let mut req = self.agent.post(&url);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            let resp = req
                .header("Content-Type", "application/json")
                .header("Content-Encoding", "zstd")
                .send(compressed.as_slice());
            match resp {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if (200..300).contains(&status) {
                        return parse_json_body(r);
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(200 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub POST /v1/push failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(200 * u64::from(attempt)));
                }
                Err(err) => return Err(anyhow!("hub POST /v1/push: {err}")),
            }
        }
        unreachable!()
    }

    pub fn search(&self, req: &HubSearchRequest) -> Result<RemoteSearchReport> {
        self.post_json("/v1/search", req)
    }

    pub fn sessions(
        &self,
        machine: Option<&str>,
        group: Option<&str>,
        source: Option<&str>,
        project: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RemoteSessionEntry>> {
        let limit_s = limit.to_string();
        let mut q: Vec<(&str, &str)> = vec![("limit", &limit_s)];
        if let Some(m) = machine {
            q.push(("machine", m));
        }
        if let Some(g) = group {
            q.push(("group", g));
        }
        if let Some(s) = source {
            q.push(("source", s));
        }
        if let Some(p) = project {
            q.push(("project", p));
        }
        let url = self.endpoint_url("/v1/sessions", &q)?;
        self.get_json_url(&url)
    }

    pub fn machines(&self, group: Option<&str>, expand: bool) -> Result<MachinesReport> {
        let exp = if expand { "true" } else { "false" };
        let mut q: Vec<(&str, &str)> = vec![("expand", exp)];
        if let Some(g) = group {
            q.push(("group", g));
        }
        let url = self.endpoint_url("/v1/machines", &q)?;
        self.get_json_url(&url)
    }

    pub fn session_files(
        &self,
        session_id: Option<&str>,
        machine: Option<&str>,
        group: Option<&str>,
    ) -> Result<Vec<HubSessionMatch>> {
        let mut q: Vec<(&str, &str)> = Vec::new();
        if let Some(sid) = session_id {
            q.push(("session_id", sid));
        }
        if let Some(m) = machine {
            q.push(("machine", m));
        }
        if let Some(g) = group {
            q.push(("group", g));
        }
        let url = self.endpoint_url("/v1/sessions/files", &q)?;
        self.get_json_url(&url)
    }

    pub fn prune(&self, req: &HubPruneRequest) -> Result<PruneReport> {
        let mut with_op = req.clone();
        if let Some(ref raw) = with_op.op_id {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                bail!("prune op_id cannot be blank or whitespace");
            }
            with_op.op_id = Some(trimmed.to_string());
        } else if !with_op.dry_run {
            with_op.op_id = Some(format!("prune_{}", uuid::Uuid::now_v7().simple()));
        }
        // Only allow automatic retries when a concrete non-blank idempotent `op_id` is attached;
        // dry-run requests never retry destructive operations.
        if with_op.op_id.as_deref().is_some_and(|s| !s.is_empty()) {
            self.post_json("/v1/prune", &with_op)
        } else {
            self.post_json_once("/v1/prune", &with_op)
        }
    }

    fn post_json_once<B: Serialize, T: DeserializeOwned>(&self, path: &str, body: &B) -> Result<T> {
        let url = self.endpoint_url(path, &[])?;
        let mut req = self.agent.post(&url);
        if let Some(token) = &self.token {
            req = req.header("Authorization", format!("Bearer {token}"));
        }
        let r = req
            .send_json(body)
            .map_err(|err| anyhow!("hub POST {path}: {err}"))?;
        let status = r.status().as_u16();
        if (200..300).contains(&status) {
            return parse_json_body(r);
        }
        let msg = read_error_body(r);
        bail!("hub POST {path} failed (HTTP {status}): {msg}")
    }

    /// Execute a native Memex federation RPC request (`RpcRequest` JSON) against the hub's
    /// `POST /v1/rpc` endpoint with per-call timeout and transient-error retries.
    pub fn rpc_raw(&self, request_json: &[u8], timeout: Duration) -> Result<Vec<u8>> {
        let config = ureq::config::Config::builder()
            .timeout_global(Some(timeout))
            .http_status_as_error(false)
            .build();
        let agent = Agent::new_with_config(config);
        let url = self.endpoint_url("/v1/rpc", &[])?;
        for attempt in 1..=MAX_RETRIES {
            let mut req = agent.post(&url);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            match req
                .header("Content-Type", "application/json")
                .send(request_json)
            {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if (200..300).contains(&status) {
                        let mut bytes = Vec::new();
                        r.into_body()
                            .as_reader()
                            .take(MAX_RESPONSE_BYTES)
                            .read_to_end(&mut bytes)?;
                        return Ok(bytes);
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub POST /v1/rpc failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => return Err(anyhow!("hub POST /v1/rpc: {err}")),
            }
        }
        unreachable!()
    }

    fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let url = self.endpoint_url(path, &[])?;
        self.get_json_url(&url)
    }

    fn get_json_url<T: DeserializeOwned>(&self, url: &str) -> Result<T> {
        for attempt in 1..=MAX_RETRIES {
            let mut req = self.agent.get(url);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            match req.call() {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if (200..300).contains(&status) {
                        return parse_json_body(r);
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub GET {url} failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => return Err(anyhow!("hub GET {url}: {err}")),
            }
        }
        unreachable!()
    }

    fn post_json<B: Serialize, T: DeserializeOwned>(&self, path: &str, body: &B) -> Result<T> {
        let url = self.endpoint_url(path, &[])?;
        for attempt in 1..=MAX_RETRIES {
            let mut req = self.agent.post(&url);
            if let Some(token) = &self.token {
                req = req.header("Authorization", format!("Bearer {token}"));
            }
            match req.send_json(body) {
                Ok(r) => {
                    let status = r.status().as_u16();
                    if (200..300).contains(&status) {
                        return parse_json_body(r);
                    }
                    let msg = read_error_body(r);
                    if is_transient_status(status) && attempt < MAX_RETRIES {
                        std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                        continue;
                    }
                    bail!("hub POST {path} failed (HTTP {status}): {msg}");
                }
                Err(err) if attempt < MAX_RETRIES => {
                    let _ = err;
                    std::thread::sleep(Duration::from_millis(150 * u64::from(attempt)));
                }
                Err(err) => return Err(anyhow!("hub POST {path}: {err}")),
            }
        }
        unreachable!()
    }
}

pub fn is_hub_url(url: &str) -> bool {
    let trimmed = url.trim().to_ascii_lowercase();
    trimmed.starts_with("http://") || trimmed.starts_with("https://")
}

fn is_transient_status(status: u16) -> bool {
    status == 429 || (500..600).contains(&status)
}

fn parse_json_body<T: DeserializeOwned>(resp: ureq::http::Response<ureq::Body>) -> Result<T> {
    let mut bytes = Vec::new();
    resp.into_body()
        .as_reader()
        .take(MAX_RESPONSE_BYTES)
        .read_to_end(&mut bytes)?;
    serde_json::from_slice(&bytes).context("parse hub JSON response")
}

fn read_error_body(resp: ureq::http::Response<ureq::Body>) -> String {
    let mut bytes = Vec::new();
    let _ = resp
        .into_body()
        .as_reader()
        .take(16 * 1024)
        .read_to_end(&mut bytes);
    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes)
        && let Some(err) = val.get("error").and_then(|v| v.as_str())
    {
        return err.to_string();
    }
    String::from_utf8_lossy(&bytes).trim().to_string()
}
