//! Keep a depot's objects in S3 or a service that speaks its protocol, so that the server needs no
//! disk of its own and several can run at once.

use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use memex_depot::Store;
use sha2::{Digest, Sha256};
use std::fmt::Write;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use ureq::Agent;
use url::Url;

const SCHEME: &str = "s3://";
const DEFAULT_REGION: &str = "us-east-1";
const ATTEMPTS: u32 = 4;
/// More than the largest object, and than a page of a listing.
const MAX_ANSWER_BYTES: u64 = 64 * 1024 * 1024;
/// Written once, to find out whether the service refuses to replace an object.
const PROBE: &str = "probe";

struct Credentials {
    key: String,
    secret: String,
    session: Option<String>,
}

struct Inner {
    agent: Agent,
    endpoint: Url,
    name: String,
    /// Empty, or ends with a slash.
    prefix: String,
    region: String,
    credentials: Credentials,
}

/// Part of a bucket.
pub struct Bucket(Arc<Inner>);

struct Answer {
    status: u16,
    body: Vec<u8>,
}

#[derive(Default)]
struct Call<'a> {
    method: &'a str,
    key: &'a str,
    /// Sorted by name.
    query: &'a [(&'a str, &'a str)],
    /// Lowercase names and values.
    headers: &'a [(&'a str, &'a str)],
    body: &'a [u8],
}

pub fn is_bucket(location: &Path) -> bool {
    location.to_str().is_some_and(|at| at.starts_with(SCHEME))
}

fn setting(names: &[&str]) -> Option<String> {
    let value = |name: &&str| std::env::var(name).ok();
    names
        .iter()
        .find_map(|name| value(name).filter(|value| !value.trim().is_empty()))
}

fn endpoint(address: &str) -> Result<Url> {
    let url = Url::parse(address).with_context(|| format!("invalid S3 endpoint {address}"))?;
    if !matches!(url.scheme(), "http" | "https") || !url.has_host() || url.path() != "/" {
        bail!("an S3 endpoint looks like https://host, without a bucket: {address}");
    }
    Ok(url)
}

impl Bucket {
    /// `location` is `s3://bucket` or `s3://bucket/prefix`. Everything else comes from the
    /// environment variables that other S3 tools read.
    pub fn from_environment(location: &Path) -> Result<Self> {
        let location = location.to_str().and_then(|at| at.strip_prefix(SCHEME));
        let location = location.context("not an s3:// location")?;
        let (name, prefix) = location.split_once('/').unwrap_or((location, ""));
        if name.is_empty() {
            bail!("name a bucket: s3://bucket or s3://bucket/prefix");
        }
        let needed = |name: &str| setting(&[name]).with_context(|| format!("set {name}"));
        let credentials = Credentials {
            key: needed("AWS_ACCESS_KEY_ID")?,
            secret: needed("AWS_SECRET_ACCESS_KEY")?,
            session: setting(&["AWS_SESSION_TOKEN"]),
        };
        let region = setting(&["AWS_REGION", "AWS_DEFAULT_REGION"]);
        let region = region.unwrap_or_else(|| DEFAULT_REGION.into());
        let address = setting(&["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"])
            .unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
        Ok(Self::new(
            endpoint(&address)?,
            name,
            prefix,
            region,
            credentials,
        ))
    }

    fn new(
        endpoint: Url,
        name: &str,
        prefix: &str,
        region: String,
        credentials: Credentials,
    ) -> Self {
        let prefix = match prefix.trim_matches('/') {
            "" => String::new(),
            prefix => format!("{prefix}/"),
        };
        Self(Arc::new(Inner {
            agent: super::client::agent(),
            endpoint,
            name: name.into(),
            prefix,
            region,
            credentials,
        }))
    }

    /// Fail unless the bucket can be used and never replaces an object that exists. Publishing
    /// relies on that: without it, two pushes at once could silently undo one of them.
    pub async fn check(&self) -> Result<()> {
        let refuses = "write to it without replacing anything (`If-None-Match: *`)";
        // Refused the first time if an earlier start left it.
        for _ in 0..2 {
            let probe = |bucket: &Inner| bucket.create(PROBE, b"memex");
            if !self.run(probe).await.context(refuses)? {
                return Ok(());
            }
        }
        bail!("this storage replaced an object although `If-None-Match: *` asked it not to")
    }

    /// Run on a thread that may block.
    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Inner) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let inner = self.0.clone();
        tokio::task::spawn_blocking(move || work(&inner)).await?
    }
}

impl Inner {
    fn send(&self, call: &Call) -> Result<Answer> {
        let path = format!("/{}/{}", self.name, call.key);
        let path = encode(path.trim_end_matches('/'), true);
        let query: Vec<String> = call
            .query
            .iter()
            .map(|(name, value)| format!("{}={}", encode(name, false), encode(value, false)))
            .collect();
        let query = query.join("&");
        let host = authority(&self.endpoint)?;
        let mut headers = vec![("host", host.as_str())];
        headers.extend(call.headers);
        let signed = self.sign(call, &path, &query, headers, Utc::now());
        let mut uri = format!("{}://{host}{path}", self.endpoint.scheme());
        if !query.is_empty() {
            write!(uri, "?{query}")?;
        }
        let mut request = ureq::http::Request::builder().method(call.method).uri(uri);
        for (name, value) in &signed {
            request = request.header(*name, value);
        }
        let context = || format!("contact {host}");
        let mut response = match call.method {
            "PUT" => self.agent.run(request.body(call.body)?),
            _ => self.agent.run(request.body(())?),
        }
        .with_context(context)?;
        let status = response.status().as_u16();
        let body = response.body_mut().with_config().limit(MAX_ANSWER_BYTES);
        Ok(Answer {
            status,
            body: body.read_to_vec().with_context(context)?,
        })
    }

    /// All headers to send except `host`, including the signature. This is AWS Signature Version 4.
    fn sign<'a>(
        &self,
        call: &Call,
        path: &str,
        query: &str,
        headers: Vec<(&'a str, &str)>,
        now: DateTime<Utc>,
    ) -> Vec<(&'a str, String)> {
        let time = now.format("%Y%m%dT%H%M%SZ").to_string();
        let day = &time[..8];
        let digest = super::hex(&Sha256::digest(call.body));
        let mut headers: Vec<(&str, String)> = headers
            .into_iter()
            .map(|(name, value)| (name, value.to_string()))
            .collect();
        headers.push(("x-amz-content-sha256", digest.clone()));
        headers.push(("x-amz-date", time.clone()));
        if let Some(session) = &self.credentials.session {
            headers.push(("x-amz-security-token", session.clone()));
        }
        headers.sort();
        let names: Vec<&str> = headers.iter().map(|(name, _)| *name).collect();
        let names = names.join(";");
        let mut canonical = format!("{}\n{path}\n{query}\n", call.method);
        for (name, value) in &headers {
            canonical += &format!("{name}:{value}\n");
        }
        canonical += &format!("\n{names}\n{digest}");
        let scope = format!("{day}/{}/s3/aws4_request", self.region);
        let canonical = super::hex(&Sha256::digest(canonical));
        let text = format!("AWS4-HMAC-SHA256\n{time}\n{scope}\n{canonical}");
        let secret = format!("AWS4{}", self.credentials.secret).into_bytes();
        let key = [day, &self.region, "s3", "aws4_request", &text]
            .iter()
            .fold(secret, |key, part| hmac(&key, part));
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope},SignedHeaders={names},Signature={}",
            self.credentials.key,
            super::hex(&key)
        );
        headers.retain(|(name, _)| *name != "host");
        headers.push(("authorization", authorization));
        headers
    }

    /// Retry what a repeat can fix. Also returns whether it was repeated.
    fn call(&self, call: &Call) -> Result<(Answer, bool)> {
        let mut wait = Duration::from_millis(200);
        for attempt in 1.. {
            let answer = self.send(call);
            // 409 is a write that met another one of the same object, which may still fail.
            let temporary = match &answer {
                Ok(answer) => matches!(answer.status, 409 | 429 | 500..),
                Err(_) => true,
            };
            if !temporary || attempt == ATTEMPTS {
                return Ok((answer?, attempt > 1));
            }
            std::thread::sleep(wait);
            wait *= 3;
        }
        unreachable!()
    }

    fn key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    fn get(&self, key: &str, range: Option<Range<u64>>) -> Result<Option<Vec<u8>>> {
        let range = range.map(|range| format!("bytes={}-{}", range.start, range.end - 1));
        let headers: Vec<_> = range
            .iter()
            .map(|range| ("range", range.as_str()))
            .collect();
        let (answer, _) = self.call(&Call {
            method: "GET",
            key: &self.key(key),
            headers: &headers,
            ..Call::default()
        })?;
        let expected = if range.is_some() { 206 } else { 200 };
        match answer.status {
            status if status == expected => Ok(Some(answer.body)),
            404 if element(&answer.text(), "Code") != Some("NoSuchBucket") => Ok(None),
            _ => Err(answer.error("read", key)),
        }
    }

    fn create(&self, key: &str, body: &[u8]) -> Result<bool> {
        let (answer, repeated) = self.call(&Call {
            method: "PUT",
            key: &self.key(key),
            headers: &[("if-none-match", "*")],
            body,
            ..Call::default()
        })?;
        match answer.status {
            200 => Ok(true),
            // The attempt before may have succeeded although its answer was lost.
            412 if repeated => Ok(self.get(key, None)?.is_some_and(|there| there == body)),
            412 => Ok(false),
            _ => Err(answer.error("write", key)),
        }
    }

    fn list(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let prefix = self.key(prefix);
        let mut found = Vec::new();
        let mut next: Option<String> = None;
        loop {
            let mut query = vec![("list-type", "2"), ("prefix", prefix.as_str())];
            if let Some(next) = &next {
                query.insert(0, ("continuation-token", next));
            }
            let (answer, _) = self.call(&Call {
                method: "GET",
                query: &query,
                ..Call::default()
            })?;
            if answer.status != 200 {
                return Err(answer.error("list", &prefix));
            }
            let text = answer.text();
            for object in text.split("<Contents>").skip(1) {
                let listed = || {
                    let key = unescape(element(object, "Key")?);
                    let bytes = element(object, "Size")?.parse().ok()?;
                    Some((key.strip_prefix(&self.prefix)?.to_string(), bytes))
                };
                found.push(listed().context("unexpected listing from the storage")?);
            }
            next = element(&text, "NextContinuationToken").map(unescape);
            if element(&text, "IsTruncated") != Some("true") {
                return Ok(found);
            }
            if next.is_none() {
                bail!("the storage did not say how its listing continues");
            }
        }
    }

    fn delete(&self, key: &str) -> Result<()> {
        let (answer, _) = self.call(&Call {
            method: "DELETE",
            key: &self.key(key),
            ..Call::default()
        })?;
        match answer.status {
            200 | 204 | 404 => Ok(()),
            _ => Err(answer.error("delete", key)),
        }
    }
}

impl Answer {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    fn error(&self, action: &str, key: &str) -> anyhow::Error {
        let text = self.text();
        let said = |name| element(&text, name).map(unescape).unwrap_or_default();
        let (code, message) = (said("Code"), said("Message"));
        anyhow!(
            "{action} {key}: the storage answered {} {code} {message}",
            self.status
        )
    }
}

impl Store for Bucket {
    type Error = String;

    async fn get(&self, key: &str, range: Option<Range<u64>>) -> Result<Option<Vec<u8>>, String> {
        let key = key.to_string();
        let result = self.run(move |bucket| bucket.get(&key, range)).await;
        result.map_err(describe)
    }

    async fn create(&self, key: &str, body: Vec<u8>) -> Result<bool, String> {
        let key = key.to_string();
        let result = self.run(move |bucket| bucket.create(&key, &body)).await;
        result.map_err(describe)
    }

    async fn list(&self, prefix: &str) -> Result<Vec<(String, u64)>, String> {
        let prefix = prefix.to_string();
        let result = self.run(move |bucket| bucket.list(&prefix)).await;
        result.map_err(describe)
    }

    async fn delete(&self, key: &str) -> Result<(), String> {
        let key = key.to_string();
        let result = self.run(move |bucket| bucket.delete(&key)).await;
        result.map_err(describe)
    }

    async fn persist(&self) -> Result<(), String> {
        // Writes are durable once acknowledged.
        Ok(())
    }
}

fn describe(error: anyhow::Error) -> String {
    format!("{error:#}")
}

fn hmac(key: &[u8], text: &str) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes keys of any length");
    mac.update(text.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

/// Host and port as an HTTP client sends them: a scheme's own port is left out.
fn authority(url: &Url) -> Result<String> {
    let host = url.host_str().context("the endpoint has no host")?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.into(),
    })
}

fn encode(text: &str, is_path: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char)
            }
            b'/' if is_path => out.push('/'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// What is in the first element with this name. The answers read here do not nest a name.
fn element<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let (_, rest) = xml.split_once(&format!("<{name}>"))?;
    Some(rest.split_once(&format!("</{name}>"))?.0)
}

fn unescape(text: &str) -> String {
    [
        ("&lt;", "<"),
        ("&gt;", ">"),
        ("&quot;", "\""),
        ("&apos;", "'"),
        ("&#34;", "\""),
        ("&#39;", "'"),
    ]
    .iter()
    .fold(text.to_string(), |text, (from, to)| text.replace(from, to))
    // Last, so that it does not create one of the others.
    .replace("&amp;", "&")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use std::sync::Mutex;

    fn bucket(address: &str, prefix: &str) -> Bucket {
        let credentials = Credentials {
            key: "AKIAIOSFODNN7EXAMPLE".into(),
            secret: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session: None,
        };
        let endpoint = endpoint(address).unwrap();
        Bucket::new(
            endpoint,
            "examplebucket",
            prefix,
            DEFAULT_REGION.into(),
            credentials,
        )
    }

    /// Amazon's own examples, from "Signature Calculations for the Authorization Header".
    #[test]
    fn signatures_match_amazons_examples() {
        let bucket = bucket("https://s3.amazonaws.com", "");
        let host = ("host", "examplebucket.s3.amazonaws.com");
        let at = "2013-05-24T00:00:00Z".parse().unwrap();
        let get = Call {
            method: "GET",
            ..Call::default()
        };
        let signature = |path, query, headers| {
            let signed = bucket.0.sign(&get, path, query, headers, at);
            let (_, authorization) = signed.last().unwrap();
            authorization.rsplit_once('=').unwrap().1.to_string()
        };
        assert_eq!(
            signature("/test.txt", "", vec![host, ("range", "bytes=0-9")]),
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        assert_eq!(
            signature("/", "max-keys=2&prefix=J", vec![host]),
            "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
        );
    }

    /// Answers each request with what `answer` says about its method, address and body.
    fn serve(
        answer: impl Fn(&str, &str, &[u8]) -> (u16, String) + Send + Sync + 'static,
    ) -> (tokio::runtime::Runtime, String) {
        use axum::body::Bytes;
        use axum::http::{Method, Uri};
        let answer = Arc::new(answer);
        let handler = move |method: Method, uri: Uri, body: Bytes| async move {
            let (status, text) = answer(method.as_str(), &uri.to_string(), &body);
            (StatusCode::from_u16(status).unwrap(), text)
        };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let router = axum::Router::new().fallback(handler);
        runtime.spawn(async move { axum::serve(listener, router).await });
        (runtime, url)
    }

    #[test]
    fn storage_that_replaces_objects_is_refused() {
        let (runtime, url) = serve(|_, _, _| (200, String::new()));
        let error = runtime.block_on(bucket(&url, "").check()).unwrap_err();
        assert!(error.to_string().contains("replaced an object"), "{error}");

        let (runtime, url) = serve(|_, _, _| (501, "<Code>NotImplemented</Code>".into()));
        let error = runtime.block_on(bucket(&url, "").check()).unwrap_err();
        assert!(format!("{error:#}").contains("NotImplemented"), "{error:#}");
    }

    #[test]
    fn a_write_whose_answer_was_lost_still_counts() {
        let stored: Mutex<Vec<u8>> = Mutex::default();
        let (runtime, url) = serve(move |method, _, body| {
            let mut stored = stored.lock().unwrap();
            match method {
                "GET" => (200, String::from_utf8(stored.clone()).unwrap()),
                _ if stored.is_empty() => {
                    *stored = body.to_vec();
                    (500, String::new())
                }
                _ => (412, String::new()),
            }
        });
        let bucket = bucket(&url, "");
        let create = |body: &str| {
            runtime
                .block_on(bucket.create("head", body.into()))
                .unwrap()
        };
        assert!(create("mine"));
        assert!(!create("another"));
    }

    #[test]
    fn listings_continue_until_their_end() {
        let (runtime, url) = serve(|_, uri, _| {
            assert!(uri.starts_with("/examplebucket?"), "{uri}");
            assert!(uri.contains("prefix=team%2Fheads%2F"), "{uri}");
            let object = |key, bytes| {
                format!("<Contents><Key>team/heads/{key}</Key><Size>{bytes}</Size></Contents>")
            };
            let page = match uri.contains("continuation-token=a%26b%3D") {
                false => format!(
                    "<IsTruncated>true</IsTruncated>{}{}\
                     <NextContinuationToken>a&amp;b=</NextContinuationToken>",
                    object("a/1", 5),
                    object("b/1", 6),
                ),
                true => format!("<IsTruncated>false</IsTruncated>{}", object("c/1", 7)),
            };
            (200, format!("<ListBucketResult>{page}</ListBucketResult>"))
        });
        let listed = runtime
            .block_on(bucket(&url, "/team/").list("heads/"))
            .unwrap();
        let expected = [("heads/a/1", 5), ("heads/b/1", 6), ("heads/c/1", 7)];
        assert_eq!(
            listed,
            expected.map(|(key, bytes)| (key.to_string(), bytes))
        );
    }
}
