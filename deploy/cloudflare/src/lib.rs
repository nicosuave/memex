//! Host a depot on Cloudflare: R2 for storage, a stateless Worker for HTTP.
//!
//! R2 reads are strongly consistent and `If-None-Match: *` creates atomically, which is all the
//! depot needs, so there is no Durable Object.

use memex_depot::{Depot, Method, Request as DepotRequest, Store};
use std::ops::Range;
use worker::{Bucket, Conditional, Context, Date, Env, Request, Response, Result, event};

struct R2(Bucket);

impl Store for R2 {
    type Error = worker::Error;

    async fn get(&self, key: &str, range: Option<Range<u64>>) -> Result<Option<Vec<u8>>> {
        let mut get = self.0.get(key);
        if let Some(range) = range {
            get = get.range(worker::Range::OffsetWithLength {
                offset: range.start,
                length: range.end - range.start,
            });
        }
        let Some(object) = get.execute().await? else {
            return Ok(None);
        };
        match object.body() {
            Some(body) => Ok(Some(body.bytes().await?)),
            None => Ok(None),
        }
    }

    async fn create(&self, key: &str, body: Vec<u8>) -> Result<bool> {
        let absent = Conditional {
            etag_matches: None,
            etag_does_not_match: Some("*".into()),
            uploaded_before: None,
            uploaded_after: None,
        };
        Ok(self
            .0
            .put(key, body)
            .only_if(absent)
            .execute()
            .await?
            .is_some())
    }

    async fn list(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
        let mut found = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut list = self.0.list().prefix(prefix);
            if let Some(cursor) = cursor.take() {
                list = list.cursor(cursor);
            }
            let page = list.execute().await?;
            found.extend(
                page.objects()
                    .iter()
                    .map(|object| (object.key(), object.size() as u64)),
            );
            cursor = page.cursor();
            if !page.truncated() || cursor.is_none() {
                return Ok(found);
            }
        }
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.0.delete(key).await
    }

    async fn persist(&self) -> Result<()> {
        // R2 writes are durable once acknowledged.
        Ok(())
    }
}

#[event(fetch)]
async fn fetch(mut request: Request, env: Env, _: Context) -> Result<Response> {
    let method = match request.method() {
        worker::Method::Get => Method::Get,
        worker::Method::Put => Method::Put,
        worker::Method::Delete => Method::Delete,
        _ => return Response::error("method not allowed", 405),
    };
    let depot = Depot {
        store: R2(env.bucket("DEPOT")?),
        secret: env.secret("MEMEX_DEPOT_SECRET")?.to_string().trim().into(),
    };
    let path = request.path();
    let headers = request.headers().clone();
    let (authorization, range) = (headers.get("Authorization")?, headers.get("Range")?);
    let body = match method {
        Method::Put => request.bytes().await?,
        _ => Vec::new(),
    };
    let reply = depot
        .handle(DepotRequest {
            method,
            path: &path,
            authorization: authorization.as_deref(),
            range: range.as_deref(),
            body,
            now_ms: Date::now().as_millis(),
        })
        .await;
    let response = Response::from_bytes(reply.body)?.with_status(reply.status);
    let kind = if reply.json {
        "application/json"
    } else {
        "application/octet-stream"
    };
    response.headers().set("Content-Type", kind)?;
    Ok(response)
}
