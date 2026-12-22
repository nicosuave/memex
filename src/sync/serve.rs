//! Host a depot over a directory: a home server, a VPS, or a Modal Volume.

use anyhow::{Context, Result, anyhow, bail};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use memex_depot::{Depot, Method, PART_BYTES, Request, Store};
use std::fs;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const SECRET_VARIABLE: &str = "MEMEX_DEPOT_SECRET";

pub struct Files {
    root: PathBuf,
    /// Run before a commit is acknowledged, for filesystems that need more than fsync.
    persist_command: Option<String>,
}

impl Files {
    pub fn new(root: &Path, persist_command: Option<String>) -> Result<Self> {
        fs::create_dir_all(root.join("tmp"))?;
        Ok(Self {
            root: root.to_path_buf(),
            persist_command,
        })
    }
}

impl Store for Files {
    type Error = io::Error;

    async fn get(&self, key: &str, range: Option<Range<u64>>) -> io::Result<Option<Vec<u8>>> {
        let mut file = match fs::File::open(self.root.join(key)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut body = Vec::new();
        match range {
            Some(range) => {
                file.seek(SeekFrom::Start(range.start))?;
                file.take(range.end - range.start).read_to_end(&mut body)?;
            }
            None => {
                file.read_to_end(&mut body)?;
            }
        }
        Ok(Some(body))
    }

    async fn create(&self, key: &str, body: Vec<u8>) -> io::Result<bool> {
        let path = self.root.join(key);
        if path.exists() {
            return Ok(false);
        }
        let parent = path.parent().unwrap_or(&self.root);
        fs::create_dir_all(parent)?;
        let mut file = tempfile::NamedTempFile::new_in(self.root.join("tmp"))?;
        file.write_all(&body)?;
        file.as_file().sync_all()?;
        match file.persist_noclobber(&path) {
            Ok(_) => {}
            Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => return Ok(false),
            Err(error) => return Err(error.error),
        }
        #[cfg(unix)]
        for directory in parent
            .ancestors()
            .take_while(|path| path.starts_with(&self.root))
        {
            fs::File::open(directory)?.sync_all()?;
        }
        Ok(true)
    }

    async fn list(&self, prefix: &str) -> io::Result<Vec<(String, u64)>> {
        // The depot only lists whole directories.
        let mut found = Vec::new();
        let mut pending = vec![prefix.trim_end_matches('/').to_string()];
        while let Some(directory) = pending.pop() {
            let entries = match fs::read_dir(self.root.join(&directory)) {
                Ok(entries) => entries,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            for entry in entries {
                let entry = entry?;
                let key = format!("{directory}/{}", entry.file_name().to_string_lossy());
                match entry.metadata() {
                    Ok(metadata) if metadata.is_dir() => pending.push(key),
                    Ok(metadata) => found.push((key, metadata.len())),
                    // Deleted since the directory was read.
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
        }
        found.sort();
        Ok(found)
    }

    async fn delete(&self, key: &str) -> io::Result<()> {
        let path = self.root.join(key);
        match fs::remove_file(&path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
        // Succeeds only once the directory is empty.
        let _ = path.parent().map(fs::remove_dir);
        Ok(())
    }

    async fn persist(&self) -> io::Result<()> {
        let Some(command) = &self.persist_command else {
            return Ok(());
        };
        let status = std::process::Command::new("sh")
            .args(["-c", command])
            .status()?;
        if status.success() {
            Ok(())
        } else {
            Err(io::Error::other(format!(
                "persist command failed: {status}"
            )))
        }
    }
}

/// The signing secret from the environment, else from the depot's directory, created on first
/// use so that self-hosting needs no setup.
pub fn secret(data: &Path, create: bool) -> Result<Vec<u8>> {
    if let Ok(secret) = std::env::var(SECRET_VARIABLE) {
        return Ok(secret.trim().as_bytes().to_vec());
    }
    let path = data.join("secret");
    if !path.exists() {
        if !create {
            bail!("no depot secret: set {SECRET_VARIABLE}, or pass the depot's --data directory");
        }
        fs::create_dir_all(data)?;
        let mut random = [0u8; 32];
        getrandom::fill(&mut random)
            .map_err(|error| anyhow!("secure random generation failed: {error}"))?;
        let secret = super::hex(&random);
        // Created owner-only, and never replaces a secret another process just wrote.
        let mut file = tempfile::NamedTempFile::new_in(data)?;
        file.write_all(secret.as_bytes())?;
        file.as_file().sync_all()?;
        let _ = file.persist_noclobber(&path);
    }
    let secret = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
    Ok(secret.trim_ascii().to_vec())
}

pub fn router(depot: Depot<Files>) -> axum::Router {
    axum::Router::new()
        .fallback(answer)
        .layer(DefaultBodyLimit::max(PART_BYTES as usize + 1))
        .with_state(Arc::new(depot))
}

async fn answer(
    State(depot): State<Arc<Depot<Files>>>,
    method: axum::http::Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let method = match method.as_str() {
        "GET" => Method::Get,
        "PUT" => Method::Put,
        "DELETE" => Method::Delete,
        _ => return StatusCode::METHOD_NOT_ALLOWED.into_response(),
    };
    // File access blocks, so it runs off the async threads.
    let runtime = tokio::runtime::Handle::current();
    let reply = tokio::task::spawn_blocking(move || {
        let text = |name| headers.get(name).and_then(|value| value.to_str().ok());
        runtime.block_on(depot.handle(Request {
            method,
            path: uri.path(),
            authorization: text(header::AUTHORIZATION),
            range: text(header::RANGE),
            body: body.into(),
            now_ms: chrono::Utc::now().timestamp_millis().max(0) as u64,
        }))
    })
    .await;
    let Ok(reply) = reply else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let kind = if reply.json {
        "application/json"
    } else {
        "application/octet-stream"
    };
    let status = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, [(header::CONTENT_TYPE, kind)], reply.body).into_response()
}

pub fn run(data: &Path, listen: &str, persist_command: Option<String>) -> Result<()> {
    let depot = Depot {
        secret: secret(data, true)?,
        store: Files::new(data, persist_command)?,
    };
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .with_context(|| format!("listen on {listen}"))?;
        eprintln!(
            "depot {} on http://{}",
            data.display(),
            listener.local_addr()?
        );
        axum::serve(listener, router(depot))
            .with_graceful_shutdown(async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await?;
        Ok(())
    })
}
