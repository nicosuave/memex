use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, mpsc::SyncSender},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::never::NeverSessionManager,
};
use tokio::sync::{Semaphore, oneshot};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tower_http::cors::{AllowHeaders, Any, CorsLayer};

use super::{MemexServer, oauth::OAuthServer, tasks::TaskOwner};
use crate::{
    config::Paths,
    web_auth::{self, WebAuth},
};

/// Connections open at once. A daemon started by launchd may have as few as 256
/// files open, and the index needs some of them.
const MAX_CONNECTIONS: usize = 128;
/// How long a connection may take over a request's head, and stay open between
/// requests. Proxies keep idle connections for 90 seconds, so they let go first.
const HEAD_WAIT: Duration = Duration::from_secs(100);
/// How long a request's body may take in all. Anyone may send one to the login.
const BODY_WAIT: Duration = Duration::from_secs(30);
/// The most that the MCP transport accepts.
const MAX_BODY: usize = 4 * 1024 * 1024;
/// How long requests in progress may take to finish when the server stops.
const DRAIN_WAIT: Duration = Duration::from_secs(5);

/// Take in the whole body before the request is handled, so that a client that
/// stops sending does not hold its connection for good.
async fn receive_body(request: Request, next: Next) -> Response {
    let (head, body) = request.into_parts();
    match timeout(BODY_WAIT, to_bytes(body, MAX_BODY)).await {
        Ok(Ok(body)) => next.run(Request::from_parts(head, Body::from(body))).await,
        Ok(Err(_)) => (
            StatusCode::PAYLOAD_TOO_LARGE,
            "the request body is too large or was interrupted",
        )
            .into_response(),
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            [(header::CONNECTION, "close")],
            "the request body did not arrive in time",
        )
            .into_response(),
    }
}

/// Serve until `stop` resolves, then let requests in progress finish briefly.
async fn serve(listener: TcpListener, app: Router, stop: impl Future<Output = ()>) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let (stopping, _) = tokio::sync::watch::channel(false);
    let mut connections = JoinSet::new();
    tokio::pin!(stop);
    loop {
        let stream = tokio::select! {
            () = &mut stop => break,
            Some(_) = connections.join_next() => continue,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => stream,
                Err(error) => {
                    eprintln!("MCP cannot accept a connection: {error}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            },
        };
        // Closing it at once tells the client, and frees the file.
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let service = TowerToHyperService::new(app.clone());
        let mut stopping = stopping.subscribe();
        connections.spawn(async move {
            let _slot = slot;
            let connection = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HEAD_WAIT)
                .serve_connection(TokioIo::new(stream), service);
            tokio::pin!(connection);
            tokio::select! {
                _ = &mut connection => {}
                () = async { let _ = stopping.wait_for(|stopping| *stopping).await; } => {
                    connection.as_mut().graceful_shutdown();
                    let _ = connection.await;
                }
            }
        });
    }
    drop(listener);
    stopping.send_replace(true);
    let _ = timeout(DRAIN_WAIT, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
}

#[derive(Debug, Clone)]
pub struct HttpOptions {
    pub listen: SocketAddr,
    pub allowed_hosts: Vec<String>,
    pub allowed_origins: Vec<String>,
    pub public_url: Option<String>,
}

pub(super) enum Shutdown {
    Signal,
    Receiver(oneshot::Receiver<()>),
}

struct Access {
    auth: Arc<WebAuth>,
    oauth: Option<Arc<OAuthServer>>,
    oauth_checks: Arc<Semaphore>,
    origins: Vec<HeaderValue>,
}

async fn authorize(
    State(access): State<Arc<Access>>,
    mut request: Request,
    next: Next,
) -> Response {
    // Check every Origin, including preflight, before CORS can short-circuit.
    // An empty allowlist denies browser origins; clients without Origin still
    // need the bearer token. Cookie and query-string credentials are not used.
    for origin in request.headers().get_all(header::ORIGIN) {
        if !access.origins.contains(origin) {
            return (StatusCode::FORBIDDEN, "origin is not allowed").into_response();
        }
    }
    if request.method() != Method::OPTIONS {
        let mut values = request.headers().get_all(header::AUTHORIZATION).iter();
        let token = values
            .next()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token.to_owned());
        let owner = if values.next().is_some() {
            None
        } else if let Some(token) = token {
            // With a login, the owner key only approves apps. Otherwise it would
            // be a password to all history that works from the internet and
            // never expires.
            if let Some(oauth) = &access.oauth {
                let Ok(permit) = access.oauth_checks.clone().try_acquire_owned() else {
                    return (StatusCode::TOO_MANY_REQUESTS, "authentication is busy")
                        .into_response();
                };
                let oauth = oauth.clone();
                // SQLite work cannot block transport I/O or fill an unbounded
                // queue when unauthenticated requests arrive concurrently.
                match tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    oauth.authorize_access(&token)
                })
                .await
                {
                    Ok(Ok(grant)) => grant.as_deref().map(TaskOwner::oauth_grant),
                    _ => {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            "authentication unavailable",
                        )
                            .into_response();
                    }
                }
            } else {
                access.auth.authorize_bearer(&token).then(TaskOwner::bearer)
            }
        } else {
            None
        };
        let Some(owner) = owner else {
            let challenge = access
                .oauth
                .as_ref()
                .map_or_else(|| "Bearer".to_owned(), |oauth| oauth.challenge());
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, challenge)],
                "bearer token required",
            )
                .into_response();
        };
        // Tasks belong to the credential that started them.
        request.extensions_mut().insert(owner);
    }
    next.run(request).await
}

pub(super) async fn run(
    root: Option<PathBuf>,
    options: HttpOptions,
    ready: Option<SyncSender<std::result::Result<SocketAddr, String>>>,
    shutdown: Shutdown,
    task_after: std::time::Duration,
) -> Result<()> {
    let startup = async {
        let paths = Paths::new(root.clone())?;
        let auth = Arc::new(WebAuth::load_or_create(&paths)?);
        let oauth = options
            .public_url
            .as_deref()
            .map(|url| OAuthServer::new(&paths, url, auth.clone()))
            .transpose()?
            .map(Arc::new);
        let mut allowed_origins = options.allowed_origins;
        if let Some(oauth) = &oauth {
            allowed_origins.push(oauth.origin().to_owned());
        }
        let origins = allowed_origins
            .iter()
            .map(|origin| {
                ensure!(origin != "*", "allowed origins must be explicit, not '*'");
                origin
                    .parse::<HeaderValue>()
                    .context("invalid allowed origin")
            })
            .collect::<Result<Vec<_>>>()?;
        let access = Arc::new(Access {
            auth,
            oauth: oauth.clone(),
            oauth_checks: Arc::new(Semaphore::new(16)),
            origins: origins.clone(),
        });
        let mut config = StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_allowed_origins(allowed_origins);
        config.allowed_hosts.extend(options.allowed_hosts);
        if let Some(oauth) = &oauth {
            let public_url = url::Url::parse(oauth.origin())?;
            config
                .allowed_hosts
                .push(public_url[url::Position::BeforeHost..url::Position::AfterPort].to_owned());
        }
        let cancellation = config.cancellation_token.clone();
        // Every HTTP request gets an SDK handler, but all handlers share the same
        // retrieval semaphore so opening more connections cannot bypass the limit.
        // Responses leave the machine (possibly to a hosted client over OAuth), so they are
        // redacted regardless of what the index holds.
        let egress = crate::config::UserConfig::load(&paths)?.egress_redactor()?;
        let server = MemexServer::new(root)
            .with_egress_redaction(egress)
            .with_task_after(task_after);
        let service = StreamableHttpService::<MemexServer, NeverSessionManager>::new(
            move || Ok(server.clone()),
            Default::default(),
            config,
        );
        let cors = CorsLayer::new()
            .allow_origin(origins)
            .allow_methods([Method::POST])
            // MCP adds protocol headers as it evolves (including Mcp-Param-*).
            // Origins are explicitly allowlisted and credentials remain bearer-only.
            .allow_headers(AllowHeaders::mirror_request())
            .expose_headers(Any);
        // Local clients keep using /mcp when the public URL has a path.
        let mut resource = Router::new().nest_service("/mcp", service.clone());
        if let Some(path) = oauth.as_ref().map(|oauth| oauth.path())
            && !path.is_empty()
        {
            resource = resource.nest_service(&format!("{path}/mcp"), service);
        }
        let protected = resource
            .layer(cors)
            .layer(middleware::from_fn(receive_body))
            .layer(middleware::from_fn_with_state(access, authorize));
        // Health is deliberately outside resource authorization so the daemon
        // can distinguish this listener without exposing any private state.
        let mut app = Router::new()
            .route("/healthz", get(|| async { "memex-mcp" }))
            .merge(protected);
        // OAuth discovery and consent must remain reachable before authorization;
        // the MCP resource middleware above still protects every tool request.
        if let Some(oauth) = &oauth {
            app = app.merge(
                oauth
                    .clone()
                    .router()
                    .layer(middleware::from_fn(receive_body)),
            );
        }
        let listener = TcpListener::bind(options.listen).await?;
        Ok::<_, anyhow::Error>((paths, oauth, listener, app, cancellation))
    }
    .await;
    let (paths, oauth, listener, app, cancellation) = match startup {
        Ok(startup) => startup,
        Err(error) => {
            if let Some(ready) = ready {
                let _ = ready.send(Err(error.to_string()));
            }
            return Err(error);
        }
    };
    let local_addr = listener.local_addr()?;
    eprintln!("MCP listening on http://{}/mcp", listener.local_addr()?);
    if let Some(oauth) = &oauth {
        eprintln!("MCP OAuth endpoint: {}", oauth.resource());
    }
    eprintln!(
        "MCP {} file: {}",
        if oauth.is_some() {
            "owner key"
        } else {
            "bearer token"
        },
        web_auth::token_path(&paths).display()
    );
    if let Some(ready) = ready {
        ready
            .send(Ok(local_addr))
            .map_err(|_| anyhow!("MCP startup receiver dropped"))?;
    }
    match shutdown {
        Shutdown::Signal => {
            serve(listener, app, async {
                let _ = tokio::signal::ctrl_c().await;
                cancellation.cancel();
            })
            .await;
        }
        // Embedded shutdown must remain bounded even if a client holds an
        // incomplete request open. The dedicated runtime then gets one second
        // to release its tasks.
        Shutdown::Receiver(receiver) => {
            tokio::select! {
                () = serve(listener, app, std::future::pending()) => {}
                _ = receiver => {}
            }
        }
    }
    cancellation.cancel();
    Ok(())
}
