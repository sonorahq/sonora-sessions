//! The Sonora Session server. Sonora clients open a session here, get a six-digit code to share,
//! and every member's playback follows whatever anyone in the session plays.

mod clean;
mod hub;
mod inbox;
mod outbox;
mod protocol;
mod proxy;
mod saved;
mod socket;
mod stats;

use std::io::{ErrorKind, Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result};
use axum::Router;
use axum::extract::{ConnectInfo, Extension, State, WebSocketUpgrade};
use axum::http::{HeaderMap, Request, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;
use tower_service::Service as _;
use tracing_subscriber::EnvFilter;

use crate::hub::{Hub, Turned};
use crate::inbox::{Counted, Slot};
use crate::proxy::Trusted;
use crate::stats::Stats;

/// What every request handler shares.
struct Server {
    hub: Arc<Hub>,
    trusted: Trusted,
}

/// The port the server listens on when `PORT` names none.
const PORT: u16 = 8080;
/// The largest message a client may send. A state with a full queue of tracks stays well under it.
const MAX_MESSAGE: usize = 512 << 10;
/// How much a connection reads from its socket at a time. Messages are small, and the default of
/// 128 KiB held for every open connection was most of the memory the server used.
const READ_BUFFER: usize = 4 << 10;
/// How far writes to one slow connection may pile up before they fail. It has room for the
/// largest message.
const MAX_WRITE_BUFFER: usize = 1 << 20;
/// How many connections the server holds at once when `MAX_CONNECTIONS` names no other number.
/// An idle connection takes about 9 KiB, so this stays far inside a small container.
const MAX_CONNECTIONS: usize = 20_000;
/// Files the process keeps for itself beyond its connections: the listener, logs and the like.
const SPARE_FILES: u64 = 64;
/// How long a client may take to send the head of a request, which is also how long a connection
/// may stay open without one. A session's own connection is past this once it is a WebSocket.
const HEAD: Duration = Duration::from_secs(15);
/// The most a connection may send as the head of a request.
const MAX_HEAD: usize = 16 << 10;
/// How long to wait before taking connections again when the system has no room for another.
const CROWDED: Duration = Duration::from_secs(1);
/// How often sessions nobody came back to, or with one person left for too long, are closed.
const SWEEP: Duration = Duration::from_secs(30);

#[tokio::main]
async fn main() -> Result<()> {
    let port = match std::env::var("PORT") {
        Ok(port) => port.parse().context("cannot read PORT")?,
        Err(_) => PORT,
    };
    if std::env::args().nth(1).as_deref() == Some("health") {
        return health(port);
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| "sonora_sessions=info".into()),
        )
        .init();

    // every connection holds a file, and the soft limit a container starts with is far below
    // what the hard limit allows
    let files = match rlimit::increase_nofile_limit(u64::MAX) {
        Ok(limit) => limit,
        Err(error) => {
            tracing::warn!("cannot raise the open files limit: {error}");
            1024
        }
    };
    let wanted = match std::env::var("MAX_CONNECTIONS") {
        Ok(max) => max.parse().context("cannot read MAX_CONNECTIONS")?,
        Err(_) => MAX_CONNECTIONS,
    };
    // a connection past the open files limit would fail anyway, so the server never takes it
    let capacity = wanted.min(files.saturating_sub(SPARE_FILES) as usize);
    tracing::info!("taking up to {capacity} connections, with {files} open files allowed");

    let hub = Arc::new(Hub::new(capacity));
    let file = std::env::var_os("SESSIONS_FILE")
        .filter(|file| !file.is_empty())
        .map(PathBuf::from);
    let sweeper = hub.clone();
    tokio::spawn(async move {
        let mut every = tokio::time::interval(SWEEP);
        loop {
            every.tick().await;
            sweeper.sweep();
        }
    });

    let stats = Stats::from_env(hub.clone()).context("cannot keep stats")?;
    let app = Router::new()
        .route("/", get(|| async { "sonora-sessions" }))
        .route("/health", get(|| async { "ok" }))
        .route("/ws", get(upgrade))
        .with_state(Arc::new(Server {
            hub: hub.clone(),
            trusted: Trusted::from_env().context("cannot read TRUSTED_PROXIES")?,
        }))
        .merge(stats.map(Stats::router).unwrap_or_default());
    let listener = TcpListener::bind(("0.0.0.0", port))
        .await
        .with_context(|| format!("cannot listen on port {port}"))?;
    // reading the file deletes it, so nothing after this may keep the server from starting
    if let Some(file) = &file {
        match saved::restore(&hub, file) {
            Ok(0) => {}
            Ok(sessions) => tracing::info!("took up {sessions} sessions from before the restart"),
            Err(error) => tracing::warn!("starting without the earlier sessions: {error:#}"),
        }
    }
    tracing::info!("listening on port {port}");
    tokio::select! {
        () = serve(listener, app, hub.clone()) => {}
        () = shutdown() => {}
    }
    if let Some(file) = &file {
        match saved::save(&hub, file) {
            Ok(sessions) => tracing::info!("saved {sessions} sessions for the next start"),
            Err(error) => tracing::error!("the sessions are lost: {error:#}"),
        }
    }
    Ok(())
}

/// Takes connections and answers each on a task of its own.
async fn serve(listener: TcpListener, app: Router, hub: Arc<Hub>) {
    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new())
        .header_read_timeout(HEAD)
        .max_buf_size(MAX_HEAD);
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            // the client went away before it was its turn
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset
                ) =>
            {
                continue;
            }
            Err(error) => {
                tracing::error!("cannot take a connection: {error}");
                tokio::time::sleep(CROWDED).await;
                continue;
            }
        };
        let app = app.clone();
        let slot = Slot::default();
        let stream = Counted::new(stream, slot.clone(), hub.clone());
        let answer = service_fn(move |mut request: Request<Incoming>| {
            request.extensions_mut().insert(ConnectInfo(peer));
            request.extensions_mut().insert(slot.clone());
            app.clone().call(request)
        });
        let connection = http
            .serve_connection(TokioIo::new(stream), answer)
            .with_upgrades();
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                tracing::debug!("a connection failed: {error}");
            }
        });
    }
}

async fn upgrade(
    upgrade: WebSocketUpgrade,
    State(server): State<Arc<Server>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(slot): Extension<Slot>,
    headers: HeaderMap,
) -> Response {
    // a page open in somebody's browser would act from their address. Sonora is no browser and
    // names no origin
    if headers.contains_key(header::ORIGIN) {
        return (StatusCode::FORBIDDEN, "not for web pages").into_response();
    }
    let from = server.trusted.client(&headers, peer.ip());
    let hub = server.hub.clone();
    // one address holding too many sockets is turned away before it gets another
    let admission = match hub.admit(from) {
        Ok(admission) => admission,
        Err(Turned::Full) => {
            return (StatusCode::SERVICE_UNAVAILABLE, "the server is full").into_response();
        }
        Err(Turned::Address) => {
            return (StatusCode::TOO_MANY_REQUESTS, "too many connections").into_response();
        }
    };
    // a connection asks for its upgrade once, so nothing is in the slot yet
    let inbox = slot.get_or_init(|| admission.inbox.clone()).clone();
    upgrade
        .max_message_size(MAX_MESSAGE)
        // without it one frame could take 16 MiB before the message is found to be too large
        .max_frame_size(MAX_MESSAGE)
        .read_buffer_size(READ_BUFFER)
        // every reply is flushed on its own, so nothing waits in a buffer to be batched
        .write_buffer_size(0)
        .max_write_buffer_size(MAX_WRITE_BUFFER)
        .on_upgrade(move |socket| async move {
            socket::serve(socket, hub, from, inbox, admission.outbox.clone()).await;
            drop(admission);
        })
}

/// Resolves on Ctrl+C or SIGTERM, which is how a container is stopped.
async fn shutdown() {
    let interrupt = async {
        tokio::signal::ctrl_c().await.ok();
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
    tracing::info!("shutting down");
}

/// Asks the server on this machine whether it answers, for the container's health check, which
/// has no curl to do it with.
fn health(port: u16) -> Result<()> {
    let mut stream = TcpStream::connect_timeout(
        &SocketAddr::from(([127, 0, 0, 1], port)),
        Duration::from_secs(2),
    )
    .context("cannot reach the server")?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.write_all(b"GET /health HTTP/1.0\r\nHost: localhost\r\n\r\n")?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer)?;
    anyhow::ensure!(
        answer.starts_with("HTTP/1.0 200") || answer.starts_with("HTTP/1.1 200"),
        "unhealthy"
    );
    Ok(())
}
