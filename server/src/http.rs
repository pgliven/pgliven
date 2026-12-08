use std::collections::HashMap;
use std::net::SocketAddr;
use std::str::FromStr as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::{
    Json, Router,
    extract::{
        ConnectInfo, State,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use chrono::Utc;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgListener, PgPoolOptions};
use tokio::sync::{Notify, broadcast, mpsc};
use tower_http::cors::CorsLayer;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::brand;
use crate::config::{Config, normalize_pg_url};
use crate::engine::{EngineError, LiveQueryEngine, SubscribeResponse};
use crate::ingest::{RevocationStore, TriggerInbox};
use crate::ticket::{TicketCodec, TicketError, verify_admin_secret};
use crate::traits::{ChangeSource, DrainOutcome, EncodedQueryEvent, QueryEngine, QueryId};

/// Maximum incoming WebSocket frame/message size (64 KiB) to prevent memory DoS.
const MAX_WS_MESSAGE_BYTES: usize = 64 * 1024;
/// Server-initiated ping cadence to prune half-open sockets.
const WS_PING_INTERVAL: Duration = Duration::from_secs(30);
/// Idle timeout for sockets that never respond to pings or send traffic.
const WS_IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// Peer socket address extractor compatible with `NoDelayListener`.
#[derive(Debug, Clone, Copy)]
pub struct PeerAddr(pub SocketAddr);

impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, NoDelayListener>>
    for PeerAddr
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, NoDelayListener>) -> Self {
        Self(*stream.remote_addr())
    }
}

/// `TcpListener` wrapper that sets `TCP_NODELAY = true` on every accepted socket
/// (eliminates Nagle + delayed-ACK 40ms latency spikes on WS patches!).
pub struct NoDelayListener(pub tokio::net::TcpListener);

impl axum::serve::Listener for NoDelayListener {
    type Io = tokio::net::TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.0.accept().await {
                Ok((stream, addr)) => {
                    let _ = stream.set_nodelay(true);
                    return (stream, addr);
                }
                Err(e) => {
                    warn!(error = %e, "TCP accept error");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ClientMsg {
    Subscribe {
        #[serde(rename = "subId")]
        sub_id: String,
        token: String,
        version: Option<u64>,
        #[serde(default)]
        fresh: bool,
    },
    Renew {
        #[serde(rename = "subId")]
        sub_id: String,
        token: String,
    },
    Unsubscribe {
        #[serde(rename = "subId")]
        sub_id: String,
    },
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ServerMsg {
    Hello {
        #[serde(rename = "bootId")]
        boot_id: String,
    },
    Subscribed {
        #[serde(rename = "subId")]
        sub_id: String,
        version: u64,
    },
    Snapshot {
        #[serde(rename = "subId")]
        sub_id: String,
        version: u64,
        rows: Vec<Vec<Value>>,
    },
    Resync {
        #[serde(rename = "subId")]
        sub_id: String,
        reason: String,
    },
    Error {
        #[serde(rename = "subId", skip_serializing_if = "Option::is_none")]
        sub_id: Option<String>,
        code: String,
        message: String,
    },
}

#[derive(Debug, Clone)]
enum ControlSignal {
    RevokedTags {
        tags: Vec<String>,
        revoked_before: i64,
    },
    RevocationsReloaded,
    LostLeadership,
}

pub struct AppState {
    pub boot_id: String,
    pub config: Arc<Config>,
    pub codec: Arc<TicketCodec>,
    pub inbox: Arc<TriggerInbox>,
    pub revocations: Arc<RevocationStore>,
    pub engine: Arc<LiveQueryEngine>,
    /// Total connected WebSocket clients (informational / `/health`).
    pub active_sockets: AtomicUsize,
    /// Total **authenticated** active subscriptions (controls Postgres gate & polling!).
    /// Anonymous unauthenticated WebSockets NEVER open the gate or wake Postgres!
    pub active_subscriptions: AtomicUsize,
    /// True while a gate-open confirmation barrier is in progress (all concurrent subs
    /// arriving during this window get confirmed after the barrier!).
    gate_confirming: AtomicBool,
    listener_wake: Notify,
    sockets_per_ip: DashMap<String, usize>,
    control_tx: broadcast::Sender<ControlSignal>,
}

impl AppState {
    pub fn new(
        config: Arc<Config>,
        codec: Arc<TicketCodec>,
        inbox: Arc<TriggerInbox>,
        revocations: Arc<RevocationStore>,
        engine: Arc<LiveQueryEngine>,
    ) -> Arc<Self> {
        Self::new_with_boot_id(
            Uuid::new_v4().to_string(),
            config,
            codec,
            inbox,
            revocations,
            engine,
        )
    }

    pub fn new_with_boot_id(
        boot_id: String,
        config: Arc<Config>,
        codec: Arc<TicketCodec>,
        inbox: Arc<TriggerInbox>,
        revocations: Arc<RevocationStore>,
        engine: Arc<LiveQueryEngine>,
    ) -> Arc<Self> {
        let (control_tx, _) = broadcast::channel(256);
        Arc::new(Self {
            boot_id,
            config,
            codec,
            inbox,
            revocations,
            engine,
            active_sockets: AtomicUsize::new(0),
            active_subscriptions: AtomicUsize::new(0),
            gate_confirming: AtomicBool::new(false),
            listener_wake: Notify::new(),
            sockets_per_ip: DashMap::new(),
            control_tx,
        })
    }

    pub fn signal_lost_leadership(&self) {
        let _ = self.control_tx.send(ControlSignal::LostLeadership);
    }

    fn decrement_ip(&self, ip: &str) {
        let should_prune = if let Some(mut cnt) = self.sockets_per_ip.get_mut(ip) {
            *cnt = cnt.saturating_sub(1);
            *cnt == 0
        } else {
            false
        };
        if should_prune {
            self.sockets_per_ip.remove_if(ip, |_, v| *v == 0);
        }
    }
}

/// RAII guard so `sockets_per_ip` is ALWAYS decremented even on failed WS upgrade or panic!
struct IpSocketGuard {
    state: Arc<AppState>,
    ip: String,
}

impl Drop for IpSocketGuard {
    fn drop(&mut self) {
        self.state.decrement_ip(&self.ip);
    }
}

enum BootStatus {
    Connecting {
        attempts: u64,
        last_error: Option<String>,
    },
    Ready(Arc<AppState>),
}

/// Shared boot lifecycle state allowing the HTTP server to bind and serve `/health` (503)
/// immediately while Postgres connects/initializes in the background with retry backoff.
pub struct BootHandle {
    boot_id: String,
    config: Arc<Config>,
    inner: std::sync::RwLock<BootStatus>,
}

impl BootHandle {
    pub fn connecting(config: Arc<Config>) -> Arc<Self> {
        Arc::new(Self {
            boot_id: Uuid::new_v4().to_string(),
            config,
            inner: std::sync::RwLock::new(BootStatus::Connecting {
                attempts: 0,
                last_error: None,
            }),
        })
    }

    pub fn from_ready(state: Arc<AppState>) -> Arc<Self> {
        Arc::new(Self {
            boot_id: state.boot_id.clone(),
            config: Arc::clone(&state.config),
            inner: std::sync::RwLock::new(BootStatus::Ready(state)),
        })
    }

    pub fn boot_id(&self) -> &str {
        &self.boot_id
    }

    pub fn record_attempt_error(&self, attempts: u64, err: String) {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if let BootStatus::Connecting {
            attempts: a,
            last_error,
        } = &mut *guard
        {
            *a = attempts;
            *last_error = Some(err);
        }
    }

    pub fn mark_ready(&self, state: Arc<AppState>) {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        *guard = BootStatus::Ready(state);
    }

    fn ready_state(&self) -> Option<Arc<AppState>> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        match &*guard {
            BootStatus::Ready(state) => Some(Arc::clone(state)),
            BootStatus::Connecting { .. } => None,
        }
    }
}

pub fn boot_public_router(boot: Arc<BootHandle>, include_admin: bool) -> Router {
    let mut r = Router::new()
        .route("/health", get(health_handler))
        .route("/ws", get(ws_upgrade_handler));
    if include_admin {
        r = r
            .route("/poke", post(poke_handler))
            .route("/revoke", post(revoke_handler));
    }
    r.layer(CorsLayer::permissive()).with_state(boot)
}

pub fn boot_admin_router(boot: Arc<BootHandle>) -> Router {
    Router::new()
        .route("/poke", post(poke_handler))
        .route("/revoke", post(revoke_handler))
        .route("/health", get(health_handler))
        .with_state(boot)
}

pub fn public_router(state: Arc<AppState>, include_admin: bool) -> Router {
    boot_public_router(BootHandle::from_ready(state), include_admin)
}

pub fn admin_router(state: Arc<AppState>) -> Router {
    boot_admin_router(BootHandle::from_ready(state))
}

/// Spawns the background ingest loop (coalesced `/poke` + gated `pg_notify` instant wake +
/// polling floor strictly while authenticated subscriptions > 0 + idle gate cooldown) and a
/// separate background task for periodic DB revocation sync so `/poke` hot-path latency is
/// never stalled by revocation polling.
pub fn spawn_ingest_loop(state: Arc<AppState>) {
    // Gated Postgres `LISTEN pgliven_wake` task:
    // - Only connects while `active_subscriptions > 0`, and drops the connection as soon as the
    //   idle gate closes so scale-to-zero DBs (Neon, etc.) still suspend cleanly with 0 sockets.
    // - Wakes the ingest loop in <5ms for ANY Postgres writer (even without `pgliven.wrap(db)` or `/poke`).
    // - Falls back silently to `/poke` + polling on transaction poolers where `LISTEN` is unsupported.
    let listen_state = Arc::clone(&state);
    tokio::spawn(async move {
        let normalized_url = normalize_pg_url(&listen_state.config.database_url);
        let Ok(opts) = PgConnectOptions::from_str(&normalized_url) else {
            return;
        };
        let opts = opts.statement_cache_capacity(0);
        let channel = TriggerInbox::wake_channel_name();
        let mut warned_unavailable = false;
        let mut failures: u32 = 0;

        loop {
            if !listen_state.inbox.is_leader() {
                break;
            }
            if listen_state.active_subscriptions.load(Ordering::Acquire) == 0 {
                tokio::select! {
                    _ = listen_state.listener_wake.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
                continue;
            }

            let connect_res = tokio::time::timeout(Duration::from_secs(10), async {
                let pool = PgPoolOptions::new()
                    .max_connections(1)
                    .acquire_timeout(Duration::from_secs(10))
                    .connect_with(opts.clone())
                    .await?;
                match PgListener::connect_with(&pool).await {
                    Ok(listener) => Ok((pool, listener)),
                    Err(e) => {
                        pool.close().await;
                        Err(e)
                    }
                }
            })
            .await;

            let (listen_pool, mut listener) = match connect_res {
                Ok(Ok(pair)) => pair,
                Ok(Err(e)) => {
                    failures += 1;
                    if !warned_unavailable {
                        warned_unavailable = true;
                        warn!(
                            error = %e,
                            "Postgres LISTEN unavailable; falling back to /poke + polling"
                        );
                    } else {
                        debug!(error = %e, "Postgres LISTEN reconnect failed");
                    }
                    let delay = Duration::from_secs((5u64 * (1u64 << failures.min(3))).min(30));
                    tokio::time::sleep(delay).await;
                    continue;
                }
                Err(_) => {
                    failures += 1;
                    debug!("Postgres LISTEN connect timed out");
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    continue;
                }
            };

            if let Err(e) = listener.listen(&channel).await {
                drop(listener);
                listen_pool.close().await;
                failures += 1;
                if !warned_unavailable {
                    warned_unavailable = true;
                    warn!(
                        channel = %channel,
                        error = %e,
                        "Postgres LISTEN failed (e.g. transaction pooler); using /poke + polling"
                    );
                }
                let delay = Duration::from_secs((5u64 * (1u64 << failures.min(3))).min(30));
                tokio::time::sleep(delay).await;
                continue;
            }

            if failures > 0 {
                info!(channel = %channel, "Postgres LISTEN connected");
            } else {
                debug!(channel = %channel, "Postgres LISTEN active");
            }
            failures = 0;
            warned_unavailable = false;

            loop {
                if !listen_state.inbox.is_leader() {
                    drop(listener);
                    listen_pool.close().await;
                    return;
                }
                if listen_state.active_subscriptions.load(Ordering::Acquire) == 0
                    && !listen_state.inbox.is_gate_open()
                {
                    debug!(channel = %channel, "dropping idle Postgres LISTEN connection");
                    break;
                }
                tokio::select! {
                    recv = listener.recv() => {
                        match recv {
                            Ok(_) => {
                                listen_state.inbox.poke();
                            }
                            Err(e) => {
                                debug!(error = %e, "Postgres LISTEN connection dropped; reconnecting");
                                break;
                            }
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
            }
            drop(listener);
            listen_pool.close().await;
        }
    });

    // Separate background revocation sync (every 10s strictly while subscribers > 0 so Neon can sleep).
    let rev_state = Arc::clone(&state);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(10),
            Duration::from_secs(10),
        );
        loop {
            tick.tick().await;
            if !rev_state.inbox.is_leader() {
                break;
            }
            if rev_state.active_subscriptions.load(Ordering::Acquire) == 0 {
                continue;
            }
            if let Ok(cnt) = rev_state.revocations.load_from_db().await
                && cnt > 0
            {
                let _ = rev_state.control_tx.send(ControlSignal::RevocationsReloaded);
            }
        }
    });

    tokio::spawn(async move {
        let poke_notify = state.inbox.poke_notifier();
        let poll_dur = Duration::from_millis(state.config.poll_interval_ms.max(50));

        loop {
            let subs = state.active_subscriptions.load(Ordering::Acquire);
            let poked = if subs == 0 {
                let _ = state.inbox.maybe_close_gate_if_idle(0).await;
                // Sleep until either a poke/new-subscription arrives or 1s check for idle cooldown expiry.
                tokio::select! {
                    _ = poke_notify.notified() => {
                        if state.active_subscriptions.load(Ordering::Acquire) == 0 {
                            continue;
                        }
                        true
                    }
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {
                        continue;
                    }
                }
            } else {
                tokio::select! {
                    _ = poke_notify.notified() => {
                        // Brief 1ms coalesce window for write bursts.
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        true
                    }
                    _ = tokio::time::sleep(poll_dur) => false,
                }
            };

            if state.active_subscriptions.load(Ordering::Acquire) == 0 {
                continue;
            }

            let drain_outcome = if poked {
                state.inbox.drain_poked().await
            } else {
                state.inbox.drain().await
            };
            match drain_outcome {
                Ok(DrainOutcome::Changes(changes)) => {
                    if !changes.is_empty() {
                        state.engine.notify_changes(changes).await;
                    }
                }
                Ok(DrainOutcome::EpochReset { new_epoch }) => {
                    info!(epoch = %new_epoch, "server-side recovery after UNLOGGED wipe or gate lapse");
                    state.engine.recover_all_after_wipe().await;
                }
                Ok(DrainOutcome::LostLeadership) => {
                    warn!("stopping drain loop after leadership handoff; closing client sockets (1012)");
                    state.signal_lost_leadership();
                    break;
                }
                Err(e) => {
                    warn!(error = %e, "ingest drain failed");
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }
    });
}

#[derive(Serialize)]
struct HealthBody {
    ok: bool,
    status: &'static str,
    #[serde(rename = "bootId")]
    boot_id: String,
    #[serde(rename = "isLeader")]
    is_leader: bool,
    #[serde(rename = "activeSockets")]
    active_sockets: usize,
    #[serde(rename = "activeSubscriptions")]
    active_subscriptions: usize,
    #[serde(rename = "activeQueries")]
    active_queries: usize,
    #[serde(rename = "retryAttempt", skip_serializing_if = "Option::is_none")]
    retry_attempt: Option<u64>,
    #[serde(rename = "lastError", skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
}

async fn health_handler(State(boot): State<Arc<BootHandle>>) -> (StatusCode, Json<HealthBody>) {
    let guard = boot.inner.read().unwrap_or_else(|e| e.into_inner());
    match &*guard {
        BootStatus::Ready(state) => {
            let is_leader = state.inbox.is_leader();
            let status = if is_leader {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            (
                status,
                Json(HealthBody {
                    ok: is_leader,
                    status: if is_leader { "ready" } else { "standby" },
                    boot_id: state.boot_id.clone(),
                    is_leader,
                    active_sockets: state.active_sockets.load(Ordering::Acquire),
                    active_subscriptions: state.active_subscriptions.load(Ordering::Acquire),
                    active_queries: state.engine.active_query_count(),
                    retry_attempt: None,
                    last_error: None,
                }),
            )
        }
        BootStatus::Connecting {
            attempts,
            last_error,
        } => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(HealthBody {
                ok: false,
                status: "connecting",
                boot_id: boot.boot_id.clone(),
                is_leader: false,
                active_sockets: 0,
                active_subscriptions: 0,
                active_queries: 0,
                retry_attempt: Some(*attempts),
                last_error: if boot.config.dev_mode {
                    last_error.clone()
                } else {
                    None
                },
            }),
        ),
    }
}

fn check_admin_header(headers: &HeaderMap, expected: &str) -> bool {
    let header_name = format!("x-{}-secret", brand::APP_NAME);
    headers
        .get(&header_name)
        .and_then(|v| v.to_str().ok())
        .map(|provided| verify_admin_secret(expected, provided))
        .unwrap_or(false)
}

async fn poke_handler(
    State(boot): State<Arc<BootHandle>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !check_admin_header(&headers, &boot.config.admin_secret) {
        return StatusCode::UNAUTHORIZED;
    }
    let Some(state) = boot.ready_state() else {
        return StatusCode::SERVICE_UNAVAILABLE;
    };
    state.inbox.poke();
    StatusCode::ACCEPTED
}

#[derive(Deserialize)]
struct RevokeRequest {
    tags: Vec<String>,
    #[serde(rename = "ttlSecs", default = "default_revoke_ttl")]
    ttl_secs: i64,
}

fn default_revoke_ttl() -> i64 {
    3600
}

async fn revoke_handler(
    State(boot): State<Arc<BootHandle>>,
    headers: HeaderMap,
    Json(body): Json<RevokeRequest>,
) -> impl IntoResponse {
    if !check_admin_header(&headers, &boot.config.admin_secret) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(state) = boot.ready_state() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "server is connecting to Postgres; retry shortly",
        )
            .into_response();
    };
    if body.tags.is_empty() {
        return (StatusCode::BAD_REQUEST, "tags must be non-empty").into_response();
    }
    match state.revocations.revoke(&body.tags, body.ttl_secs).await {
        Ok(revoked_before) => {
            let _ = state.control_tx.send(ControlSignal::RevokedTags {
                tags: body.tags,
                revoked_before,
            });
            StatusCode::NO_CONTENT.into_response()
        }
        Err(e) => {
            warn!(error = %e, "failed to persist revocation");
            (StatusCode::INTERNAL_SERVER_ERROR, "revocation persistence failed").into_response()
        }
    }
}

async fn ws_upgrade_handler(
    ws: WebSocketUpgrade,
    ConnectInfo(PeerAddr(addr)): ConnectInfo<PeerAddr>,
    State(boot): State<Arc<BootHandle>>,
) -> impl IntoResponse {
    let Some(state) = boot.ready_state() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "server is connecting to Postgres; retry shortly",
        )
            .into_response();
    };
    if !state.inbox.is_leader() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "standby instance; retry connection to active leader",
        )
            .into_response();
    }

    let ip = addr.ip().to_string();
    {
        let mut entry = state.sockets_per_ip.entry(ip.clone()).or_insert(0);
        if *entry >= state.config.max_sockets_per_ip {
            return (StatusCode::TOO_MANY_REQUESTS, "max sockets per IP exceeded").into_response();
        }
        *entry += 1;
    }

    let ip_guard = IpSocketGuard {
        state: Arc::clone(&state),
        ip,
    };

    ws.max_message_size(MAX_WS_MESSAGE_BYTES)
        .max_frame_size(MAX_WS_MESSAGE_BYTES)
        .on_upgrade(move |socket| handle_socket(socket, state, ip_guard))
        .into_response()
}

struct ActiveSub {
    query_id: QueryId,
    tags: Vec<String>,
    iat: i64,
    exp: i64,
    task: tokio::task::JoinHandle<()>,
}

/// Sanitizes internal engine/DB errors before sending to untrusted browser clients.
fn sanitize_subscribe_error(err: &EngineError, dev_mode: bool) -> (&'static str, String) {
    if dev_mode {
        return ("SUBSCRIBE_ERROR", err.to_string());
    }
    match err {
        EngineError::Sql(_) => ("INVALID_QUERY", "query is not allowed".into()),
        EngineError::TableNotInstalled(_) => ("TABLE_NOT_READY", "table is not enabled for live queries".into()),
        EngineError::SchemaNotAllowed(_) => (
            "SCHEMA_NOT_ALLOWED",
            "table schema is not enabled for auto trigger install".into(),
        ),
        EngineError::DisallowedRlsRole(_)
        | EngineError::DisallowedRlsSetting(_)
        | EngineError::MissingRlsRole => ("FORBIDDEN_RLS", "invalid RLS configuration".into()),
        EngineError::ParamBind { .. } => ("INVALID_PARAMS", "invalid query parameters".into()),
        EngineError::UnsupportedColumnType(_) => ("UNSUPPORTED_TYPE", "query returned an unsupported column type".into()),
        EngineError::RowLimitExceeded(limit) => (
            "ROW_LIMIT_EXCEEDED",
            format!("query exceeded maximum row limit ({limit})"),
        ),
        EngineError::Catalog(_) | EngineError::Setup(_) | EngineError::Db(_) | EngineError::QueryFailed(_) => {
            ("QUERY_ERROR", "query execution failed".into())
        }
    }
}

async fn handle_socket(socket: WebSocket, state: Arc<AppState>, _ip_guard: IpSocketGuard) {
    state.active_sockets.fetch_add(1, Ordering::AcqRel);

    let (mut ws_sink, mut ws_stream) = socket.split();
    // Bounded outbound channel enforces backpressure against slow browsers.
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(128);
    // Signaled by any forwarder when the bounded outbound queue overflows -> close slow socket cleanly!
    let (slow_tx, mut slow_rx) = mpsc::channel::<()>(1);

    // Send hello frame immediately.
    let hello = serde_json::to_string(&ServerMsg::Hello {
        boot_id: state.boot_id.clone(),
    })
    .unwrap();
    let _ = out_tx.try_send(Message::Text(hello.into()));

    let writer_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if ws_sink.send(msg).await.is_err() {
                break;
            }
        }
    });

    let mut subs: HashMap<String, ActiveSub> = HashMap::new();
    let mut control_rx = state.control_tx.subscribe();
    let mut expiry_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(5),
        Duration::from_secs(5),
    );
    expiry_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut ping_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + WS_PING_INTERVAL,
        WS_PING_INTERVAL,
    );
    ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_client_activity = Instant::now();

    loop {
        tokio::select! {
            _ = slow_rx.recv() => {
                warn!("closing slow WebSocket client (outbound queue full)");
                let _ = out_tx.try_send(Message::Close(Some(CloseFrame {
                    code: 1008,
                    reason: "slow consumer; reconnect".into(),
                })));
                break;
            }
            incoming = ws_stream.next() => {
                let Some(Ok(msg)) = incoming else {
                    break;
                };
                last_client_activity = Instant::now();
                match msg {
                    Message::Text(txt) => {
                        match serde_json::from_str::<ClientMsg>(&txt) {
                            Ok(ClientMsg::Subscribe {
                                sub_id,
                                token,
                                version,
                                fresh,
                            }) => {
                                handle_subscribe(
                                    &state,
                                    &mut subs,
                                    &out_tx,
                                    &slow_tx,
                                    SubscribeRequest {
                                        sub_id,
                                        token,
                                        version,
                                        fresh,
                                    },
                                )
                                .await;
                            }
                            Ok(ClientMsg::Renew { sub_id, token }) => {
                                handle_renew(&state, &mut subs, &out_tx, sub_id, token).await;
                            }
                            Ok(ClientMsg::Unsubscribe { sub_id }) => {
                                remove_active_sub(&state, &mut subs, &sub_id).await;
                            }
                            Err(_) => {
                                send_json(
                                    &out_tx,
                                    &ServerMsg::Error {
                                        sub_id: None,
                                        code: "BAD_MESSAGE".into(),
                                        message: "malformed client message".into(),
                                    },
                                );
                            }
                        }
                    }
                    Message::Close(_) => break,
                    Message::Ping(p) => {
                        let _ = out_tx.try_send(Message::Pong(p));
                    }
                    Message::Pong(_) => {}
                    _ => {}
                }
            }
            ctrl = control_rx.recv() => {
                match ctrl {
                    Ok(ControlSignal::LostLeadership) => {
                        let _ = out_tx.try_send(Message::Close(Some(CloseFrame {
                            code: 1012,
                            reason: "leader handoff; reconnect".into(),
                        })));
                        break;
                    }
                    Ok(ControlSignal::RevokedTags { tags, revoked_before }) => {
                        let to_evict: Vec<String> = subs
                            .iter()
                            .filter(|(_, s)| s.iat <= revoked_before && s.tags.iter().any(|t| tags.contains(t)))
                            .map(|(id, _)| id.clone())
                            .collect();
                        evict_revoked_subs(&state, &mut subs, &out_tx, to_evict).await;
                    }
                    Ok(ControlSignal::RevocationsReloaded) | Err(broadcast::error::RecvError::Lagged(_)) => {
                        // Fail-safe on control lag or DB revocation reload: re-check EVERY active sub!
                        let to_evict: Vec<String> = subs
                            .iter()
                            .filter(|(_, s)| state.revocations.is_revoked(&s.tags, s.iat))
                            .map(|(id, _)| id.clone())
                            .collect();
                        evict_revoked_subs(&state, &mut subs, &out_tx, to_evict).await;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            _ = expiry_tick.tick() => {
                let now = Utc::now().timestamp();
                let expired: Vec<String> = subs
                    .iter()
                    .filter(|(_, s)| s.exp <= now)
                    .map(|(id, _)| id.clone())
                    .collect();
                for sub_id in expired {
                    if let Some(old) = subs.remove(&sub_id) {
                        old.task.abort();
                        state.engine.unsubscribe(&old.query_id);
                        let rem = state
                            .active_subscriptions
                            .fetch_sub(1, Ordering::AcqRel)
                            .saturating_sub(1);
                        let _ = state.inbox.set_active_subscribers(rem).await;
                        send_json(&out_tx, &ServerMsg::Error {
                            sub_id: Some(sub_id),
                            code: "EXPIRED".into(),
                            message: "ticket expired; renew before expiry".into(),
                        });
                    }
                }
            }
            _ = ping_tick.tick() => {
                if last_client_activity.elapsed() >= WS_IDLE_TIMEOUT {
                    debug!("closing idle WebSocket connection");
                    let _ = out_tx.try_send(Message::Close(Some(CloseFrame {
                        code: 1001,
                        reason: "idle timeout".into(),
                    })));
                    break;
                }
                let _ = out_tx.try_send(Message::Ping(Vec::new().into()));
            }
        }
    }

    // Cleanup all subscriptions and decrement counters.
    let sub_count = subs.len();
    for (_, sub) in subs {
        sub.task.abort();
        state.engine.unsubscribe(&sub.query_id);
    }
    if sub_count > 0 {
        let remaining_subs = state
            .active_subscriptions
            .fetch_sub(sub_count, Ordering::AcqRel)
            .saturating_sub(sub_count);
        let _ = state.inbox.set_active_subscribers(remaining_subs).await;
    }

    drop(out_tx);
    let _ = writer_task.await;
    state.active_sockets.fetch_sub(1, Ordering::AcqRel);
}

struct SubscribeRequest {
    sub_id: String,
    token: String,
    version: Option<u64>,
    fresh: bool,
}

async fn handle_subscribe(
    state: &Arc<AppState>,
    subs: &mut HashMap<String, ActiveSub>,
    out_tx: &mpsc::Sender<Message>,
    slow_tx: &mpsc::Sender<()>,
    req: SubscribeRequest,
) {
    let SubscribeRequest {
        sub_id,
        token,
        version,
        fresh,
    } = req;
    if subs.len() >= state.config.max_subs_per_socket && !subs.contains_key(&sub_id) {
        send_json(
            out_tx,
            &ServerMsg::Error {
                sub_id: Some(sub_id),
                code: "MAX_SUBS".into(),
                message: "maximum subscriptions per socket reached".into(),
            },
        );
        return;
    }

    let now = Utc::now().timestamp();
    let ticket = match state.codec.decrypt_and_verify(&token, now) {
        Ok(t) => t,
        Err(e) => {
            let code = if matches!(e, TicketError::Expired) {
                "EXPIRED"
            } else {
                "INVALID_TOKEN"
            };
            send_json(
                out_tx,
                &ServerMsg::Error {
                    sub_id: Some(sub_id),
                    code: code.into(),
                    message: e.to_string(),
                },
            );
            return;
        }
    };
    let effective_iat = ticket.effective_iat();
    if state.revocations.is_revoked(&ticket.tags, effective_iat) {
        send_json(
            out_tx,
            &ServerMsg::Error {
                sub_id: Some(sub_id),
                code: "REVOKED".into(),
                message: "subscription has been revoked".into(),
            },
        );
        return;
    }

    let replaced_existing = if let Some(old) = subs.remove(&sub_id) {
        old.task.abort();
        state.engine.unsubscribe(&old.query_id);
        true
    } else {
        false
    };

    // Open Postgres gate BEFORE initial SELECT on 0 -> 1 authenticated subscription.
    let subs_after = if replaced_existing {
        state.active_subscriptions.load(Ordering::Acquire)
    } else {
        state.active_subscriptions.fetch_add(1, Ordering::AcqRel) + 1
    };
    if subs_after > 0 {
        state.listener_wake.notify_one();
    }
    let opened_gate = state
        .inbox
        .set_active_subscribers(subs_after)
        .await
        .unwrap_or(false);
    if opened_gate {
        debug!("0 -> 1 authenticated subscription opened gate");
        state.gate_confirming.store(true, Ordering::Release);
        state.inbox.poke();
    }

    match state.engine.subscribe(&ticket, version, fresh).await {
        Ok(resp) => {
            let (query_id, rx) = match resp {
                SubscribeResponse::UpToDate {
                    query_id,
                    version,
                    rx,
                } => {
                    send_json(
                        out_tx,
                        &ServerMsg::Subscribed {
                            sub_id: sub_id.clone(),
                            version,
                        },
                    );
                    (query_id, rx)
                }
                SubscribeResponse::Snapshot {
                    query_id,
                    version,
                    rows,
                    rx,
                } => {
                    send_json(
                        out_tx,
                        &ServerMsg::Snapshot {
                            sub_id: sub_id.clone(),
                            version,
                            rows,
                        },
                    );
                    (query_id, rx)
                }
            };
            if opened_gate || state.gate_confirming.load(Ordering::Acquire) {
                spawn_gate_barrier_for_state(Arc::clone(state), &query_id);
            }
            let task = spawn_forwarder(sub_id.clone(), rx, out_tx.clone(), slow_tx.clone());
            subs.insert(
                sub_id,
                ActiveSub {
                    query_id,
                    tags: ticket.tags,
                    iat: effective_iat,
                    exp: ticket.exp,
                    task,
                },
            );
        }
        Err(e) => {
            warn!(error = %e, sub_id = %sub_id, "subscribe failed");
            if !replaced_existing {
                let rem = state
                    .active_subscriptions
                    .fetch_sub(1, Ordering::AcqRel)
                    .saturating_sub(1);
                let _ = state.inbox.set_active_subscribers(rem).await;
            }
            let (code, message) = sanitize_subscribe_error(&e, state.config.dev_mode);
            send_json(
                out_tx,
                &ServerMsg::Error {
                    sub_id: Some(sub_id),
                    code: code.into(),
                    message,
                },
            );
        }
    }
}

async fn handle_renew(
    state: &Arc<AppState>,
    subs: &mut HashMap<String, ActiveSub>,
    out_tx: &mpsc::Sender<Message>,
    sub_id: String,
    token: String,
) {
    let now = Utc::now().timestamp();
    let ticket = match state.codec.decrypt_and_verify(&token, now) {
        Ok(t) => t,
        Err(e) => {
            let code = if matches!(e, TicketError::Expired) {
                "EXPIRED"
            } else {
                "INVALID_TOKEN"
            };
            send_json(
                out_tx,
                &ServerMsg::Error {
                    sub_id: Some(sub_id),
                    code: code.into(),
                    message: e.to_string(),
                },
            );
            return;
        }
    };
    let effective_iat = ticket.effective_iat();
    if state.revocations.is_revoked(&ticket.tags, effective_iat) {
        remove_active_sub(state, subs, &sub_id).await;
        send_json(
            out_tx,
            &ServerMsg::Error {
                sub_id: Some(sub_id),
                code: "REVOKED".into(),
                message: "subscription has been revoked".into(),
            },
        );
        return;
    }
    if let Some(sub) = subs.get_mut(&sub_id) {
        match state.engine.verify_renewal_matches(&sub.query_id, &ticket) {
            Ok(true) => {
                sub.exp = ticket.exp;
                sub.iat = effective_iat;
                sub.tags = ticket.tags;
            }
            _ => {
                send_json(
                    out_tx,
                    &ServerMsg::Error {
                        sub_id: Some(sub_id),
                        code: "RENEW_MISMATCH".into(),
                        message: "renewal token does not match active query".into(),
                    },
                );
            }
        }
    }
}

async fn remove_active_sub(
    state: &AppState,
    subs: &mut HashMap<String, ActiveSub>,
    sub_id: &str,
) -> bool {
    let Some(old) = subs.remove(sub_id) else {
        return false;
    };
    old.task.abort();
    state.engine.unsubscribe(&old.query_id);
    let rem = state
        .active_subscriptions
        .fetch_sub(1, Ordering::AcqRel)
        .saturating_sub(1);
    let _ = state.inbox.set_active_subscribers(rem).await;
    true
}

fn spawn_gate_barrier_for_state(state: Arc<AppState>, query_id: &QueryId) {
    let relids = state.engine.query_relids(query_id);
    tokio::spawn(async move {
        if !relids.is_empty() {
            let _ = state.inbox.wait_gate_barrier(&relids).await;
            let changes = relids
                .into_iter()
                .map(|relid| crate::traits::TableChange {
                    relid,
                    keys: Default::default(),
                    unknown_cols: Default::default(),
                    is_bulk: true,
                })
                .collect();
            state.engine.notify_changes(changes).await;
        }
        state.gate_confirming.store(false, Ordering::Release);
    });
}

async fn evict_revoked_subs(
    state: &AppState,
    subs: &mut HashMap<String, ActiveSub>,
    out_tx: &mpsc::Sender<Message>,
    to_evict: Vec<String>,
) {
    for sub_id in to_evict {
        if let Some(old) = subs.remove(&sub_id) {
            old.task.abort();
            state.engine.unsubscribe(&old.query_id);
            let rem = state
                .active_subscriptions
                .fetch_sub(1, Ordering::AcqRel)
                .saturating_sub(1);
            let _ = state.inbox.set_active_subscribers(rem).await;
            send_json(
                out_tx,
                &ServerMsg::Error {
                    sub_id: Some(sub_id),
                    code: "REVOKED".into(),
                    message: "subscription revoked".into(),
                },
            );
        }
    }
}

fn spawn_forwarder(
    sub_id: String,
    mut rx: broadcast::Receiver<Arc<EncodedQueryEvent>>,
    out_tx: mpsc::Sender<Message>,
    slow_tx: mpsc::Sender<()>,
) -> tokio::task::JoinHandle<()> {
    // Pre-escape sub_id ONCE per subscription!
    let sub_id_json = serde_json::to_string(&sub_id).unwrap_or_else(|_| "\"\"".into());
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(encoded) => {
                    let frame = encoded.format_for_sub(&sub_id_json);
                    if out_tx.try_send(Message::Text(frame.into())).is_err() {
                        let _ = slow_tx.try_send(());
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    if !send_json(
                        &out_tx,
                        &ServerMsg::Resync {
                            sub_id: sub_id.clone(),
                            reason: "slow_client_lagged".into(),
                        },
                    ) {
                        let _ = slow_tx.try_send(());
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    })
}

fn send_json(tx: &mpsc::Sender<Message>, msg: &ServerMsg) -> bool {
    let Ok(txt) = serde_json::to_string(msg) else {
        return false;
    };
    tx.try_send(Message::Text(txt.into())).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config(dev_mode: bool) -> Arc<Config> {
        let mut env = HashMap::from([
            ("DATABASE_URL", "postgres://localhost/test"),
            ("PGLIVEN_SECRET", "prod-master-secret-at-least-32-bytes-long!"),
        ]);
        if dev_mode {
            env.insert("PGLIVEN_DEV", "1");
        }
        Arc::new(Config::from_lookup(|k| env.get(k).map(|v| (*v).to_string())).unwrap())
    }

    #[tokio::test]
    async fn connecting_health_returns_503_and_hides_error_in_prod() {
        let prod_boot = BootHandle::connecting(test_config(false));
        prod_boot.record_attempt_error(2, "branch foo does not exist".into());
        let (status, Json(body)) = health_handler(State(prod_boot)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let json = serde_json::to_value(&body).unwrap();
        assert_eq!(json["ok"], false);
        assert_eq!(json["status"], "connecting");
        assert_eq!(json["retryAttempt"], 2);
        assert!(json.get("lastError").is_none());

        let dev_boot = BootHandle::connecting(test_config(true));
        dev_boot.record_attempt_error(1, "connection refused".into());
        let (status, Json(body)) = health_handler(State(dev_boot)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let json = serde_json::to_value(&body).unwrap();
        assert_eq!(json["lastError"], "connection refused");
    }

    #[tokio::test]
    async fn connecting_poke_checks_auth_before_returning_503() {
        let cfg = test_config(false);
        let secret = cfg.admin_secret.clone();
        let boot = BootHandle::connecting(cfg);

        // Missing/wrong auth still returns 401 while connecting
        let unauth = poke_handler(State(Arc::clone(&boot)), HeaderMap::new())
            .await
            .into_response();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // Valid admin auth returns 503 while connecting
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::HeaderName::from_bytes(
                format!("x-{}-secret", brand::APP_NAME).as_bytes(),
            )
            .unwrap(),
            secret.parse().unwrap(),
        );
        let authed = poke_handler(State(boot), headers).await.into_response();
        assert_eq!(authed.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
