use crate::db::Database;
use crate::monitor::MonitorState;
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::types::BSC_CHAIN_ID;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::watch;
use tracing::{error, info};

#[derive(Clone)]
pub struct HealthState {
    pub db: Database,
    pub http_pool: Arc<HttpRpcPool>,
    pub rpc_state: Arc<RpcRuntimeState>,
    pub monitor_state: Arc<MonitorState>,
    pub started_at: Instant,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    chain_id: u64,
    uptime_secs: u64,
    db_ok: bool,
    db_backend: &'static str,
    ws_enabled: bool,
    ws_connected: bool,
    ws_disconnected_secs: u64,
    healthy_http_rpcs: usize,
    total_http_rpcs: usize,
    latest_chain_block: u64,
    last_processed_block: u64,
    block_lag: u64,
    queue_pending: i64,
    queue_sending: i64,
    queue_dead_letter: i64,
    monitored_tokens: usize,
    paused: bool,
}

pub fn build_health_router(state: HealthState) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/ready", get(ready_handler))
        .with_state(state)
}

async fn health_handler(State(st): State<HealthState>) -> (StatusCode, Json<HealthResponse>) {
    let db_ok = st.db.ping().await.is_ok();
    let queue = if db_ok {
        st.db.get_queue_counts().await.unwrap_or_default()
    } else {
        Default::default()
    };
    let snap = st.rpc_state.snapshot();
    let healthy_http = st.http_pool.healthy_count();
    let total_http = st.http_pool.total_count();

    let (status_code, status_str) = if !db_ok {
        (StatusCode::SERVICE_UNAVAILABLE, "unhealthy")
    } else if healthy_http == 0 || (snap.ws_enabled && !snap.ws_connected) {
        (StatusCode::OK, "degraded")
    } else {
        (StatusCode::OK, "ok")
    };

    (
        status_code,
        Json(HealthResponse {
            status: status_str,
            chain_id: BSC_CHAIN_ID,
            uptime_secs: st.started_at.elapsed().as_secs(),
            db_ok,
            db_backend: st.db.backend_name(),
            ws_enabled: snap.ws_enabled,
            ws_connected: snap.ws_connected,
            ws_disconnected_secs: snap.ws_disconnected_secs,
            healthy_http_rpcs: healthy_http,
            total_http_rpcs: total_http,
            latest_chain_block: snap.latest_chain_block,
            last_processed_block: snap.last_processed_block,
            block_lag: snap.block_lag,
            queue_pending: queue.pending,
            queue_sending: queue.sending,
            queue_dead_letter: queue.dead_letter,
            monitored_tokens: st.monitor_state.active_tokens().len(),
            paused: st.monitor_state.is_paused(),
        }),
    )
}

async fn ready_handler(State(st): State<HealthState>) -> (StatusCode, &'static str) {
    let db_ok = st.db.ping().await.is_ok();
    let rpc_ok = st.http_pool.healthy_count() > 0;
    if db_ok && rpc_ok {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not_ready")
    }
}

pub async fn run_health_server(
    port: u16,
    state: HealthState,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let app = build_health_router(state);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));

    let listener = match tokio::net::TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            error!(%addr, error = %e, "Failed binding healthcheck HTTP server");
            return;
        }
    };

    info!(%addr, "Healthcheck HTTP server listening (/health, /ready)");

    let server = axum::serve(listener, app).with_graceful_shutdown(async move {
        while !*shutdown_rx.borrow() {
            if shutdown_rx.changed().await.is_err() {
                break;
            }
        }
        info!("Healthcheck HTTP server shutting down");
    });

    if let Err(e) = server.await {
        error!(error = %e, "Healthcheck HTTP server exited with error");
    }
}
