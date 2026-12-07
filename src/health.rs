use crate::config::Config;
use crate::db::Database;
use crate::enrich::EnrichmentService;
use crate::monitor::{EventProcessor, MonitorState};
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::telegram::TelegramClient;
use crate::types::BSC_CHAIN_ID;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use chrono::Utc;
use serde::Serialize;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{watch, Notify};
use tracing::{error, info};

#[derive(Clone)]
pub struct HealthState {
    pub cfg: Arc<Config>,
    pub db: Database,
    pub http_pool: Arc<HttpRpcPool>,
    pub enrichment: Arc<EnrichmentService>,
    pub processor: Arc<EventProcessor>,
    pub rpc_state: Arc<RpcRuntimeState>,
    pub monitor_state: Arc<MonitorState>,
    pub tg: Arc<TelegramClient>,
    pub wake_dispatcher: Arc<Notify>,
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

#[derive(Debug, Clone, Serialize)]
pub struct ActiveCheckReport {
    pub overall_status: &'static str,
    pub uptime_secs: u64,
    pub total_check_ms: u64,
    pub db_ok: bool,
    pub db_backend: &'static str,
    pub db_latency_ms: u64,
    pub db_error: Option<String>,
    pub rpc_ok: bool,
    pub rpc_chain_id: Option<u64>,
    pub rpc_latest_block: u64,
    pub rpc_latency_ms: u64,
    pub rpc_healthy_nodes: usize,
    pub rpc_total_nodes: usize,
    pub rpc_error: Option<String>,
    pub ws_enabled: bool,
    pub ws_connected: bool,
    pub ws_active_url: Option<String>,
    pub ws_disconnected_secs: u64,
    pub ws_last_message_age_secs: Option<u64>,
    pub last_processed_block: u64,
    pub block_lag: u64,
    pub telegram_ok: bool,
    pub telegram_bot_username: Option<String>,
    pub telegram_latency_ms: u64,
    pub telegram_webhook_url: Option<String>,
    pub telegram_error: Option<String>,
    pub token_check_ok: bool,
    pub token_summary: String,
    pub monitored_tokens: usize,
    pub paused: bool,
    pub min_transfer_amount: String,
    pub queue_pending: i64,
    pub queue_sending: i64,
    pub queue_sent: i64,
    pub queue_dead_letter: i64,
    pub issues: Vec<String>,
}

/// Actively probe every subsystem (DB, BSC HTTP RPC, WebSocket telemetry, Telegram Bot API &
/// Webhook status, ERC-20 live contract read, and queue health) without sending any test alert.
pub async fn run_active_check(
    db: &Database,
    http_pool: &HttpRpcPool,
    rpc_state: &RpcRuntimeState,
    monitor_state: &MonitorState,
    tg: &TelegramClient,
    started_at: Instant,
) -> ActiveCheckReport {
    let total_started = Instant::now();
    let mut issues = Vec::new();
    let mut has_error = false;

    // Run DB ping, HTTP RPC probe, Telegram getMe/getWebhookInfo, and primary ERC-20 read concurrently
    let db_fut = async {
        let t = Instant::now();
        let res = db.ping().await;
        (res, t.elapsed().as_millis() as u64)
    };

    let rpc_fut = async {
        let t = Instant::now();
        let cid_res = http_pool.verify_bsc_chain_id().await;
        let blk_res = match &cid_res {
            Ok(_) => http_pool.get_block_number().await,
            Err(e) => Err(anyhow::anyhow!("{e}")),
        };
        (cid_res, blk_res, t.elapsed().as_millis() as u64)
    };

    let tg_fut = async {
        let t = Instant::now();
        let me = tg.get_me().await;
        let wh = if me.is_ok() {
            tg.get_webhook_info().await.ok()
        } else {
            None
        };
        (me, wh, t.elapsed().as_millis() as u64)
    };

    let active_tokens = monitor_state.active_tokens();
    let first_addr = active_tokens.first().and_then(|t| t.parsed_address().ok());
    let token_fut = async move {
        match first_addr {
            Some(addr) => Some(http_pool.fetch_token_metadata(addr, None).await),
            None => None,
        }
    };

    let (
        (db_res, db_latency_ms),
        (cid_res, blk_res, rpc_latency_ms),
        (me_res, wh_opt, tg_latency_ms),
        token_res,
    ) = tokio::join!(db_fut, rpc_fut, tg_fut, token_fut);

    // 1. Database evaluation
    let (db_ok, db_error) = match db_res {
        Ok(()) => (true, None),
        Err(e) => {
            has_error = true;
            let msg = e.to_string();
            issues.push(format!("数据库连接异常：{msg}"));
            (false, Some(msg))
        }
    };

    // 2. BSC HTTP RPC evaluation
    let (rpc_ok, rpc_chain_id, rpc_latest_block, rpc_error) = match (cid_res, blk_res) {
        (Ok(cid), Ok(bn)) => {
            rpc_state.update_latest_chain_block(bn);
            (true, Some(cid), bn, None)
        }
        (Err(e), _) | (_, Err(e)) => {
            has_error = true;
            let msg = e.to_string();
            issues.push(format!("BSC HTTP RPC 探测失败：{msg}"));
            (false, None, rpc_state.latest_chain_block(), Some(msg))
        }
    };

    let rpc_healthy_nodes = http_pool.healthy_count();
    let rpc_total_nodes = http_pool.total_count();
    if rpc_healthy_nodes < rpc_total_nodes {
        issues.push(format!(
            "部分 HTTP RPC 节点处于冷却/异常状态（可用 {rpc_healthy_nodes}/{rpc_total_nodes}）"
        ));
    }

    // 3. WebSocket & sync telemetry
    let snap = rpc_state.snapshot();
    let now_secs = Utc::now().timestamp();
    let ws_last_message_age_secs = snap
        .last_ws_message_at
        .map(|ts| now_secs.saturating_sub(ts) as u64);

    if snap.ws_enabled && !snap.ws_connected {
        issues.push(format!(
            "WebSocket 当前未连接（已断开 {}s），正在自动重连并由 HTTP 补查兜底",
            snap.ws_disconnected_secs
        ));
    }
    if snap.block_lag >= 120 {
        issues.push(format!(
            "区块同步落后 {} 个区块（最新 {}，已处理 {}）",
            snap.block_lag, snap.latest_chain_block, snap.last_processed_block
        ));
    }

    // 4. Telegram Bot API & Webhook check
    let (telegram_ok, telegram_bot_username, telegram_error) = match me_res {
        Ok(bot) => (true, bot.username.or(bot.first_name), None),
        Err(e) => {
            has_error = true;
            let msg = e.to_string();
            issues.push(format!(
                "Telegram Bot API 异常（请检查 TELEGRAM_BOT_TOKEN）：{msg}"
            ));
            (false, None, Some(msg))
        }
    };

    let telegram_webhook_url = wh_opt.map(|w| w.url).filter(|u| !u.trim().is_empty());
    if let Some(url) = &telegram_webhook_url {
        has_error = true;
        issues.push(format!(
            "检测到残留 Webhook ({url})，会与长轮询冲突导致收不到指令，重启服务将自动清除"
        ));
    }

    // 5. Token live read check
    let (token_check_ok, token_summary) = match token_res {
        Some(Ok(meta)) => (
            true,
            format!(
                "{} ({}, decimals={})",
                meta.symbol, meta.name, meta.decimals
            ),
        ),
        Some(Err(e)) => {
            has_error = true;
            let msg = e.to_string();
            issues.push(format!("目标代币合约链上读取失败：{msg}"));
            (false, format!("读取失败: {msg}"))
        }
        None => {
            issues.push("当前没有启用的监控代币，请发送 /add <合约地址> 添加".to_string());
            (false, "无启用代币".to_string())
        }
    };

    let paused = monitor_state.is_paused();
    if paused {
        issues.push("通知当前处于暂停状态，发送 /resume 可恢复推送".to_string());
    }

    // 6. Queue counts
    let queue = if db_ok {
        db.get_queue_counts().await.unwrap_or_default()
    } else {
        Default::default()
    };
    if queue.dead_letter > 0 {
        issues.push(format!(
            "死信队列存在 {} 条永久发送失败消息，请核对 TELEGRAM_CHAT_ID 是否正确、私聊是否先点过 Start 或群组是否已赋予发言权限",
            queue.dead_letter
        ));
    }
    if queue.pending >= 20 {
        issues.push(format!("待发送队列当前积压 {} 条消息", queue.pending));
    }

    let overall_status = if has_error {
        "unhealthy"
    } else if !issues.is_empty() {
        "warning"
    } else {
        "healthy"
    };

    ActiveCheckReport {
        overall_status,
        uptime_secs: started_at.elapsed().as_secs(),
        total_check_ms: total_started.elapsed().as_millis() as u64,
        db_ok,
        db_backend: db.backend_name(),
        db_latency_ms,
        db_error,
        rpc_ok,
        rpc_chain_id,
        rpc_latest_block,
        rpc_latency_ms,
        rpc_healthy_nodes,
        rpc_total_nodes,
        rpc_error,
        ws_enabled: snap.ws_enabled,
        ws_connected: snap.ws_connected,
        ws_active_url: snap.active_ws_url,
        ws_disconnected_secs: snap.ws_disconnected_secs,
        ws_last_message_age_secs,
        last_processed_block: snap.last_processed_block,
        block_lag: snap.block_lag,
        telegram_ok,
        telegram_bot_username,
        telegram_latency_ms: tg_latency_ms,
        telegram_webhook_url,
        telegram_error,
        token_check_ok,
        token_summary,
        monitored_tokens: active_tokens.len(),
        paused,
        min_transfer_amount: monitor_state.min_transfer_amount(),
        queue_pending: queue.pending,
        queue_sending: queue.sending,
        queue_sent: queue.sent,
        queue_dead_letter: queue.dead_letter,
        issues,
    }
}

pub fn build_health_router(state: HealthState) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/ready", get(ready_handler))
        .route("/check", get(check_handler))
        .merge(crate::web::build_web_routes())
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

async fn check_handler(State(st): State<HealthState>) -> (StatusCode, Json<ActiveCheckReport>) {
    let report = run_active_check(
        &st.db,
        &st.http_pool,
        &st.rpc_state,
        &st.monitor_state,
        &st.tg,
        st.started_at,
    )
    .await;
    let code = if report.overall_status == "unhealthy" {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };
    (code, Json(report))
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

    info!(%addr, "Healthcheck HTTP server listening (/health, /ready, /check)");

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
