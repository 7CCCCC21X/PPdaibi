use crate::config::{redact_url, Config};
use crate::db::Database;
use crate::enrich::EnrichmentService;
use crate::monitor::{EventProcessor, MonitorState};
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::telegram::TelegramClient;
use crate::types::BSC_CHAIN_ID;
use axum::extract::{DefaultBodyLimit, Extension, State};
use axum::http::{HeaderMap, StatusCode};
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
    pub telegram_chat_id: String,
    pub chat_id_masked: bool,
    pub telegram_latency_ms: u64,
    pub telegram_webhook_url: Option<String>,
    pub telegram_error: Option<String>,
    pub token_check_ok: bool,
    pub token_summary: String,
    pub token_address: Option<String>,
    pub monitored_tokens: usize,
    pub paused: bool,
    pub min_transfer_amount: String,
    pub queue_pending: i64,
    pub queue_sending: i64,
    pub queue_sent: i64,
    pub queue_dead_letter: i64,
    pub issues: Vec<String>,
    #[serde(skip)]
    pub dead_letter_chat_id: Option<String>,
}

/// Mask a Telegram Chat ID for unauthenticated public responses while keeping prefix hints
/// (`-100`, `-`, `@`) so format mistakes remain visible without disclosing the full private ID.
pub fn redact_chat_id(chat_id: &str) -> String {
    let t = chat_id.trim();
    if t.is_empty() {
        return String::new();
    }
    if let Some(rest) = t.strip_prefix("-100") {
        let chars: Vec<char> = rest.chars().collect();
        if chars.len() <= 3 {
            return "-100***".to_string();
        }
        let tail: String = chars[chars.len() - 3..].iter().collect();
        return format!("-100***{tail}");
    }
    if let Some(rest) = t.strip_prefix('-') {
        let chars: Vec<char> = rest.chars().collect();
        if chars.len() <= 4 {
            return "-***".to_string();
        }
        let head: String = chars[..2].iter().collect();
        let tail: String = chars[chars.len() - 3..].iter().collect();
        return format!("-{head}***{tail}");
    }
    if let Some(rest) = t.strip_prefix('@') {
        let chars: Vec<char> = rest.chars().collect();
        if chars.len() <= 4 {
            return "@***".to_string();
        }
        let head: String = chars[..2].iter().collect();
        let tail: String = chars[chars.len() - 2..].iter().collect();
        return format!("@{head}***{tail}");
    }
    let chars: Vec<char> = t.chars().collect();
    if chars.len() <= 4 {
        return "***".to_string();
    }
    let head: String = chars[..2].iter().collect();
    let tail: String = chars[chars.len() - 3..].iter().collect();
    format!("{head}***{tail}")
}

/// Replace any occurrence of a raw Chat ID (and its derived positive/supergroup candidate digits)
/// inside diagnostic text with redacted placeholders for unauthenticated callers.
pub fn mask_chat_id_in_text(text: &str, raw_chat_id: &str) -> String {
    let trimmed = raw_chat_id.trim();
    if trimmed.is_empty() {
        return text.to_string();
    }
    let masked = redact_chat_id(trimmed);
    let mut out = text.replace(trimmed, &masked);
    if let Some(digits) = trimmed.strip_prefix('-') {
        if digits.len() >= 6 && digits.chars().all(|c| c.is_ascii_digit()) {
            let super_cand = format!("-100{digits}");
            out = out.replace(&super_cand, &redact_chat_id(&super_cand));
            out = out.replace(digits, &redact_chat_id(digits));
        }
    }
    out
}

impl ActiveCheckReport {
    /// Return a privacy-hardened clone for unauthenticated callers when `WEB_ADMIN_TOKEN` is enabled.
    pub fn masked_for_public(&self) -> Self {
        let mut cloned = self.clone();
        let raw_cid = cloned.telegram_chat_id.clone();
        let dead_cid = cloned.dead_letter_chat_id.clone();
        cloned.telegram_chat_id = redact_chat_id(&raw_cid);
        cloned.chat_id_masked = true;
        cloned.issues = cloned
            .issues
            .into_iter()
            .map(|msg| {
                let m = mask_chat_id_in_text(&msg, &raw_cid);
                match dead_cid.as_deref() {
                    Some(dc) => mask_chat_id_in_text(&m, dc),
                    None => m,
                }
            })
            .collect();
        cloned
    }
}

/// Analyze a Telegram `chat_id` and optional delivery error to provide concrete,
/// human-friendly Chinese troubleshooting steps (e.g. accidental leading `-` on
/// a personal User ID like `-6087199675`, missing `-100` supergroup prefix, or
/// bot not started / not added to group).
pub fn diagnose_telegram_chat_id(
    chat_id: &str,
    error: Option<&str>,
    bot_username: Option<&str>,
) -> Option<String> {
    let trimmed = chat_id.trim();
    let bot_ref = bot_username
        .map(|u| format!("@{}", u.trim_start_matches('@')))
        .unwrap_or_else(|| "你的机器人".to_string());
    let err_low = error.unwrap_or("").to_ascii_lowercase();
    let has_delivery_err = !err_low.is_empty();

    // Public channel username format (@channel_name)
    if let Some(handle) = trimmed.strip_prefix('@') {
        if handle.is_empty()
            || !handle
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Some(format!(
                "Chat ID「{trimmed}」格式无效：除公开频道可填 @频道用户名 外，其余私聊/群组 ID 全部为数字。请发 /chatid 获取准确 ID。"
            ));
        }
        if has_delivery_err {
            return Some(format!(
                "频道 {trimmed} 推送失败：请先将 {bot_ref} 设为该频道管理员并开启「发布消息」权限。"
            ));
        }
        return None;
    }

    // Check if strictly integer (optional leading '-')
    let (is_neg, digits) = match trimmed.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, trimmed),
    };
    let all_digits = !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit());

    if !all_digits {
        return Some(format!(
            "Chat ID「{trimmed}」包含非数字字符：Telegram 个人私聊为纯正整数（无负号），群组/频道为带负号的数字（通常 -100 开头），仅公开频道可填 @频道名。请在目标聊天向 {bot_ref} 发送 /chatid 获取准确 ID。"
        ));
    }

    // Suspicious pattern: negative number NOT starting with -100 (most common mistake:
    // adding a minus sign to a personal User ID like -6087199675, or omitting 100 from a supergroup ID!)
    if is_neg && !trimmed.starts_with("-100") && (has_delivery_err || digits.len() >= 9) {
        return Some(format!(
            "疑似 Chat ID 格式有误（当前：{trimmed}）：① 若发给个人私聊，应去掉负号改成纯数字 {digits}，并先打开 {bot_ref} 点 Start；② 若发给超级群/频道，通常需改为 -100 开头（如 -100{digits}）并先把 {bot_ref} 拉入群/设为管理员。最稳妥：在目标聊天发送 /chatid 原样复制数字。"
        ));
    }

    if !has_delivery_err {
        return None;
    }

    if err_low.contains("chat not found") || err_low.contains("user is deactivated") {
        if !is_neg {
            return Some(format!(
                "个人私聊 Chat ID ({trimmed}) 找不到会话：请先在 Telegram 打开 {bot_ref} 点击「Start / 开始」，再点重试或发送测试。"
            ));
        }
        return Some(format!(
            "群组/频道 Chat ID ({trimmed}) 找不到会话：请先把 {bot_ref} 拉入该群（或设为频道管理员），并在群内发送 /chatid 核对 ID 是否与 Railway 的 TELEGRAM_CHAT_ID 完全一致。"
        ));
    }

    if err_low.contains("blocked") || err_low.contains("kicked") || err_low.contains("forbidden") {
        return Some(format!(
            "{bot_ref} 无权向 {trimmed} 发消息（被拉黑、移出群或缺少发言/发帖权限），请在 Telegram 恢复权限后点击「一键全部重发」。"
        ));
    }

    if err_low.contains("not enough rights") || err_low.contains("can't send") {
        return Some(format!(
            "{bot_ref} 在 {trimmed} 缺少发言权限，请在群/频道权限设置中允许机器人发送消息。"
        ));
    }

    None
}

/// Actively probe every subsystem (DB, BSC HTTP RPC, WebSocket telemetry, Telegram Bot API &
/// Webhook status, ERC-20 live contract read, and queue health) without sending any test alert.
pub async fn run_active_check(
    db: &Database,
    http_pool: &HttpRpcPool,
    rpc_state: &RpcRuntimeState,
    monitor_state: &MonitorState,
    tg: &TelegramClient,
    telegram_chat_id: &str,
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
        .map(|ts| now_secs.saturating_sub(ts).max(0) as u64);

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

    let telegram_webhook_url = wh_opt
        .map(|w| w.url)
        .filter(|u| !u.trim().is_empty())
        .map(|u| redact_url(&u));
    if let Some(url) = &telegram_webhook_url {
        has_error = true;
        issues.push(format!(
            "检测到残留 Webhook ({url})，会与长轮询冲突导致收不到指令，重启服务将自动清除"
        ));
    }

    // 5. Token live read check
    let token_address = active_tokens.first().map(|t| t.checksum_address.clone());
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
        issues.push("监控与推送已手动停止，发送 /resume 或在网页端可随时恢复".to_string());
    }

    // 6. Queue counts & smart Telegram Chat ID diagnosis
    let queue = if db_ok {
        db.get_queue_counts().await.unwrap_or_default()
    } else {
        Default::default()
    };
    let mut dead_letter_chat_id: Option<String> = None;
    if queue.dead_letter > 0 {
        let latest_dead = if db_ok {
            db.get_dead_letter_notifications(1)
                .await
                .ok()
                .and_then(|mut v| v.pop())
        } else {
            None
        };
        if let Some(d) = &latest_dead {
            dead_letter_chat_id = Some(d.chat_id.clone());
        }
        let target_cid = latest_dead
            .as_ref()
            .map(|d| d.chat_id.as_str())
            .unwrap_or(telegram_chat_id);
        let target_err = latest_dead.as_ref().and_then(|d| d.last_error.as_deref());
        if let Some(hint) =
            diagnose_telegram_chat_id(target_cid, target_err, telegram_bot_username.as_deref())
        {
            issues.push(format!(
                "死信队列存在 {} 条发送失败消息 — {hint}",
                queue.dead_letter
            ));
        } else {
            issues.push(format!(
                "死信队列存在 {} 条永久发送失败消息，请核对 TELEGRAM_CHAT_ID 是否正确、私聊是否先点过 Start 或群组是否已赋予发言权限",
                queue.dead_letter
            ));
        }
    } else if let Some(hint) =
        diagnose_telegram_chat_id(telegram_chat_id, None, telegram_bot_username.as_deref())
    {
        issues.push(hint);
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
        telegram_chat_id: telegram_chat_id.to_string(),
        chat_id_masked: false,
        telegram_latency_ms: tg_latency_ms,
        telegram_webhook_url,
        telegram_error,
        token_check_ok,
        token_summary,
        token_address,
        monitored_tokens: active_tokens.len(),
        paused,
        min_transfer_amount: monitor_state.effective_min_display(),
        queue_pending: queue.pending,
        queue_sending: queue.sending,
        queue_sent: queue.sent,
        queue_dead_letter: queue.dead_letter,
        issues,
        dead_letter_chat_id,
    }
}

pub fn build_health_router(state: HealthState) -> Router {
    let web_runtime = Arc::new(crate::web::WebRuntime::new());
    Router::new()
        .route("/health", get(health_handler))
        .route("/ready", get(ready_handler))
        .route("/check", get(check_handler))
        .merge(crate::web::build_web_routes())
        .layer(DefaultBodyLimit::max(64 * 1024))
        .layer(axum::Extension(web_runtime))
        .layer(axum::middleware::from_fn(
            crate::web::security_headers_middleware,
        ))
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

async fn check_handler(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<crate::web::WebRuntime>>,
    headers: HeaderMap,
) -> (StatusCode, Json<ActiveCheckReport>) {
    let is_admin = crate::web::is_authorized_reader(&headers, st.cfg.web_admin_token.as_deref());
    let mut report = rt.get_or_run_active_check(&st, false, is_admin).await;
    if !is_admin {
        report = report.masked_for_public();
    }
    let code = if report.overall_status == "unhealthy" {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };
    (code, Json(report))
}

pub async fn bind_health_listener(port: u16) -> anyhow::Result<tokio::net::TcpListener> {
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| anyhow::anyhow!("failed binding healthcheck HTTP server on {addr}: {e}"))?;
    Ok(listener)
}

pub async fn serve_health_server(
    listener: tokio::net::TcpListener,
    state: HealthState,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let app = build_health_router(state);
    let local_addr = listener.local_addr().ok();
    info!(
        addr = ?local_addr,
        "Healthcheck HTTP server listening (/health, /ready, /check, /)"
    );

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

pub async fn run_health_server(port: u16, state: HealthState, shutdown_rx: watch::Receiver<bool>) {
    match bind_health_listener(port).await {
        Ok(listener) => serve_health_server(listener, state, shutdown_rx).await,
        Err(e) => {
            error!(port, error = %e, "Failed binding healthcheck HTTP server");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_diagnose_telegram_chat_id_cases() {
        // Negative 10-digit ID without -100 prefix (e.g. accidental '-' before personal User ID)
        let hint = diagnose_telegram_chat_id(
            "-6087199675",
            Some("HTTP 400: Bad Request: chat not found"),
            Some("ppdaibi_bot"),
        )
        .unwrap();
        assert!(hint.contains("6087199675"));
        assert!(hint.contains("-1006087199675"));
        assert!(hint.contains("@ppdaibi_bot"));

        // Positive private chat ID with chat not found -> remind user to click Start
        let priv_hint = diagnose_telegram_chat_id(
            "6087199675",
            Some("HTTP 400: Bad Request: chat not found"),
            Some("ppdaibi_bot"),
        )
        .unwrap();
        assert!(priv_hint.contains("Start"));
        assert!(diagnose_telegram_chat_id("6087199675", None, None).is_none());

        // Supergroup -100 ID with no error -> no warning; with error -> add bot reminder
        assert!(diagnose_telegram_chat_id("-1001234567890", None, None).is_none());
        let grp_hint = diagnose_telegram_chat_id(
            "-1001234567890",
            Some("HTTP 400: Bad Request: chat not found"),
            Some("ppdaibi_bot"),
        )
        .unwrap();
        assert!(grp_hint.contains("/chatid"));

        // Invalid non-numeric ID (not starting with @)
        let bad_hint = diagnose_telegram_chat_id("my_group_abc", None, None).unwrap();
        assert!(bad_hint.contains("非数字"));

        // Valid public channel handle
        assert!(diagnose_telegram_chat_id("@bsc_alerts_channel", None, None).is_none());
    }

    #[test]
    fn test_redact_chat_id_and_text_masking() {
        assert_eq!(redact_chat_id("6087199675"), "60***675");
        assert_eq!(redact_chat_id("-6087199675"), "-60***675");
        assert_eq!(redact_chat_id("-1001234567890"), "-100***890");
        assert_eq!(redact_chat_id("-100999"), "-100***");
        assert_eq!(redact_chat_id("@bsc_alerts_channel"), "@bs***el");

        let raw_hint = diagnose_telegram_chat_id(
            "-6087199675",
            Some("HTTP 400: Bad Request: chat not found"),
            Some("ppdaibi_bot"),
        )
        .unwrap();
        let masked = mask_chat_id_in_text(&raw_hint, "-6087199675");
        assert!(!masked.contains("6087199675"));
        assert!(masked.contains("-60***675"));
        assert!(masked.contains("60***675"));
        assert!(masked.contains("-100***675"));
    }
}
