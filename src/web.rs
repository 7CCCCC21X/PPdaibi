use crate::health::{
    diagnose_telegram_chat_id, mask_chat_id_in_text, redact_chat_id, run_active_check,
    ActiveCheckReport, HealthState,
};
use crate::math::{format_usd, normalize_decimal_string};
use crate::monitor::{BACKFILL_IN_PROGRESS_ERR, MAX_MANUAL_BACKFILL_BLOCKS};
use crate::telegram::formatter::{
    beijing_today_start_utc, format_beijing_time, format_test_preview_alert,
};
use crate::telegram::TelegramSendOutcome;
use crate::types::{
    address_checksum, address_key, format_daily_report_hours, format_notify_types_csv,
    parse_address, parse_daily_report_hours, parse_notify_types, parse_token_input_address,
    AddressRule, PeriodSummary, StatsSummary, TransferQueryFilter, TransferType,
    ALL_TRANSFER_TYPES, BSC_CHAIN_ID,
};
use axum::extract::{Extension, Path, Query, Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::Utc;
use futures_util::future::join_all;
use moka::future::Cache;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::{info, warn};

const INDEX_HTML: &str = include_str!("../web/index.html");
const STYLE_CSS: &str = include_str!("../web/style.css");
const APP_JS: &str = include_str!("../web/app.js");
const THEME_JS: &str = include_str!("../web/theme.js");

const AUTH_WINDOW: Duration = Duration::from_secs(60);
const AUTH_MAX_FAILURES_PER_WINDOW: usize = 10;
const AUTH_GLOBAL_MAX_FAILURES_PER_WINDOW: usize = 30;
const AUTH_MAX_TRACKED_CLIENTS: usize = 2_048;
const PUBLIC_FRESH_CHECK_COOLDOWN: Duration = Duration::from_secs(5);
const TEST_ALERT_WINDOW: Duration = Duration::from_secs(30);
const TEST_ALERT_MAX_PER_WINDOW: usize = 6;

const STRICT_CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; font-src 'self' https://fonts.gstatic.com data:; img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'";

/// Per-router caches, singleflight guards, and brute-force protection for the Web Console.
pub struct WebRuntime {
    auth_failures: Mutex<HashMap<String, Vec<Instant>>>,
    global_auth_failures: Mutex<Vec<Instant>>,
    overview_stats_cache: Cache<i64, StatsSummary>,
    summary_cache: Cache<(u32, Option<String>), PeriodSummary>,
    check_cache: Cache<(), ActiveCheckReport>,
    check_lock: tokio::sync::Mutex<()>,
    last_public_fresh_check: Mutex<Option<Instant>>,
    test_alert_timestamps: Mutex<Vec<Instant>>,
}

impl Default for WebRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl WebRuntime {
    pub fn new() -> Self {
        Self {
            auth_failures: Mutex::new(HashMap::new()),
            global_auth_failures: Mutex::new(Vec::new()),
            overview_stats_cache: Cache::builder()
                .max_capacity(4)
                .time_to_live(Duration::from_secs(3))
                .build(),
            summary_cache: Cache::builder()
                .max_capacity(64)
                .time_to_live(Duration::from_secs(5))
                .build(),
            check_cache: Cache::builder()
                .max_capacity(1)
                .time_to_live(Duration::from_secs(8))
                .build(),
            check_lock: tokio::sync::Mutex::new(()),
            last_public_fresh_check: Mutex::new(None),
            test_alert_timestamps: Mutex::new(Vec::new()),
        }
    }

    pub fn invalidate_all(&self) {
        self.overview_stats_cache.invalidate_all();
        self.summary_cache.invalidate_all();
        self.check_cache.invalidate_all();
    }

    /// Coalesced active health check with 8s TTL cache and anti-DoS cooldown for unauthenticated `?fresh=1`.
    pub async fn get_or_run_active_check(
        &self,
        st: &HealthState,
        requested_fresh: bool,
        is_admin: bool,
    ) -> ActiveCheckReport {
        let allow_fresh = if !requested_fresh {
            false
        } else if is_admin {
            true
        } else {
            let now = Instant::now();
            let mut guard = self.last_public_fresh_check.lock().unwrap();
            match *guard {
                Some(prev) if now.duration_since(prev) < PUBLIC_FRESH_CHECK_COOLDOWN => false,
                _ => {
                    *guard = Some(now);
                    true
                }
            }
        };

        if !allow_fresh {
            if let Some(cached) = self.check_cache.get(&()).await {
                return cached;
            }
        }

        // Singleflight mutex prevents thundering-herd RPC/Telegram probe amplification.
        let _guard = self.check_lock.lock().await;
        if !allow_fresh {
            if let Some(cached) = self.check_cache.get(&()).await {
                return cached;
            }
        }
        let fresh = run_active_check(
            &st.db,
            &st.http_pool,
            &st.rpc_state,
            &st.monitor_state,
            &st.tg,
            &st.cfg.telegram_chat_id,
            st.started_at,
        )
        .await;
        self.check_cache.insert((), fresh.clone()).await;
        fresh
    }

    fn is_auth_rate_limited(&self, client_key: &str) -> bool {
        let now = Instant::now();
        {
            let mut global = self.global_auth_failures.lock().unwrap();
            global.retain(|t| now.duration_since(*t) < AUTH_WINDOW);
            if global.len() >= AUTH_GLOBAL_MAX_FAILURES_PER_WINDOW {
                return true;
            }
        }
        let mut map = self.auth_failures.lock().unwrap();
        if let Some(times) = map.get_mut(client_key) {
            times.retain(|t| now.duration_since(*t) < AUTH_WINDOW);
            if times.is_empty() {
                map.remove(client_key);
                return false;
            }
            return times.len() >= AUTH_MAX_FAILURES_PER_WINDOW;
        }
        false
    }

    fn record_auth_failure(&self, client_key: &str) -> usize {
        let now = Instant::now();
        {
            let mut global = self.global_auth_failures.lock().unwrap();
            global.retain(|t| now.duration_since(*t) < AUTH_WINDOW);
            global.push(now);
        }
        let mut map = self.auth_failures.lock().unwrap();
        if map.len() >= AUTH_MAX_TRACKED_CLIENTS && !map.contains_key(client_key) {
            map.retain(|_, times| {
                times.retain(|t| now.duration_since(*t) < AUTH_WINDOW);
                !times.is_empty()
            });
            // Evict oldest-activity entries instead of clearing active attacker lockouts.
            while map.len() >= AUTH_MAX_TRACKED_CLIENTS {
                let oldest_key = map
                    .iter()
                    .min_by_key(|(_, times)| times.last().copied().unwrap_or(now))
                    .map(|(k, _)| k.clone());
                if let Some(k) = oldest_key {
                    map.remove(&k);
                } else {
                    break;
                }
            }
        }
        let entry = map.entry(client_key.to_string()).or_default();
        entry.retain(|t| now.duration_since(*t) < AUTH_WINDOW);
        entry.push(now);
        entry.len()
    }

    fn clear_auth_failures(&self, client_key: &str) {
        self.auth_failures.lock().unwrap().remove(client_key);
    }

    fn check_test_alert_cooldown(&self) -> Option<u64> {
        let now = Instant::now();
        let mut times = self.test_alert_timestamps.lock().unwrap();
        times.retain(|t| now.duration_since(*t) < TEST_ALERT_WINDOW);
        if times.len() >= TEST_ALERT_MAX_PER_WINDOW {
            let oldest = times.first().copied().unwrap_or(now);
            let wait = TEST_ALERT_WINDOW
                .saturating_sub(now.duration_since(oldest))
                .as_secs()
                .max(1);
            return Some(wait);
        }
        times.push(now);
        None
    }
}

/// Attach hardened security response headers (CSP, clickjacking, MIME sniffing,
/// referrer leakage, browser permission restrictions, and no-store caching for APIs).
pub async fn security_headers_middleware(req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    let is_sensitive_path = path.starts_with("/api/") || path == "/check";
    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(STRICT_CSP),
    );
    headers.insert(
        HeaderName::from_static("permissions-policy"),
        HeaderValue::from_static("camera=(), microphone=(), geolocation=(), payment=()"),
    );
    headers.insert(
        HeaderName::from_static("x-permitted-cross-domain-policies"),
        HeaderValue::from_static("none"),
    );
    if is_sensitive_path {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    resp
}

pub fn build_web_routes() -> Router<HealthState> {
    Router::new()
        .route("/", get(serve_index))
        .route("/assets/style.css", get(serve_css))
        .route("/assets/theme.js", get(serve_theme_js))
        .route("/assets/app.js", get(serve_js))
        .route("/api/overview", get(api_overview))
        .route("/api/tokens", get(api_tokens))
        .route("/api/transfers", get(api_transfers))
        .route("/api/summary", get(api_summary))
        .route("/api/addresses", get(api_addresses))
        .route("/api/check", get(api_check))
        .route("/api/queue/failed", get(api_queue_failed))
        .route("/api/auth/verify", post(api_auth_verify))
        .route("/api/control/stop", post(api_control_pause))
        .route("/api/control/pause", post(api_control_pause))
        .route("/api/control/resume", post(api_control_resume))
        .route("/api/control/min", post(api_control_min))
        .route("/api/control/whale", post(api_control_whale))
        .route("/api/control/types", post(api_control_types))
        .route("/api/control/report", post(api_control_report))
        .route("/api/control/addresses", post(api_control_upsert_address))
        .route(
            "/api/control/addresses/{address}",
            delete(api_control_delete_address),
        )
        .route("/api/control/backfill", post(api_control_backfill))
        .route("/api/control/tokens", post(api_control_add_token))
        .route("/api/control/tokens/switch", post(api_control_switch_token))
        .route(
            "/api/control/tokens/{address}",
            delete(api_control_remove_token),
        )
        .route("/api/control/test", post(api_control_send_test))
        .route("/api/control/queue/retry", post(api_control_retry_dead))
        .route(
            "/api/control/queue/retry/{id}",
            post(api_control_retry_single_dead),
        )
        .route("/api/control/queue/dead", delete(api_control_clear_dead))
}

async fn serve_index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn serve_css() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/css; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=300"),
        ],
        STYLE_CSS,
    )
}

async fn serve_theme_js() -> impl IntoResponse {
    (
        [
            (
                header::CONTENT_TYPE,
                "application/javascript; charset=utf-8",
            ),
            (header::CACHE_CONTROL, "public, max-age=300"),
        ],
        THEME_JS,
    )
}

async fn serve_js() -> impl IntoResponse {
    (
        [
            (
                header::CONTENT_TYPE,
                "application/javascript; charset=utf-8",
            ),
            (header::CACHE_CONTROL, "public, max-age=300"),
        ],
        APP_JS,
    )
}

/// Constant-time comparison that avoids early return on length mismatch or byte mismatch.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff: usize = a.len() ^ b.len();
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(std::hint::black_box(x ^ y));
    }
    std::hint::black_box(diff) == 0
}

/// Extract client IP bucket for brute-force throttling.
/// Prefers edge-injected single-IP headers or the **rightmost** `X-Forwarded-For` entry
/// (appended by Railway/Nginx/Envoy) so clients cannot spoof the leftmost XFF IP to bypass limits.
fn extract_client_key(headers: &HeaderMap) -> String {
    for name in [
        "cf-connecting-ip",
        "fly-client-ip",
        "x-envoy-external-address",
        "x-real-ip",
    ] {
        if let Some(val) = headers.get(name).and_then(|v| v.to_str().ok()) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.chars().take(64).collect();
            }
        }
    }
    if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        if let Some(rightmost) = xff.rsplit(',').map(str::trim).find(|s| !s.is_empty()) {
            return rightmost.chars().take(64).collect();
        }
    }
    "direct".to_string()
}

fn extract_admin_token(headers: &HeaderMap) -> Option<String> {
    if let Some(val) = headers.get("x-admin-token").and_then(|v| v.to_str().ok()) {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(bearer) = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
        {
            let trimmed = bearer.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

/// Passive read-authorization check used to decide whether to reveal unmasked Telegram Chat IDs.
/// Returns `true` when `WEB_ADMIN_TOKEN` is not configured (local/read-only diagnostics) OR when
/// the request presents a valid admin token.
pub fn is_authorized_reader(headers: &HeaderMap, configured_token: Option<&str>) -> bool {
    let Some(expected) = configured_token else {
        return true;
    };
    let Some(provided) = extract_admin_token(headers) else {
        return false;
    };
    constant_time_eq(provided.as_bytes(), expected.as_bytes())
}

fn verify_admin(
    headers: &HeaderMap,
    configured_token: Option<&str>,
    runtime: &WebRuntime,
) -> Result<(), (StatusCode, Json<Value>)> {
    let Some(expected) = configured_token else {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": "尚未配置 WEB_ADMIN_TOKEN 环境变量，请在 Railway Variables 中设置 WEB_ADMIN_TOKEN 后即可解锁网页控制"
            })),
        ));
    };

    let client_key = extract_client_key(headers);
    if runtime.is_auth_rate_limited(&client_key) {
        warn!(client = %client_key, "Blocked rate-limited Web Console admin auth attempt");
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "error": "密码错误次数过多，请 1 分钟后再试" })),
        ));
    }

    let Some(provided) = extract_admin_token(headers) else {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "请先解锁管理员控制权限" })),
        ));
    };
    if !constant_time_eq(provided.as_bytes(), expected.as_bytes()) {
        let failures = runtime.record_auth_failure(&client_key);
        warn!(
            client = %client_key,
            failures,
            "Rejected invalid Web Console admin token"
        );
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "WEB_ADMIN_TOKEN 验证失败，请核对密码" })),
        ));
    }
    runtime.clear_auth_failures(&client_key);
    Ok(())
}

#[derive(Serialize)]
struct HttpNodeView {
    url: String,
    healthy: bool,
    consecutive_failures: u32,
    last_latency_ms: Option<u64>,
    last_error: Option<String>,
}

async fn api_overview(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
) -> Json<Value> {
    let is_admin = is_authorized_reader(&headers, st.cfg.web_admin_token.as_deref());
    let today_start = beijing_today_start_utc();
    let (db_ok, stats) = if let Some(cached) = rt.overview_stats_cache.get(&today_start).await {
        (true, cached)
    } else if st.db.ping().await.is_ok() {
        let fresh = st
            .db
            .get_stats_summary(today_start)
            .await
            .unwrap_or_default();
        rt.overview_stats_cache
            .insert(today_start, fresh.clone())
            .await;
        (true, fresh)
    } else {
        (false, Default::default())
    };
    let snap = st.rpc_state.snapshot();
    let http_nodes: Vec<HttpNodeView> = st
        .http_pool
        .node_statuses()
        .into_iter()
        .map(|n| HttpNodeView {
            url: n.url_redacted,
            healthy: n.healthy,
            consecutive_failures: n.consecutive_failures,
            last_latency_ms: n.last_latency_ms,
            last_error: n.last_error,
        })
        .collect();

    let enabled_types_set = st.monitor_state.notify_types();
    let notify_types: Vec<&'static str> = ALL_TRANSFER_TYPES
        .iter()
        .filter(|t| enabled_types_set.contains(t.as_str()))
        .map(|t| t.as_str())
        .collect();
    let rules = st.monitor_state.all_address_rules();
    let watched_count = rules.iter().filter(|r| r.is_watched).count();
    let ignored_count = rules.iter().filter(|r| r.is_ignored).count();

    let server_now = Utc::now().timestamp();
    let display_chat_id = if is_admin {
        st.cfg.telegram_chat_id.clone()
    } else {
        redact_chat_id(&st.cfg.telegram_chat_id)
    };

    Json(json!({
        "chain_id": BSC_CHAIN_ID,
        "server_time": server_now,
        "server_time_beijing": format_beijing_time(server_now),
        "telegram_chat_id": display_chat_id,
        "chat_id_masked": !is_admin,
        "uptime_secs": st.started_at.elapsed().as_secs(),
        "paused": st.monitor_state.is_paused(),
        "min_transfer_amount": st.monitor_state.min_transfer_amount(),
        "whale_threshold_usd": st.monitor_state.whale_threshold_usd().map(|d| d.normalize().to_string()),
        "whale_threshold_amount": st.monitor_state.whale_threshold_amount(),
        "notify_types": notify_types,
        "daily_report_hours": st.monitor_state.daily_report_hours(),
        "whale_chat_configured": st.cfg.whale_chat_id.is_some(),
        "address_rule_counts": {
            "total": rules.len(),
            "watched": watched_count,
            "ignored": ignored_count,
        },
        "auth_configured": st.cfg.web_admin_token.is_some(),
        "db_ok": db_ok,
        "db_backend": st.db.backend_name(),
        "telemetry": {
            "ws_enabled": snap.ws_enabled,
            "ws_connected": snap.ws_connected,
            "active_ws_url": snap.active_ws_url,
            "ws_disconnected_secs": snap.ws_disconnected_secs,
            "latest_chain_block": snap.latest_chain_block,
            "last_processed_block": snap.last_processed_block,
            "block_lag": snap.block_lag,
        },
        "http_nodes": http_nodes,
        "stats": {
            "total_events": stats.total_events,
            "today_events": stats.today_events,
            "notified_events": stats.notified_events,
            "filtered_events": stats.filtered_events,
            "reorged_events": stats.reorged_events,
            "whale_events": stats.whale_events,
            "ws_reconnects": stats.ws_reconnects,
            "http_backfill_runs": stats.http_backfill_runs,
            "http_backfill_events": stats.http_backfill_events,
            "rpc_errors": stats.rpc_errors,
            "notifications_sent": stats.notifications_sent,
            "notifications_failed": stats.notifications_failed,
            "last_event_at": stats.last_event_at,
            "queue": {
                "pending": stats.queue.pending,
                "sending": stats.queue.sending,
                "sent": stats.queue.sent,
                "dead_letter": stats.queue.dead_letter,
            },
            "type_breakdown": {
                "transfer": stats.type_breakdown.transfer,
                "buy": stats.type_breakdown.buy,
                "sell": stats.type_breakdown.sell,
                "mint": stats.type_breakdown.mint,
                "burn": stats.type_breakdown.burn,
                "unknown": stats.type_breakdown.unknown,
            }
        }
    }))
}

#[derive(Serialize)]
struct TokenView {
    address: String,
    checksum_address: String,
    name: String,
    symbol: String,
    decimals: u8,
    min_transfer_amount: Option<String>,
    effective_min_transfer_amount: String,
    uses_custom_min: bool,
    enabled: bool,
    price_usd: Option<String>,
    price_updated_at: Option<i64>,
    price_age_secs: Option<i64>,
    event_count: i64,
}

async fn api_tokens(
    State(st): State<HealthState>,
) -> Result<Json<Vec<TokenView>>, (StatusCode, Json<Value>)> {
    let tokens = st.db.list_all_tokens().await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("查询代币列表失败: {e}") })),
        )
    })?;

    let counts_by_token = st.db.count_events_by_token().await.unwrap_or_default();
    let global_min = st.monitor_state.min_transfer_amount();
    let now_secs = Utc::now().timestamp();

    let market_futs = tokens.iter().map(|t| {
        let enrichment = Arc::clone(&st.enrichment);
        let enabled = t.enabled;
        let parsed = t.parsed_address().ok();
        async move {
            if !enabled {
                return (None, None);
            }
            if let Some(addr) = parsed {
                let m = enrichment.get_market_data(addr).await;
                (m.price_usd.map(|p| p.normalize().to_string()), m.fetched_at)
            } else {
                (None, None)
            }
        }
    });
    let market_results = join_all(market_futs).await;

    let out = tokens
        .into_iter()
        .zip(market_results)
        .map(|(t, (price_usd, price_updated_at))| {
            let price_age_secs = price_updated_at.map(|ts| now_secs.saturating_sub(ts).max(0));
            let event_count = counts_by_token.get(&t.address).copied().unwrap_or(0);
            let uses_custom_min = t.min_transfer_amount.is_some();
            let effective_min_transfer_amount = t
                .min_transfer_amount
                .clone()
                .unwrap_or_else(|| global_min.clone());
            TokenView {
                address: t.address,
                checksum_address: t.checksum_address,
                name: t.name,
                symbol: t.symbol,
                decimals: t.decimals,
                min_transfer_amount: t.min_transfer_amount,
                effective_min_transfer_amount,
                uses_custom_min,
                enabled: t.enabled,
                price_usd,
                price_updated_at,
                price_age_secs,
                event_count,
            }
        })
        .collect();
    Ok(Json(out))
}

fn deserialize_lenient_bool<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<String>::deserialize(deserializer)?;
    Ok(matches!(
        raw.as_deref()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref(),
        Some("1" | "true" | "yes" | "on")
    ))
}

#[derive(Deserialize)]
struct TransfersQuery {
    limit: Option<i64>,
    token: Option<String>,
    #[serde(alias = "type")]
    transfer_type: Option<String>,
    q: Option<String>,
    #[serde(default, deserialize_with = "deserialize_lenient_bool")]
    whale_only: bool,
    #[serde(default, deserialize_with = "deserialize_lenient_bool")]
    watched_only: bool,
    #[serde(default, deserialize_with = "deserialize_lenient_bool")]
    hide_filtered: bool,
}

#[derive(Serialize)]
struct TransferView {
    id: i64,
    tx_hash: String,
    log_index: i32,
    block_number: i64,
    block_timestamp: i64,
    time_beijing: String,
    token_address: String,
    token_symbol: String,
    from_address: String,
    to_address: String,
    from_label: Option<String>,
    to_label: Option<String>,
    is_watched: bool,
    amount_formatted: String,
    usd_formatted: Option<String>,
    transfer_type: String,
    transfer_type_zh: &'static str,
    is_whale: bool,
    from_balance: Option<String>,
    to_balance: Option<String>,
    detect_latency_ms: i64,
    source: String,
    notified: bool,
    filtered_out: bool,
    /// Real Telegram notification status from notification_queue:
    /// "sent" | "pending" | "sending" | "dead_letter" | "filtered" | "not_queued"
    delivery_status: String,
    delivery_error: Option<String>,
}

async fn api_transfers(
    State(st): State<HealthState>,
    Query(q): Query<TransfersQuery>,
) -> Result<Json<Vec<TransferView>>, (StatusCode, Json<Value>)> {
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let all_rules = st.monitor_state.all_address_rules();
    let rule_by_lower: HashMap<String, &AddressRule> = all_rules
        .iter()
        .map(|r| (r.address.to_ascii_lowercase(), r))
        .collect();
    let watched_addresses: Vec<String> = all_rules
        .iter()
        .filter(|r| r.is_watched)
        .map(|r| r.address.clone())
        .collect();

    let clean_query =
        q.q.as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(128).collect::<String>());
    let matched_label_addresses: Vec<String> = match &clean_query {
        Some(needle) => {
            let needle_low = needle.to_lowercase();
            all_rules
                .iter()
                .filter(|r| {
                    r.label
                        .as_deref()
                        .is_some_and(|l| l.to_lowercase().contains(&needle_low))
                })
                .map(|r| r.address.clone())
                .collect()
        }
        None => Vec::new(),
    };

    let token_address = q
        .token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase());
    let transfer_type = q
        .transfer_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase());

    let filter = TransferQueryFilter {
        limit,
        token_address,
        transfer_type,
        query: clean_query,
        matched_label_addresses,
        whale_only: q.whale_only,
        watched_only: q.watched_only,
        watched_addresses,
        hide_filtered: q.hide_filtered,
    };

    let rows = st.db.query_transfers(&filter).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("查询转账记录失败: {e}") })),
        )
    })?;

    let mut dedupe_keys: Vec<String> = Vec::with_capacity(rows.len() * 2);
    for r in &rows {
        dedupe_keys.push(format!("transfer:{}:{}", r.tx_hash, r.log_index));
        let is_watched_row = rule_by_lower
            .get(&r.from_address.to_ascii_lowercase())
            .is_some_and(|x| x.is_watched)
            || rule_by_lower
                .get(&r.to_address.to_ascii_lowercase())
                .is_some_and(|x| x.is_watched);
        if r.is_whale || is_watched_row {
            dedupe_keys.push(format!("whale:{}:{}", r.tx_hash, r.log_index));
        }
    }
    let delivery_map = st
        .db
        .get_notification_statuses_for_keys(&dedupe_keys)
        .await
        .unwrap_or_default();

    let status_rank = |s: &str| -> u8 {
        match s {
            "dead_letter" => 4,
            "sending" => 3,
            "pending" => 2,
            "sent" => 1,
            _ => 0,
        }
    };

    let views = rows
        .into_iter()
        .map(|r| {
            let tt = TransferType::from_str(&r.transfer_type).unwrap_or(TransferType::Unknown);
            let usd_formatted = r
                .usd_value
                .as_deref()
                .and_then(|s| Decimal::from_str(s).ok())
                .map(format_usd);
            let from_rule = rule_by_lower
                .get(&r.from_address.to_ascii_lowercase())
                .copied();
            let to_rule = rule_by_lower
                .get(&r.to_address.to_ascii_lowercase())
                .copied();
            let is_watched =
                from_rule.is_some_and(|x| x.is_watched) || to_rule.is_some_and(|x| x.is_watched);

            let main_key = format!("transfer:{}:{}", r.tx_hash, r.log_index);
            let whale_key = format!("whale:{}:{}", r.tx_hash, r.log_index);
            let merged_delivery = match (delivery_map.get(&main_key), delivery_map.get(&whale_key))
            {
                (Some(a), Some(b)) => {
                    if status_rank(&b.0) > status_rank(&a.0) {
                        Some(b)
                    } else {
                        Some(a)
                    }
                }
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            let (delivery_status, delivery_error) = match merged_delivery {
                Some((status, err)) => (status.clone(), err.clone()),
                None if r.filtered_out => ("filtered".to_string(), None),
                None if r.notified => ("sent".to_string(), None),
                None => ("not_queued".to_string(), None),
            };

            TransferView {
                id: r.id,
                tx_hash: r.tx_hash,
                log_index: r.log_index,
                block_number: r.block_number,
                block_timestamp: r.block_timestamp,
                time_beijing: format_beijing_time(r.block_timestamp),
                token_address: r.token_address,
                token_symbol: r.token_symbol,
                from_address: r.from_address,
                to_address: r.to_address,
                from_label: from_rule.and_then(|x| x.label.clone()),
                to_label: to_rule.and_then(|x| x.label.clone()),
                is_watched,
                amount_formatted: r.amount_formatted,
                usd_formatted,
                transfer_type: r.transfer_type,
                transfer_type_zh: tt.zh_label(),
                is_whale: r.is_whale,
                from_balance: r.from_balance,
                to_balance: r.to_balance,
                detect_latency_ms: r.detect_latency_ms,
                source: r.source,
                notified: r.notified,
                filtered_out: r.filtered_out,
                delivery_status,
                delivery_error,
            }
        })
        .collect();
    Ok(Json(views))
}

#[derive(Deserialize, Default)]
struct CheckQuery {
    #[serde(default, deserialize_with = "deserialize_lenient_bool")]
    fresh: bool,
}

async fn api_check(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Query(q): Query<CheckQuery>,
) -> impl IntoResponse {
    let is_admin = is_authorized_reader(&headers, st.cfg.web_admin_token.as_deref());
    let mut report = rt.get_or_run_active_check(&st, q.fresh, is_admin).await;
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

async fn api_auth_verify(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    Ok(Json(json!({ "ok": true })))
}

async fn api_control_pause(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    st.db.set_paused(true).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("数据库保存失败: {e}") })),
        )
    })?;
    st.monitor_state.set_paused(true);
    let cleared_pending = st.db.clear_pending_notifications().await.unwrap_or(0);
    rt.invalidate_all();
    info!(
        cleared_pending,
        "Stopped all monitoring & notifications via Web Console"
    );
    Ok(Json(json!({
        "ok": true,
        "paused": true,
        "cleared_pending": cleared_pending
    })))
}

async fn api_control_resume(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    // Advance block cursor to current BSC tip before resuming so stopped-window transfers are not replayed
    let tip = match st.http_pool.get_block_number().await {
        Ok(b) => {
            st.rpc_state.update_latest_chain_block(b);
            Some(b)
        }
        Err(_) => {
            let cached = st.rpc_state.latest_chain_block();
            (cached > 0).then_some(cached)
        }
    };
    if let Some(latest) = tip {
        if st.db.advance_last_processed_block(latest).await.is_ok() {
            st.rpc_state.advance_last_processed_block(latest);
        }
    }
    st.db.set_paused(false).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("数据库保存失败: {e}") })),
        )
    })?;
    st.monitor_state.set_paused(false);
    st.wake_dispatcher.notify_one();
    rt.invalidate_all();
    info!("Resumed monitoring & notifications via Web Console");
    Ok(Json(json!({ "ok": true, "paused": false })))
}

#[derive(Deserialize)]
struct SetMinBody {
    amount: String,
    token_address: Option<String>,
    #[serde(default)]
    apply_all: bool,
}

async fn api_control_min(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Json(body): Json<SetMinBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    let normalized = normalize_decimal_string(&body.amount).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("数量格式无效: {e}（支持如 1000、10k、5万、0）") })),
        )
    })?;

    if let Some(raw_addr) = body.token_address.filter(|s| !s.trim().is_empty()) {
        let addr = parse_token_input_address(&raw_addr).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "代币合约地址格式无效" })),
            )
        })?;
        let key = address_key(addr);
        let override_val = if normalized == "0" {
            None
        } else {
            Some(normalized.as_str())
        };
        let found = st
            .db
            .set_token_min_amount(&key, override_val)
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": format!("数据库更新失败: {e}") })),
                )
            })?;
        if !found {
            return Err((
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "未找到该监控代币" })),
            ));
        }
        if let Ok(Some(updated)) = st.db.get_token(&key).await {
            st.monitor_state.upsert_token(updated);
        }
        rt.invalidate_all();
        info!(token = %key, min = %normalized, "Updated per-token min threshold via Web Console");
        return Ok(Json(json!({
            "ok": true,
            "token_address": key,
            "min_transfer_amount": normalized
        })));
    }

    st.db
        .set_min_transfer_amount(&normalized)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("数据库保存失败: {e}") })),
            )
        })?;
    st.monitor_state.set_min_transfer_amount(normalized.clone());

    let active = st.monitor_state.active_tokens();
    let custom_tokens: Vec<_> = active
        .iter()
        .filter(|t| t.min_transfer_amount.is_some())
        .collect();

    let mut cleared_overrides = 0u64;
    let mut synced_single_symbol: Option<String> = None;
    let mut remaining_overrides: Vec<String> = Vec::new();

    if body.apply_all {
        cleared_overrides = st.db.clear_all_token_min_overrides().await.unwrap_or(0);
        st.monitor_state.clear_all_token_min_overrides();
    } else if active.len() == 1 && custom_tokens.len() == 1 {
        // Mirror Telegram `/min`: in single-token mode, clear the sole active token's stale
        // per-token override so editing the global threshold takes effect immediately.
        let single = custom_tokens[0];
        if st
            .db
            .set_token_min_amount(&single.address, None)
            .await
            .is_ok()
        {
            if let Ok(Some(updated)) = st.db.get_token(&single.address).await {
                st.monitor_state.upsert_token(updated);
                synced_single_symbol = Some(single.symbol.clone());
                cleared_overrides = 1;
            }
        }
    } else if !custom_tokens.is_empty() {
        remaining_overrides = custom_tokens.iter().map(|t| t.symbol.clone()).collect();
    }

    rt.invalidate_all();
    info!(
        min = %normalized,
        apply_all = body.apply_all,
        cleared_overrides,
        synced_single = ?synced_single_symbol,
        "Updated global min threshold via Web Console"
    );
    Ok(Json(json!({
        "ok": true,
        "min_transfer_amount": normalized,
        "cleared_overrides": cleared_overrides,
        "synced_single_symbol": synced_single_symbol,
        "remaining_overrides": remaining_overrides
    })))
}

#[derive(Deserialize)]
struct AddTokenBody {
    address: String,
    #[serde(default)]
    min_transfer_amount: Option<String>,
}

async fn api_control_add_token(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Json(body): Json<AddTokenBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    let addr = parse_token_input_address(&body.address).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "无效的 BSC 合约地址，请输入完整 0x 开头的 42 位地址（或粘贴 BscScan / DexScreener / GMGN 链接）" })),
        )
    })?;

    let explicit_min: Option<Option<String>> = match body
        .min_transfer_amount
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw_min) => {
            let norm = normalize_decimal_string(raw_min).map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": format!("过滤小额数量格式无效: {e}") })),
                )
            })?;
            if norm == "0" {
                Some(None)
            } else {
                Some(Some(norm))
            }
        }
        None => None,
    };

    let token = st
        .http_pool
        .fetch_token_metadata(addr, None)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("读取链上 ERC-20 代币信息失败: {e}") })),
            )
        })?;

    st.db.upsert_token(&token).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("保存代币失败: {e}") })),
        )
    })?;

    if let Some(opt_min) = explicit_min {
        let _ = st
            .db
            .set_token_min_amount(&token.address, opt_min.as_deref())
            .await;
    }

    // Re-read persisted row so re-enabling a previously disabled token preserves per-token min_transfer_amount.
    let stored_token = st
        .db
        .get_token(&token.address)
        .await
        .ok()
        .flatten()
        .unwrap_or(token);

    st.monitor_state.upsert_token(stored_token.clone());
    rt.invalidate_all();

    let ps = Arc::clone(st.enrichment.price_service());
    tokio::spawn(async move {
        let _ = ps.refresh_token(addr).await;
    });

    let global_min = st.monitor_state.min_transfer_amount();
    let effective_min = stored_token
        .min_transfer_amount
        .clone()
        .unwrap_or(global_min);

    info!(symbol = %stored_token.symbol, address = %stored_token.checksum_address, "Added monitored token via Web Console");
    Ok(Json(json!({
        "ok": true,
        "address": stored_token.address,
        "checksum_address": stored_token.checksum_address,
        "name": stored_token.name,
        "symbol": stored_token.symbol,
        "decimals": stored_token.decimals,
        "min_transfer_amount": stored_token.min_transfer_amount,
        "effective_min_transfer_amount": effective_min
    })))
}

#[derive(Deserialize)]
struct SwitchTokenBody {
    address: String,
    #[serde(default)]
    min_transfer_amount: Option<String>,
    #[serde(default)]
    auto_resume: Option<bool>,
}

async fn api_control_switch_token(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Json(body): Json<SwitchTokenBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;

    let trimmed = body.address.trim();
    let addr = if let Ok(a) = parse_token_input_address(trimmed) {
        a
    } else {
        // Also allow switching by known token Symbol
        let all_tokens = st.db.list_all_tokens().await.unwrap_or_default();
        let matches: Vec<_> = all_tokens
            .into_iter()
            .filter(|t| t.symbol.eq_ignore_ascii_case(trimmed))
            .collect();
        match matches.len() {
            1 => matches[0].parsed_address().map_err(|_| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "无效的 BSC 合约地址" })),
                )
            })?,
            n if n > 1 => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "error": format!("匹配到 {n} 个同名代币 ({trimmed})，请直接输入完整 0x 合约地址或粘贴浏览器链接")
                    })),
                ));
            }
            _ => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "error": "无效的 BSC 合约地址，请输入完整 0x 开头的 42 位地址（或粘贴 BscScan / DexScreener / GMGN 链接）"
                    })),
                ));
            }
        }
    };

    let mut explicit_zero = false;
    let explicit_min: Option<Option<String>> = match body
        .min_transfer_amount
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw_min) => {
            let norm = normalize_decimal_string(raw_min).map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": format!("过滤小额数量格式无效: {e}（支持如 1000、10k、5万、0）") })),
                )
            })?;
            if norm == "0" {
                explicit_zero = true;
                Some(None)
            } else {
                Some(Some(norm))
            }
        }
        None => None,
    };

    // 1. Fetch & validate on-chain ERC-20 metadata AND latest chain tip BEFORE mutating DB or queue
    let token = st
        .http_pool
        .fetch_token_metadata(addr, None)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": format!("读取链上 ERC-20 代币信息失败（原有监控未被改动）: {e}")
                })),
            )
        })?;
    let tip = match st.http_pool.get_block_number().await {
        Ok(b) => {
            st.rpc_state.update_latest_chain_block(b);
            Some(b)
        }
        Err(_) => {
            let cached = st.rpc_state.latest_chain_block();
            (cached > 0).then_some(cached)
        }
    };

    let was_paused = st.monitor_state.is_paused();
    let prev_active = st.monitor_state.active_addresses();
    let already_sole_active = prev_active.len() == 1 && prev_active[0] == addr;

    // 2. Atomically switch active token in DB
    let min_override_ref = explicit_min.as_ref().map(|opt| opt.as_deref());
    let replaced = st
        .db
        .switch_to_single_token(&token, min_override_ref)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("切换监控代币失败: {e}") })),
            )
        })?;

    // If caller explicitly passed `0` when switching in single-token mode, also reset global min
    // to `"0"` so a stale non-zero global threshold (e.g. from a meme token) doesn't silently apply.
    if explicit_zero
        && st.monitor_state.min_transfer_amount() != "0"
        && st.db.set_min_transfer_amount("0").await.is_ok()
    {
        st.monitor_state.set_min_transfer_amount("0".to_string());
    }

    let stored_token = st
        .db
        .get_token(&token.address)
        .await
        .ok()
        .flatten()
        .unwrap_or(token);

    // 3. Advance block cursor monotonically BEFORE exposing the new token so reconciler never replays old blocks
    if let Some(latest) = tip {
        if st.db.advance_last_processed_block(latest).await.is_ok() {
            st.rpc_state.advance_last_processed_block(latest);
        }
    }

    // 4. Atomically hot-swap in-memory registry & WebSocket subscription BEFORE purging pending queue
    //    so in-flight old-token workers stop enqueueing before the queue is cleared.
    st.monitor_state
        .replace_all_tokens(vec![stored_token.clone()]);

    // 5. Clear stale pending outbox notifications when old token(s) were replaced or resuming from stop
    let cleared_pending = if !replaced.is_empty() || was_paused {
        st.db.clear_pending_notifications().await.unwrap_or(0)
    } else {
        0
    };

    // 6. Auto-resume if monitoring was previously stopped (unless caller passed auto_resume: false)
    let mut auto_resumed = false;
    if body.auto_resume.unwrap_or(true)
        && st.monitor_state.is_paused()
        && st.db.set_paused(false).await.is_ok()
    {
        st.monitor_state.set_paused(false);
        st.wake_dispatcher.notify_one();
        auto_resumed = true;
    }

    rt.invalidate_all();

    let ps = Arc::clone(st.enrichment.price_service());
    tokio::spawn(async move {
        let _ = ps.refresh_token(addr).await;
    });

    let global_min = st.monitor_state.min_transfer_amount();
    let effective_min = stored_token
        .min_transfer_amount
        .clone()
        .unwrap_or(global_min);
    let replaced_symbols: Vec<String> = replaced.iter().map(|t| t.symbol.clone()).collect();

    info!(
        symbol = %stored_token.symbol,
        address = %stored_token.checksum_address,
        replaced = replaced.len(),
        already_sole_active,
        cleared_pending,
        auto_resumed,
        "Seamlessly switched monitored token via Web Console"
    );

    Ok(Json(json!({
        "ok": true,
        "address": stored_token.address,
        "checksum_address": stored_token.checksum_address,
        "name": stored_token.name,
        "symbol": stored_token.symbol,
        "decimals": stored_token.decimals,
        "min_transfer_amount": stored_token.min_transfer_amount,
        "effective_min_transfer_amount": effective_min,
        "replaced_tokens": replaced_symbols,
        "already_active": already_sole_active,
        "cleared_pending": cleared_pending,
        "auto_resumed": auto_resumed
    })))
}

async fn api_control_remove_token(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Path(raw_addr): Path<String>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    let addr = parse_address(&raw_addr).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "无效的 BSC 合约地址" })),
        )
    })?;

    let key = address_key(addr);
    let disabled = st.db.disable_token(&key).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("数据库更新失败: {e}") })),
        )
    })?;
    if !disabled {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "该代币当前不在启用的监控列表中" })),
        ));
    }
    st.monitor_state.remove_token(addr);
    if st.monitor_state.active_addresses().is_empty() {
        let _ = st.db.clear_pending_notifications().await;
    }
    rt.invalidate_all();
    info!(address = %key, "Disabled monitored token via Web Console");
    Ok(Json(json!({ "ok": true, "address": key })))
}

#[derive(Deserialize, Default)]
struct SendTestBody {
    chat_id: Option<String>,
}

fn is_valid_telegram_chat_id_format(raw: &str) -> bool {
    let t = raw.trim();
    if t.is_empty() || t.len() > 64 {
        return false;
    }
    if let Some(handle) = t.strip_prefix('@') {
        return handle.len() >= 3
            && handle
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_');
    }
    let digits = t.strip_prefix('-').unwrap_or(t);
    !digits.is_empty() && digits.len() <= 20 && digits.chars().all(|c| c.is_ascii_digit())
}

async fn api_control_send_test(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    body: Option<Json<SendTestBody>>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    let custom_chat = body
        .and_then(|Json(b)| b.chat_id)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    if let Some(ref cid) = custom_chat {
        if !is_valid_telegram_chat_id_format(cid) {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "Chat ID 格式无效：私聊请填纯数字（无负号），群组/频道请填 -100 开头的数字或公开频道 @频道名"
                })),
            ));
        }
    }
    if let Some(wait_secs) = rt.check_test_alert_cooldown() {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({
                "error": format!("测试消息发送过于频繁，请 {wait_secs} 秒后再试")
            })),
        ));
    }
    let target_chat_id = custom_chat.unwrap_or_else(|| st.cfg.telegram_chat_id.clone());

    let started = std::time::Instant::now();
    let latest_block = st
        .http_pool
        .get_block_number()
        .await
        .unwrap_or_else(|_| st.rpc_state.latest_chain_block());
    let rpc_ms = started.elapsed().as_millis() as u64;
    let tokens = st.monitor_state.active_tokens();
    let preview = format_test_preview_alert(tokens.first(), latest_block, rpc_ms);

    match st.tg.send_html(&target_chat_id, &preview).await {
        TelegramSendOutcome::Sent(msg_id) => Ok(Json(json!({
            "ok": true,
            "target_chat_id": target_chat_id,
            "message_id": msg_id
        }))),
        TelegramSendOutcome::RateLimited {
            retry_after_secs,
            description,
        } => Err((
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({
                "error": format!("Telegram 触发限流 ({retry_after_secs}s): {description}")
            })),
        )),
        TelegramSendOutcome::PermanentError(err)
        | TelegramSendOutcome::RetryableError(err)
        | TelegramSendOutcome::AmbiguousTransportError(err) => {
            let hint = diagnose_telegram_chat_id(&target_chat_id, Some(&err), None);
            let msg = match &hint {
                Some(h) => format!("发送到 Telegram ({target_chat_id}) 失败: {err}。{h}"),
                None => format!("发送到 Telegram ({target_chat_id}) 失败: {err}"),
            };
            Err((
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "error": msg,
                    "target_chat_id": target_chat_id,
                    "diagnosis_hint": hint
                })),
            ))
        }
    }
}

fn unescape_basic_html_entities(s: &str) -> String {
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn strip_html_preview(html: &str, max_chars: usize) -> String {
    let mut plain = String::with_capacity(html.len().min(max_chars * 2));
    let mut in_tag = false;
    let mut prev_space = false;
    for ch in html.chars() {
        match ch {
            '<' => in_tag = true,
            '>' => in_tag = false,
            _ if in_tag => {}
            c if c.is_whitespace() => {
                if !prev_space && !plain.is_empty() {
                    plain.push(' ');
                    prev_space = true;
                }
            }
            c => {
                plain.push(c);
                prev_space = false;
            }
        }
        if plain.chars().count() >= max_chars + 24 {
            break;
        }
    }
    let decoded = unescape_basic_html_entities(plain.trim());
    let mut chars = decoded.chars();
    let truncated: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{truncated}…")
    } else {
        truncated
    }
}

#[derive(Serialize)]
struct DeadLetterView {
    id: i64,
    dedupe_key: String,
    chat_id: String,
    chat_id_masked: bool,
    message_preview: String,
    attempt_count: i32,
    ambiguous_count: i32,
    last_error: Option<String>,
    diagnosis_hint: Option<String>,
    updated_at_beijing: String,
}

async fn api_queue_failed(
    State(st): State<HealthState>,
    headers: HeaderMap,
) -> Result<Json<Vec<DeadLetterView>>, (StatusCode, Json<Value>)> {
    let is_admin = is_authorized_reader(&headers, st.cfg.web_admin_token.as_deref());
    let rows = st.db.get_dead_letter_notifications(20).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("读取死信队列失败: {e}") })),
        )
    })?;

    let views = rows
        .into_iter()
        .map(|r| {
            let raw_hint = diagnose_telegram_chat_id(&r.chat_id, r.last_error.as_deref(), None);
            let (display_chat_id, diagnosis_hint) = if is_admin {
                (r.chat_id, raw_hint)
            } else {
                let masked_hint = raw_hint.map(|h| mask_chat_id_in_text(&h, &r.chat_id));
                (redact_chat_id(&r.chat_id), masked_hint)
            };
            DeadLetterView {
                id: r.id,
                dedupe_key: r.dedupe_key,
                chat_id: display_chat_id,
                chat_id_masked: !is_admin,
                message_preview: strip_html_preview(&r.message_html, 90),
                attempt_count: r.attempt_count,
                ambiguous_count: r.ambiguous_count,
                last_error: r.last_error,
                diagnosis_hint,
                updated_at_beijing: format_beijing_time(r.updated_at),
            }
        })
        .collect();
    Ok(Json(views))
}

async fn api_control_retry_dead(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    if st.monitor_state.is_paused() {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({ "error": "当前监控已停止，请先点击「一键恢复监控」后再重发失败通知" })),
        ));
    }
    let count = st
        .db
        .retry_dead_letter_notifications(&st.cfg.telegram_chat_id, st.cfg.whale_chat_id.as_deref())
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("重发死信队列失败: {e}") })),
            )
        })?;
    if count > 0 {
        st.wake_dispatcher.notify_one();
    }
    rt.invalidate_all();
    info!(
        retried = count,
        target_chat_id = %st.cfg.telegram_chat_id,
        "Re-queued dead-letter notifications via Web Console with current target Chat ID"
    );
    Ok(Json(json!({ "ok": true, "retried": count })))
}

async fn api_control_retry_single_dead(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    if st.monitor_state.is_paused() {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({ "error": "当前监控已停止，请先点击「一键恢复监控」后再重发失败通知" })),
        ));
    }
    let retried = st
        .db
        .retry_single_dead_letter_notification(
            id,
            &st.cfg.telegram_chat_id,
            st.cfg.whale_chat_id.as_deref(),
        )
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("单条重发死信失败: {e}") })),
            )
        })?;
    if !retried {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "该死信记录不存在或已重新入队" })),
        ));
    }
    st.wake_dispatcher.notify_one();
    rt.invalidate_all();
    info!(
        id,
        target_chat_id = %st.cfg.telegram_chat_id,
        "Re-queued single dead-letter notification via Web Console"
    );
    Ok(Json(json!({ "ok": true, "id": id })))
}

async fn api_control_clear_dead(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    let deleted = st.db.clear_dead_letter_notifications().await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("清空死信队列失败: {e}") })),
        )
    })?;
    rt.invalidate_all();
    info!(deleted, "Cleared dead-letter notifications via Web Console");
    Ok(Json(json!({ "ok": true, "deleted": deleted })))
}

#[derive(Deserialize)]
struct SummaryQuery {
    hours: Option<u32>,
    token: Option<String>,
}

async fn api_summary(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    Query(q): Query<SummaryQuery>,
) -> Result<Json<PeriodSummary>, (StatusCode, Json<Value>)> {
    let hours = q.hours.unwrap_or(24).clamp(1, 168);
    let tok_addr = q
        .token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase());
    let cache_key = (hours, tok_addr.clone());
    if let Some(cached) = rt.summary_cache.get(&cache_key).await {
        return Ok(Json(cached));
    }

    let labels = st.monitor_state.label_map_lowercase();
    let tok_sym = match &tok_addr {
        Some(a) => st.db.get_token(a).await.ok().flatten().map(|t| t.symbol),
        None => None,
    };
    let summary = st
        .db
        .get_period_summary_for_token(hours, &labels, tok_addr.as_deref(), tok_sym)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("计算资金汇总失败: {e}") })),
            )
        })?;
    rt.summary_cache.insert(cache_key, summary.clone()).await;
    Ok(Json(summary))
}

async fn api_addresses(State(st): State<HealthState>) -> Json<Vec<AddressRule>> {
    Json(st.monitor_state.all_address_rules())
}

#[derive(Deserialize)]
struct UpsertAddressBody {
    address: String,
    label: Option<String>,
    #[serde(default)]
    is_watched: bool,
    #[serde(default)]
    is_ignored: bool,
}

async fn api_control_upsert_address(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Json(body): Json<UpsertAddressBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    let addr = parse_address(&body.address).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "无效的 BSC 地址，请输入完整 0x 开头的 42 位地址" })),
        )
    })?;
    let clean_label = body
        .label
        .map(|s| s.trim().chars().take(48).collect::<String>())
        .filter(|s| !s.is_empty());
    let is_watched = body.is_watched;
    // Watched takes precedence over ignored so a rule cannot be both simultaneously
    let is_ignored = !is_watched && body.is_ignored;
    let key = address_key(addr);

    if clean_label.is_none() && !is_watched && !is_ignored {
        st.db.delete_address_rule(&key).await.map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("删除地址规则失败: {e}") })),
            )
        })?;
        st.monitor_state.remove_address_rule(&addr);
        rt.summary_cache.invalidate_all();
        return Ok(Json(json!({ "ok": true, "deleted": true, "address": key })));
    }

    let rule = AddressRule {
        address: key,
        checksum_address: address_checksum(addr),
        label: clean_label,
        is_watched,
        is_ignored,
        updated_at: Utc::now().timestamp(),
    };
    st.db.upsert_address_rule(&rule).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("保存地址规则失败: {e}") })),
        )
    })?;
    st.monitor_state.upsert_address_rule(rule.clone());
    rt.summary_cache.invalidate_all();
    info!(
        address = %rule.checksum_address,
        watched = rule.is_watched,
        ignored = rule.is_ignored,
        "Upserted address rule via Web Console"
    );
    Ok(Json(json!({ "ok": true, "rule": rule })))
}

async fn api_control_delete_address(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Path(raw_addr): Path<String>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    let addr = parse_address(&raw_addr).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "无效的 BSC 地址" })),
        )
    })?;
    let key = address_key(addr);
    let deleted = st.db.delete_address_rule(&key).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("删除地址规则失败: {e}") })),
        )
    })?;
    st.monitor_state.remove_address_rule(&addr);
    rt.summary_cache.invalidate_all();
    info!(address = %key, deleted, "Deleted address rule via Web Console");
    Ok(Json(json!({ "ok": true, "deleted": deleted })))
}

#[derive(Deserialize)]
struct SetWhaleBody {
    usd: Option<String>,
    amount: Option<String>,
}

async fn api_control_whale(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Json(body): Json<SetWhaleBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    if body.usd.is_none() && body.amount.is_none() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "请提供 usd 或 amount 参数" })),
        ));
    }

    // Validate BOTH fields upfront before persisting either so a malformed second field never leaves partial writes.
    let parsed_usd: Option<Option<Decimal>> = match body.usd {
        Some(raw_usd) => {
            let cleaned: String = raw_usd
                .trim()
                .trim_start_matches('$')
                .chars()
                .filter(|&c| c != ',' && c != '_')
                .collect();
            let trimmed = cleaned.as_str();
            let val = if trimmed.is_empty() || trimmed == "0" || trimmed.eq_ignore_ascii_case("off")
            {
                None
            } else {
                let d = Decimal::from_str(trimmed).map_err(|_| {
                    (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": "大额 USD 阈值格式无效" })),
                    )
                })?;
                if d.is_sign_negative() {
                    return Err((
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": "大额 USD 阈值不能为负数" })),
                    ));
                }
                if d == Decimal::ZERO {
                    None
                } else {
                    Some(d)
                }
            };
            Some(val)
        }
        None => None,
    };

    let parsed_amount: Option<Option<String>> = match body.amount {
        Some(raw_amt) => {
            let trimmed = raw_amt.trim();
            let val = if trimmed.is_empty() || trimmed == "0" || trimmed.eq_ignore_ascii_case("off")
            {
                None
            } else {
                let norm = normalize_decimal_string(trimmed).map_err(|e| {
                    (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": format!("大额数量阈值格式无效: {e}") })),
                    )
                })?;
                if norm == "0" {
                    None
                } else {
                    Some(norm)
                }
            };
            Some(val)
        }
        None => None,
    };

    if let Some(new_usd) = parsed_usd {
        st.db.set_whale_threshold_usd(new_usd).await.map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("保存大额 USD 阈值失败: {e}") })),
            )
        })?;
        st.monitor_state.set_whale_threshold_usd(new_usd);
    }

    if let Some(new_amt) = parsed_amount {
        st.db
            .set_whale_threshold_amount(new_amt.as_deref())
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": format!("保存大额数量阈值失败: {e}") })),
                )
            })?;
        st.monitor_state.set_whale_threshold_amount(new_amt);
    }

    info!("Updated whale thresholds via Web Console");
    Ok(Json(json!({
        "ok": true,
        "whale_threshold_usd": st.monitor_state.whale_threshold_usd().map(|d| d.normalize().to_string()),
        "whale_threshold_amount": st.monitor_state.whale_threshold_amount(),
    })))
}

#[derive(Deserialize)]
struct SetTypesBody {
    types: Vec<String>,
}

async fn api_control_types(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Json(body): Json<SetTypesBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    if body.types.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "至少需要保留一种推送交易类型" })),
        ));
    }
    let joined = body.types.join(",");
    let parsed = parse_notify_types(&joined).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        )
    })?;
    let csv = format_notify_types_csv(&parsed);
    st.db.set_notify_types(&csv).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("保存交易类型过滤失败: {e}") })),
        )
    })?;
    st.monitor_state.set_notify_types(parsed.clone());
    let ordered: Vec<&'static str> = ALL_TRANSFER_TYPES
        .iter()
        .filter(|t| parsed.contains(t.as_str()))
        .map(|t| t.as_str())
        .collect();
    info!(types = %csv, "Updated notify_types via Web Console");
    Ok(Json(json!({ "ok": true, "notify_types": ordered })))
}

#[derive(Deserialize)]
struct SetReportBody {
    hours: String,
}

async fn api_control_report(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Json(body): Json<SetReportBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    let parsed = parse_daily_report_hours(&body.hours).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        )
    })?;
    let csv = format_daily_report_hours(&parsed);
    st.db.set_daily_report_hours(&csv).await.map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("保存定时简报计划失败: {e}") })),
        )
    })?;
    st.monitor_state.set_daily_report_hours(parsed.clone());
    info!(hours = %csv, "Updated daily_report_hours via Web Console");
    Ok(Json(json!({ "ok": true, "daily_report_hours": parsed })))
}

#[derive(Deserialize)]
struct BackfillBody {
    blocks: Option<u64>,
    token_address: Option<String>,
    #[serde(default)]
    notify: bool,
}

async fn api_control_backfill(
    State(st): State<HealthState>,
    Extension(rt): Extension<Arc<WebRuntime>>,
    headers: HeaderMap,
    Json(body): Json<BackfillBody>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    verify_admin(&headers, st.cfg.web_admin_token.as_deref(), &rt)?;
    if body.notify && st.monitor_state.is_paused() {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({
                "error": "当前监控已停止，无法开启推送回溯；请使用静默回溯，或先点击「一键恢复监控」"
            })),
        ));
    }
    let blocks = body.blocks.unwrap_or(500);
    if blocks == 0 || blocks > MAX_MANUAL_BACKFILL_BLOCKS {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": format!("回溯区块数必须在 1 ~ {MAX_MANUAL_BACKFILL_BLOCKS} 之间")
            })),
        ));
    }

    let mut targets = Vec::new();
    if let Some(raw_addr) = body.token_address.filter(|s| !s.trim().is_empty()) {
        let addr = parse_address(&raw_addr).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "无效的代币合约地址" })),
            )
        })?;
        if st.monitor_state.get_token(&addr).is_none() {
            return Err((
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "该代币当前未启用监控" })),
            ));
        }
        targets.push(addr);
    }

    let report = st
        .processor
        .backfill_blocks(&targets, blocks, body.notify)
        .await
        .map_err(|e| {
            let msg = e.to_string();
            let code = if msg.contains(BACKFILL_IN_PROGRESS_ERR) {
                StatusCode::CONFLICT
            } else {
                StatusCode::BAD_GATEWAY
            };
            (
                code,
                Json(json!({ "error": format!("历史回溯失败: {msg}") })),
            )
        })?;

    rt.invalidate_all();

    Ok(Json(json!({
        "ok": true,
        "report": report,
    })))
}
