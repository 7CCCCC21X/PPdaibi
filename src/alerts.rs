use crate::config::Config;
use crate::db::Database;
use crate::monitor::MonitorState;
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::telegram::formatter::{escape_html, format_beijing_time};
use crate::telegram::{TelegramClient, TelegramSendOutcome};
use chrono::Utc;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Notify};
use tracing::{error, info, warn};

const PRIORITY_OPS_ALERT: i16 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AlertKind {
    RpcUnhealthy,
    RpcAllDown,
    WsDisconnectedLong,
    SyncLag,
    DatabaseError,
    QueueBacklog,
}

impl AlertKind {
    pub fn title_zh(&self) -> &'static str {
        match self {
            AlertKind::RpcUnhealthy => "部分 RPC 节点异常",
            AlertKind::RpcAllDown => "全部 RPC 节点不可用",
            AlertKind::WsDisconnectedLong => "WebSocket 长时间断开",
            AlertKind::SyncLag => "区块同步落后",
            AlertKind::DatabaseError => "数据库异常",
            AlertKind::QueueBacklog => "Telegram 消息积压",
        }
    }
}

struct ActiveFault {
    started_at: Instant,
    notified: bool,
}

struct AlertState {
    active_faults: HashMap<AlertKind, ActiveFault>,
    last_sent: HashMap<AlertKind, Instant>,
    last_recovery_sent: HashMap<AlertKind, Instant>,
}

pub struct AlertManager {
    db: Database,
    tg: Arc<TelegramClient>,
    monitor_state: Arc<MonitorState>,
    chat_id: String,
    wake_notify: Arc<Notify>,
    cooldown: Duration,
    state: Mutex<AlertState>,
}

impl AlertManager {
    pub fn new(
        db: Database,
        tg: Arc<TelegramClient>,
        monitor_state: Arc<MonitorState>,
        chat_id: String,
        wake_notify: Arc<Notify>,
        cooldown_secs: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            db,
            tg,
            monitor_state,
            chat_id,
            wake_notify,
            cooldown: Duration::from_secs(cooldown_secs),
            state: Mutex::new(AlertState {
                active_faults: HashMap::new(),
                last_sent: HashMap::new(),
                last_recovery_sent: HashMap::new(),
            }),
        })
    }

    /// Suppress all operational anomaly/recovery alerts when monitoring is explicitly stopped/paused
    /// or when all monitored tokens have been disabled.
    fn is_silenced(&self) -> bool {
        self.monitor_state.is_paused() || self.monitor_state.active_addresses().is_empty()
    }

    /// Report an anomaly. Rate-limited per `AlertKind` to avoid alert storms.
    pub async fn report_anomaly(&self, kind: AlertKind, detail: &str) {
        if self.is_silenced() {
            return;
        }
        let should_send = {
            let mut st = self.state.lock().unwrap();
            let now = Instant::now();
            let allowed = match st.last_sent.get(&kind) {
                None => true,
                Some(&prev) => now.saturating_duration_since(prev) >= self.cooldown,
            };
            let entry = st.active_faults.entry(kind).or_insert(ActiveFault {
                started_at: now,
                notified: false,
            });
            if allowed {
                entry.notified = true;
                st.last_sent.insert(kind, now);
            }
            allowed
        };

        if !should_send {
            return;
        }

        let now_ts = Utc::now().timestamp();
        let html = format!(
            "⚠️ <b>BSC 监控系统异常告警</b>\n\n\
             异常类型：<b>{}</b>\n\
             详情：{}\n\
             时间：{} (UTC+8)",
            kind.title_zh(),
            escape_html(detail),
            format_beijing_time(now_ts),
        );

        warn!(kind = ?kind, detail, "Dispatching rate-limited operational anomaly alert");
        let sent_ok = self.dispatch_alert(kind, "anomaly", now_ts, &html).await;
        if !sent_ok {
            // Allow retry on next cycle if direct emergency delivery failed
            let mut st = self.state.lock().unwrap();
            st.last_sent.remove(&kind);
            if let Some(f) = st.active_faults.get_mut(&kind) {
                f.notified = false;
            }
        }
    }

    /// Mark an anomaly as resolved; sends a recovery notice only if the fault was actually notified.
    pub async fn report_recovered(&self, kind: AlertKind, detail: &str) {
        if self.is_silenced() {
            self.state.lock().unwrap().active_faults.remove(&kind);
            return;
        }
        let fault_duration = {
            let mut st = self.state.lock().unwrap();
            let Some(fault) = st.active_faults.get(&kind) else {
                return;
            };
            if !fault.notified {
                st.active_faults.remove(&kind);
                return;
            }
            let now = Instant::now();
            if let Some(&prev_rec) = st.last_recovery_sent.get(&kind) {
                if now.saturating_duration_since(prev_rec) < Duration::from_secs(60) {
                    st.active_faults.remove(&kind);
                    return;
                }
            }
            let started = st.active_faults.remove(&kind).unwrap().started_at;
            st.last_recovery_sent.insert(kind, now);
            now.saturating_duration_since(started)
        };

        let now_ts = Utc::now().timestamp();
        let html = format!(
            "✅ <b>BSC 监控服务恢复正常</b>\n\n\
             恢复项目：<b>{}</b>\n\
             持续时长：{} 秒\n\
             状态：{}\n\
             时间：{} (UTC+8)",
            kind.title_zh(),
            fault_duration.as_secs(),
            escape_html(detail),
            format_beijing_time(now_ts),
        );

        info!(kind = ?kind, duration_secs = fault_duration.as_secs(), "Dispatching recovery alert");
        let _ = self.dispatch_alert(kind, "recovered", now_ts, &html).await;
    }

    async fn dispatch_alert(&self, kind: AlertKind, phase: &str, now_ts: i64, html: &str) -> bool {
        if self.is_silenced() {
            return false;
        }
        // When the DB itself is the faulty component, send directly via Telegram HTTP API
        // so operators are still alerted immediately.
        if kind == AlertKind::DatabaseError {
            return match self.tg.send_html(&self.chat_id, html).await {
                TelegramSendOutcome::Sent(_) => true,
                other => {
                    error!(?other, "Direct emergency Telegram alert delivery failed");
                    false
                }
            };
        }

        let dedupe_key = format!("alert:{kind:?}:{phase}:{now_ts}");
        match self
            .db
            .enqueue_notification(&dedupe_key, &self.chat_id, html, PRIORITY_OPS_ALERT)
            .await
        {
            Ok(_) => {
                if self.is_silenced() {
                    let _ = self.db.clear_pending_notifications().await;
                    return false;
                }
                self.wake_notify.notify_one();
                true
            }
            Err(e) => {
                if self.is_silenced() {
                    return false;
                }
                error!(error = %e, "Failed enqueueing alert into DB; falling back to direct Telegram send");
                match self.tg.send_html(&self.chat_id, html).await {
                    TelegramSendOutcome::Sent(_) => true,
                    other => {
                        error!(?other, "Fallback direct Telegram alert delivery failed");
                        false
                    }
                }
            }
        }
    }

    /// Background health watchdog evaluating RPC, WS, sync lag, DB, and queue backlog.
    pub async fn run_watchdog(
        self: Arc<Self>,
        cfg: Arc<Config>,
        http_pool: Arc<HttpRpcPool>,
        rpc_state: Arc<RpcRuntimeState>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let mut interval = tokio::time::interval(Duration::from_secs(10));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = interval.tick() => {}
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        info!("Operational health watchdog shutting down");
                        break;
                    }
                }
            }

            if self.is_silenced() {
                self.state.lock().unwrap().active_faults.clear();
                continue;
            }

            // 1. Database health
            let db_ok = match self.db.ping().await {
                Ok(()) => {
                    self.report_recovered(AlertKind::DatabaseError, "数据库连接已恢复正常")
                        .await;
                    true
                }
                Err(e) => {
                    self.report_anomaly(
                        AlertKind::DatabaseError,
                        &format!("数据库健康检查失败：{e}"),
                    )
                    .await;
                    false
                }
            };

            // 2. HTTP RPC nodes health (separate total outage from partial degradation so escalation is never suppressed)
            let healthy_http = http_pool.healthy_count();
            let total_http = http_pool.total_count();
            if healthy_http == 0 {
                self.report_anomaly(
                    AlertKind::RpcAllDown,
                    &format!("所有 HTTP RPC 节点均不可用 (0/{total_http})，正在尝试自动切换与恢复"),
                )
                .await;
            } else if total_http > 1 && healthy_http < total_http {
                self.report_recovered(
                    AlertKind::RpcAllDown,
                    &format!("部分 HTTP RPC 节点已恢复 ({healthy_http}/{total_http})"),
                )
                .await;
                self.report_anomaly(
                    AlertKind::RpcUnhealthy,
                    &format!("部分 HTTP RPC 节点异常，当前可用节点：{healthy_http}/{total_http}"),
                )
                .await;
            } else {
                self.report_recovered(
                    AlertKind::RpcAllDown,
                    &format!("所有 HTTP RPC 节点恢复健康 ({healthy_http}/{total_http})"),
                )
                .await;
                self.report_recovered(
                    AlertKind::RpcUnhealthy,
                    &format!("所有 HTTP RPC 节点恢复健康 ({healthy_http}/{total_http})"),
                )
                .await;
            }

            // 3. WebSocket disconnect duration
            let snap = rpc_state.snapshot();
            if snap.ws_enabled {
                if !snap.ws_connected && snap.ws_disconnected_secs >= cfg.ws_disconnect_alert_secs {
                    self.report_anomaly(
                        AlertKind::WsDisconnectedLong,
                        &format!(
                            "WebSocket 已持续断开 {} 秒（已启用 HTTP 补偿兜底并持续重连）",
                            snap.ws_disconnected_secs
                        ),
                    )
                    .await;
                } else if snap.ws_connected {
                    self.report_recovered(
                        AlertKind::WsDisconnectedLong,
                        &format!(
                            "WebSocket 已重新连接 ({})",
                            snap.active_ws_url.as_deref().unwrap_or("unknown")
                        ),
                    )
                    .await;
                }
            }

            // 4. Block sync lag
            if snap.latest_chain_block > 0 && snap.last_processed_block > 0 {
                if snap.block_lag >= cfg.sync_lag_alert_blocks {
                    self.report_anomaly(
                        AlertKind::SyncLag,
                        &format!(
                            "当前落后 {} 个区块（最新区块：{}，已处理：{}）",
                            snap.block_lag, snap.latest_chain_block, snap.last_processed_block
                        ),
                    )
                    .await;
                } else if snap.block_lag <= (cfg.sync_lag_alert_blocks / 3).max(5) {
                    self.report_recovered(
                        AlertKind::SyncLag,
                        &format!(
                            "区块同步已追平（当前落后 {} 个区块，最新：{}）",
                            snap.block_lag, snap.latest_chain_block
                        ),
                    )
                    .await;
                }
            }

            // 5. Notification queue backlog
            if db_ok {
                if let Ok(counts) = self.db.get_queue_counts().await {
                    if counts.pending >= cfg.queue_backlog_alert_threshold {
                        self.report_anomaly(
                            AlertKind::QueueBacklog,
                            &format!(
                                "待发送 Telegram 消息积压 {} 条（发送中 {} / 死信 {}），正在按限流规则顺序投递",
                                counts.pending, counts.sending, counts.dead_letter
                            ),
                        )
                        .await;
                    } else if counts.pending <= (cfg.queue_backlog_alert_threshold / 4).max(2) {
                        self.report_recovered(
                            AlertKind::QueueBacklog,
                            &format!(
                                "Telegram 发送队列已消化恢复（当前待发 {} 条）",
                                counts.pending
                            ),
                        )
                        .await;
                    }
                }
            }
        }
    }
}
