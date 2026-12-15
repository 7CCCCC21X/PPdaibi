use crate::config::Config;
use crate::db::Database;
use crate::enrich::EnrichmentService;
use crate::health::{diagnose_telegram_chat_id, run_active_check};
use crate::math::{
    format_decimal_with_commas, format_usd, insert_commas, normalize_decimal_string,
};
use crate::monitor::{EventProcessor, MonitorState, MAX_MANUAL_BACKFILL_BLOCKS};
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::telegram::formatter::{
    beijing_today_start_utc, build_menu_keyboard, escape_html, format_active_check_report,
    format_address_rules, format_beijing_time, format_help_message, format_period_summary,
    format_recent_transfers, format_stats_message, format_status_message,
    format_test_preview_alert, format_token_list, format_tokens_info, short_addr,
};
use crate::telegram::{
    GetUpdatesError, TelegramClient, TelegramSendOutcome, TgCallbackQuery, TgMessage,
};
use crate::types::{
    address_checksum, address_key, format_daily_report_hours, format_notify_types_csv,
    parse_address, parse_daily_report_hours, parse_notify_types, parse_token_input_address,
    AddressRule,
};
use alloy_primitives::Address;
use chrono::Utc;
use moka::future::Cache;
use rust_decimal::Decimal;
use serde_json::Value;
use std::str::FromStr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Notify, Semaphore};
use tracing::{debug, info, warn};

const POLL_TIMEOUT_SECS: u64 = 25;
const MAX_CONCURRENT_COMMANDS: usize = 4;

pub struct CommandHandler {
    cfg: Arc<Config>,
    db: Database,
    tg: Arc<TelegramClient>,
    http_pool: Arc<HttpRpcPool>,
    enrichment: Arc<EnrichmentService>,
    processor: Arc<EventProcessor>,
    monitor_state: Arc<MonitorState>,
    rpc_state: Arc<RpcRuntimeState>,
    wake_dispatcher: Arc<Notify>,
    started_at: Instant,
    unauth_reply_cache: Cache<i64, ()>,
    bot_username: RwLock<Option<String>>,
    shutdown_rx: watch::Receiver<bool>,
}

impl CommandHandler {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cfg: Arc<Config>,
        db: Database,
        tg: Arc<TelegramClient>,
        http_pool: Arc<HttpRpcPool>,
        enrichment: Arc<EnrichmentService>,
        processor: Arc<EventProcessor>,
        monitor_state: Arc<MonitorState>,
        rpc_state: Arc<RpcRuntimeState>,
        wake_dispatcher: Arc<Notify>,
        started_at: Instant,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        let unauth_reply_cache = Cache::builder()
            .max_capacity(2_048)
            .time_to_live(Duration::from_secs(60))
            .build();
        Self {
            cfg,
            db,
            tg,
            http_pool,
            enrichment,
            processor,
            monitor_state,
            rpc_state,
            wake_dispatcher,
            started_at,
            unauth_reply_cache,
            bot_username: RwLock::new(None),
            shutdown_rx,
        }
    }

    /// Explicitly configure the bot username (useful for tests and group `@Bot` filtering).
    pub fn set_bot_username(&self, username: Option<String>) {
        *self.bot_username.write().unwrap() = username.map(|u| u.trim().to_ascii_lowercase());
    }

    pub async fn run(self) {
        let mut shutdown_rx = self.shutdown_rx.clone();
        let handler = Arc::new(self);

        // Cache own bot username so group commands targeted at `@OtherBot` are ignored cleanly.
        match handler.tg.get_me().await {
            Ok(me) => {
                if let Some(uname) = me.username.as_deref().filter(|s| !s.trim().is_empty()) {
                    handler.set_bot_username(Some(uname.to_string()));
                    info!(bot_username = %uname, "Cached Telegram bot username");
                }
            }
            Err(e) => {
                warn!(error = %e, "Failed querying Telegram getMe on startup (continuing)");
            }
        }

        // Ensure no stale webhook blocks long-polling getUpdates
        if let Err(e) = handler.tg.delete_webhook().await {
            warn!(error = %e, "Failed clearing stale Telegram webhook on startup (continuing)");
        }
        if let Err(e) = handler.tg.set_my_commands().await {
            warn!(error = %e, "Failed registering bot command menu with Telegram (continuing)");
        }

        let mut offset = handler.db.get_telegram_update_offset().await.unwrap_or(0);
        let cmd_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_COMMANDS));
        let mut consecutive_poll_errors: u32 = 0;
        info!(offset, "Telegram command polling loop started");

        loop {
            if *shutdown_rx.borrow() {
                info!("Telegram command handler shutting down");
                break;
            }

            let updates = tokio::select! {
                res = handler.tg.get_updates(offset, POLL_TIMEOUT_SECS) => {
                    match res {
                        Ok(u) => {
                            consecutive_poll_errors = 0;
                            u
                        }
                        Err(GetUpdatesError::Conflict(desc)) => {
                            consecutive_poll_errors = consecutive_poll_errors.saturating_add(1);
                            let backoff_secs = (2u64 << consecutive_poll_errors.min(4)).min(30);
                            warn!(
                                description = %desc,
                                backoff_secs,
                                "Telegram getUpdates 409 conflict (stale webhook or duplicate instance); clearing webhook and backing off"
                            );
                            if let Err(del_err) = handler.tg.delete_webhook().await {
                                warn!(error = %del_err, "Failed clearing webhook during 409 recovery");
                            }
                            tokio::select! {
                                _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                                _ = shutdown_rx.changed() => {
                                    if *shutdown_rx.borrow() {
                                        break;
                                    }
                                }
                            }
                            continue;
                        }
                        Err(GetUpdatesError::Other(e)) => {
                            consecutive_poll_errors = consecutive_poll_errors.saturating_add(1);
                            let backoff_secs = (2u64 << consecutive_poll_errors.saturating_sub(1).min(4)).min(30);
                            warn!(error = %e, backoff_secs, "Telegram getUpdates failed; retrying with backoff");
                            tokio::select! {
                                _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                                _ = shutdown_rx.changed() => {
                                    if *shutdown_rx.borrow() {
                                        break;
                                    }
                                }
                            }
                            continue;
                        }
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    continue;
                }
            };

            for upd in updates {
                let next_offset = upd.update_id + 1;
                if next_offset > offset {
                    offset = next_offset;
                    if let Err(e) = handler.db.set_telegram_update_offset(offset).await {
                        warn!(error = %e, "Failed persisting telegram_update_offset");
                    }
                }

                if let Some(msg) = upd.message {
                    let h = Arc::clone(&handler);
                    let sem = Arc::clone(&cmd_semaphore);
                    tokio::spawn(async move {
                        let Ok(_permit) = sem.acquire_owned().await else {
                            return;
                        };
                        h.handle_message(msg).await;
                    });
                }
                if let Some(cb) = upd.callback_query {
                    let h = Arc::clone(&handler);
                    let sem = Arc::clone(&cmd_semaphore);
                    tokio::spawn(async move {
                        let Ok(_permit) = sem.acquire_owned().await else {
                            return;
                        };
                        h.handle_callback_query(cb).await;
                    });
                }
            }
        }
    }

    async fn send_reply(&self, chat_id: &str, html: &str, markup: Option<Value>) {
        match self.tg.send_html_with_markup(chat_id, html, markup).await {
            TelegramSendOutcome::Sent(_) => {}
            TelegramSendOutcome::RateLimited {
                retry_after_secs,
                description,
            } => {
                warn!(
                    chat_id,
                    retry_after_secs,
                    description = %description,
                    "Telegram command reply hit rate limit"
                );
            }
            TelegramSendOutcome::PermanentError(e)
            | TelegramSendOutcome::RetryableError(e)
            | TelegramSendOutcome::AmbiguousTransportError(e) => {
                warn!(chat_id, error = %e, "Failed delivering Telegram command reply");
            }
        }
    }

    /// Process a single Telegram message (exposed for integration testing as well).
    pub async fn handle_message(&self, msg: TgMessage) {
        let Some(text) = msg.text.as_deref() else {
            return;
        };
        let trimmed = text.trim();
        if !trimmed.starts_with('/') {
            return;
        }

        let mut parts = trimmed.split_whitespace();
        let raw_cmd = parts.next().unwrap_or("");
        // Parse `/command@BotUsername` BEFORE authorization so commands explicitly addressed
        // to another bot in a shared group are silently ignored instead of spamming warnings.
        let mut cmd_split = raw_cmd.splitn(2, '@');
        let cmd = cmd_split.next().unwrap_or(raw_cmd).to_ascii_lowercase();
        if let Some(target_bot) = cmd_split.next().filter(|s| !s.is_empty()) {
            if let Some(my_bot) = self.bot_username.read().unwrap().as_deref() {
                if !target_bot.eq_ignore_ascii_case(my_bot) {
                    debug!(
                        target_bot,
                        my_bot, "Ignoring group command addressed to another bot"
                    );
                    return;
                }
            }
        }

        let Some(user) = &msg.from else {
            return;
        };

        let chat_id_str = msg.chat.id.to_string();

        // Enforce strict Telegram User ID admin whitelist on ALL commands
        if !self.cfg.telegram_admin_ids.contains(&user.id) {
            warn!(
                user_id = user.id,
                username = ?user.username,
                chat_id = msg.chat.id,
                text = trimmed,
                "Blocked unauthorized Telegram command"
            );
            if self.unauth_reply_cache.get(&user.id).await.is_none() {
                self.unauth_reply_cache.insert(user.id, ()).await;
                self.send_reply(
                    &chat_id_str,
                    "⛔ <b>无权限操作</b>\n当前账号不在管理员白名单内，无法执行管理指令。",
                    None,
                )
                .await;
            }
            return;
        }

        let args: Vec<&str> = parts.collect();
        debug!(user_id = user.id, cmd = %cmd, ?args, "Executing authorized admin command");

        match cmd.as_str() {
            "/start" | "/menu" => {
                let reply = self.cmd_start(&chat_id_str).await;
                let kb = build_menu_keyboard(self.monitor_state.is_paused());
                self.send_reply(&chat_id_str, &reply, Some(kb)).await;
            }
            "/chatid" => {
                let reply = self.cmd_chatid(&chat_id_str);
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/check" => {
                let reply = self.cmd_check().await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/test" => {
                let reply = self.cmd_test().await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/status" => {
                let reply = self.cmd_status().await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/stop" | "/pause" | "/off" => {
                let reply = self.cmd_stop_monitoring().await;
                let kb = build_menu_keyboard(self.monitor_state.is_paused());
                self.send_reply(&chat_id_str, &reply, Some(kb)).await;
            }
            "/resume" | "/on" => {
                let reply = self.cmd_resume().await;
                let kb = build_menu_keyboard(self.monitor_state.is_paused());
                self.send_reply(&chat_id_str, &reply, Some(kb)).await;
            }
            "/stats" => {
                let reply = self.cmd_stats().await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/summary" => {
                let reply = self.cmd_summary(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/recent" => {
                let reply = self.cmd_recent().await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/token" => {
                let reply = self.cmd_token().await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/min" => {
                let reply = self.cmd_min(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/whale" => {
                let reply = self.cmd_whale(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/types" => {
                let reply = self.cmd_types(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/report" => {
                let reply = self.cmd_report(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/labels" => {
                let reply = self.cmd_labels();
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/label" => {
                let reply = self.cmd_label(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/unlabel" => {
                let reply = self.cmd_unlabel(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/watch" => {
                let reply = self.cmd_watch(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/unwatch" => {
                let reply = self.cmd_unwatch(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/ignore" => {
                let reply = self.cmd_ignore(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/unignore" => {
                let reply = self.cmd_unignore(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/backfill" => {
                let reply = self.cmd_backfill(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/switch" | "/use" | "/settoken" | "/monitor" => {
                let reply = self.cmd_switch(&args, user.id).await;
                let kb = build_menu_keyboard(self.monitor_state.is_paused());
                self.send_reply(&chat_id_str, &reply, Some(kb)).await;
            }
            "/add" => {
                let reply = self.cmd_add(&args, user.id).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/remove" => {
                let reply = self.cmd_remove(&args).await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/list" => {
                let reply = self.cmd_list().await;
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            "/help" => {
                let reply = format_help_message();
                self.send_reply(&chat_id_str, &reply, None).await;
            }
            _ => {
                self.send_reply(
                    &chat_id_str,
                    "❓ 未知指令，请发送 /menu 打开菜单或 /help 查看全部可用命令。",
                    None,
                )
                .await;
            }
        }
    }

    /// Process inline menu button callback queries with strict admin whitelist enforcement.
    pub async fn handle_callback_query(&self, cb: TgCallbackQuery) {
        if !self.cfg.telegram_admin_ids.contains(&cb.from.id) {
            warn!(
                user_id = cb.from.id,
                username = ?cb.from.username,
                data = ?cb.data,
                "Blocked unauthorized Telegram callback query"
            );
            let _ = self
                .tg
                .answer_callback_query(&cb.id, Some("⛔ 无权限执行管理操作"), true)
                .await;
            return;
        }

        let _ = self.tg.answer_callback_query(&cb.id, None, false).await;

        let Some(chat_id) = cb.message.as_ref().map(|m| m.chat.id.to_string()) else {
            return;
        };
        let data = cb.data.as_deref().unwrap_or("");
        debug!(
            user_id = cb.from.id,
            data, "Executing authorized inline menu action"
        );

        let reply = match data {
            "cmd:check" => self.cmd_check().await,
            "cmd:status" => self.cmd_status().await,
            "cmd:test" => self.cmd_test().await,
            "cmd:stats" => self.cmd_stats().await,
            "cmd:summary" => self.cmd_summary(&["24h"]).await,
            "cmd:labels" => self.cmd_labels(),
            "cmd:recent" => self.cmd_recent().await,
            "cmd:token" => self.cmd_token().await,
            "cmd:list" => self.cmd_list().await,
            "cmd:stop" | "cmd:pause" => self.cmd_stop_monitoring().await,
            "cmd:resume" => self.cmd_resume().await,
            "cmd:min0" => self.cmd_min(&["0"]).await,
            "cmd:help" => format_help_message(),
            _ => return,
        };

        let kb = if matches!(data, "cmd:stop" | "cmd:pause" | "cmd:resume") {
            Some(build_menu_keyboard(self.monitor_state.is_paused()))
        } else {
            None
        };
        self.send_reply(&chat_id, &reply, kb).await;
    }

    async fn cmd_check(&self) -> String {
        let report = run_active_check(
            &self.db,
            &self.http_pool,
            &self.rpc_state,
            &self.monitor_state,
            &self.tg,
            &self.cfg.telegram_chat_id,
            self.started_at,
        )
        .await;
        format_active_check_report(&report)
    }

    fn cmd_chatid(&self, current_chat_id: &str) -> String {
        let match_note = if current_chat_id == self.cfg.telegram_chat_id {
            "✅ 当前会话与推送目标 TELEGRAM_CHAT_ID 一致"
        } else {
            "ℹ️ 当前会话与推送目标 TELEGRAM_CHAT_ID 不同（如需改发到此处，请复制上方 ID 到 Railway Variables）"
        };
        let whale_line = match &self.cfg.whale_chat_id {
            Some(cid) => format!(
                "\n大额通道 WHALE_CHAT_ID：<code>{}</code>",
                escape_html(cid)
            ),
            None => String::new(),
        };
        format!(
            "🆔 <b>Telegram Chat ID 信息</b>\n\n\
             当前会话 Chat ID：<code>{}</code>\n\
             配置推送目标 TELEGRAM_CHAT_ID：<code>{}</code>{whale_line}\n\n\
             {match_note}\n\n\
             <i>填写规则：除公开频道可填 <code>@频道用户名</code> 外，其余全部为纯数字——个人私聊为正整数（<b>无负号</b>），超级群/私有频道为 <code>-100</code> 开头的负数（需先将机器人拉入群或设为频道管理员）。</i>",
            escape_html(current_chat_id),
            escape_html(&self.cfg.telegram_chat_id),
        )
    }

    async fn cmd_start(&self, current_chat_id: &str) -> String {
        let tokens = self.monitor_state.active_tokens();
        let paused = self.monitor_state.is_paused();
        let min_amount = self.monitor_state.effective_min_display();
        let snap = self.rpc_state.snapshot();
        format!(
            "🤖 <b>BSC 链代币转账实时监控机器人</b>\n\n\
             状态：{}\n\
             监控代币：{} 个\n\
             最低提醒数量：{}\n\
             最新区块：{}\n\
             已处理区块：{}\n\
             当前会话 ID：<code>{}</code>\n\
             通知目标 ID：<code>{}</code>\n\n\
             点击下方快捷菜单按钮，或使用输入框左侧 <b>☰ 菜单</b> 快捷调用指令。",
            if paused {
                "🛑 已停止监控"
            } else {
                "🟢 监控运行中"
            },
            tokens.len(),
            escape_html(&min_amount),
            insert_commas(&snap.latest_chain_block.to_string()),
            insert_commas(&snap.last_processed_block.to_string()),
            escape_html(current_chat_id),
            escape_html(&self.cfg.telegram_chat_id),
        )
    }

    /// Run live end-to-end diagnostics (DB, BSC HTTP RPC, WebSocket, ERC-20 metadata read)
    /// and send a clearly labeled simulated transfer preview to `TELEGRAM_CHAT_ID`.
    async fn cmd_test(&self) -> String {
        let started = Instant::now();

        // 1. Database ping
        let db_line = match self.db.ping().await {
            Ok(()) => format!("✅ 正常 ({})", self.db.backend_name()),
            Err(e) => format!("❌ 异常：{}", escape_html(&e.to_string())),
        };

        // 2. BSC HTTP RPC chain_id & latest block
        let rpc_started = Instant::now();
        let (rpc_line, latest_block, rpc_ms) = match self.http_pool.verify_bsc_chain_id().await {
            Ok(cid) => match self.http_pool.get_block_number().await {
                Ok(bn) => {
                    let ms = rpc_started.elapsed().as_millis() as u64;
                    self.rpc_state.update_latest_chain_block(bn);
                    (
                        format!(
                            "✅ 正常 (Chain ID: {cid}, 区块 {}, 延迟 {ms} ms, 可用节点 {}/{})",
                            insert_commas(&bn.to_string()),
                            self.http_pool.healthy_count(),
                            self.http_pool.total_count()
                        ),
                        bn,
                        ms,
                    )
                }
                Err(e) => (
                    format!("❌ 读取最新区块失败：{}", escape_html(&e.to_string())),
                    self.rpc_state.latest_chain_block(),
                    rpc_started.elapsed().as_millis() as u64,
                ),
            },
            Err(e) => (
                format!("❌ 节点校验失败：{}", escape_html(&e.to_string())),
                self.rpc_state.latest_chain_block(),
                rpc_started.elapsed().as_millis() as u64,
            ),
        };

        // 3. WebSocket live status
        let snap = self.rpc_state.snapshot();
        let ws_line = if !snap.ws_enabled {
            "ℹ️ 未配置 WS（HTTP 轮询兜底模式）".to_string()
        } else if snap.ws_connected {
            format!(
                "✅ 已连接 ({})",
                escape_html(snap.active_ws_url.as_deref().unwrap_or("unknown"))
            )
        } else {
            format!(
                "⚠️ 当前未连接（已断开 {}s，正在自动重连并由 HTTP 补查兜底）",
                snap.ws_disconnected_secs
            )
        };

        // 4. Target ERC-20 live contract read check
        let active_tokens = self.monitor_state.active_tokens();
        let first_token = active_tokens.first();
        let token_line = match first_token.and_then(|t| t.parsed_address().ok()) {
            Some(addr) => match self.http_pool.fetch_token_metadata(addr, None).await {
                Ok(meta) => format!(
                    "✅ 正常 ({} / {}, decimals={})",
                    escape_html(&meta.symbol),
                    escape_html(&meta.name),
                    meta.decimals
                ),
                Err(e) => format!("❌ 链上读取失败：{}", escape_html(&e.to_string())),
            },
            None => "⚠️ 当前无启用的监控代币，请使用 /add 添加".to_string(),
        };

        // 5. Send a clearly marked simulated transfer alert preview to TELEGRAM_CHAT_ID
        let preview_html = format_test_preview_alert(first_token, latest_block, rpc_ms);
        let push_line = match self
            .tg
            .send_html(&self.cfg.telegram_chat_id, &preview_html)
            .await
        {
            TelegramSendOutcome::Sent(msg_id) => format!(
                "✅ 推送成功 (目标 Chat: <code>{}</code>, msg_id={})",
                escape_html(&self.cfg.telegram_chat_id),
                msg_id
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".to_string())
            ),
            TelegramSendOutcome::RateLimited {
                retry_after_secs,
                description,
            } => format!(
                "⚠️ 触发限流 (Retry-After {retry_after_secs}s): {}",
                escape_html(&description)
            ),
            TelegramSendOutcome::PermanentError(err)
            | TelegramSendOutcome::RetryableError(err)
            | TelegramSendOutcome::AmbiguousTransportError(err) => {
                let extra_hint =
                    match diagnose_telegram_chat_id(&self.cfg.telegram_chat_id, Some(&err), None) {
                        Some(hint) => format!("\n   💡 {}", escape_html(&hint)),
                        None => String::new(),
                    };
                format!(
                    "❌ 推送失败 (目标 Chat: <code>{}</code>)：{}{extra_hint}",
                    escape_html(&self.cfg.telegram_chat_id),
                    escape_html(&err)
                )
            }
        };

        let queue = self.db.get_queue_counts().await.unwrap_or_default();
        let total_ms = started.elapsed().as_millis();

        format!(
            "🧪 <b>BSC 监控系统自检报告</b>\n\n\
             数据库：{db_line}\n\
             HTTP RPC：{rpc_line}\n\
             WebSocket：{ws_line}\n\
             代币合约读取：{token_line}\n\
             模拟提醒推送：{push_line}\n\
             通知队列：待发 {} / 发送中 {} / 死信 {}\n\
             当前落后：{} 区块\n\
             总耗时：{total_ms} ms\n\
             时间：{} (UTC+8)",
            queue.pending,
            queue.sending,
            queue.dead_letter,
            snap.block_lag,
            format_beijing_time(Utc::now().timestamp()),
        )
    }

    async fn cmd_status(&self) -> String {
        let uptime_secs = self.started_at.elapsed().as_secs();
        let paused = self.monitor_state.is_paused();
        let min_amount = self.monitor_state.effective_min_display();
        let telemetry = self.rpc_state.snapshot();
        let http_nodes = self.http_pool.node_statuses();
        let db_ok = self.db.ping().await.is_ok();
        let queue_counts = self.db.get_queue_counts().await.unwrap_or_default();
        let stats = self
            .db
            .get_stats_summary(beijing_today_start_utc())
            .await
            .unwrap_or_default();
        let token_count = self.monitor_state.active_tokens().len();

        format_status_message(
            uptime_secs,
            paused,
            &min_amount,
            &telemetry,
            &http_nodes,
            queue_counts.pending,
            queue_counts.dead_letter,
            db_ok,
            self.db.backend_name(),
            token_count,
            stats.last_event_at,
        )
    }

    /// One-click thorough stop: persist stopped state, unsubscribe WS Transfer logs,
    /// silence processor/reconciler/dispatcher/alerts/digest, and purge pending outbox queue.
    async fn cmd_stop_monitoring(&self) -> String {
        if let Err(e) = self.db.set_paused(true).await {
            return format!(
                "❌ 停止监控失败（数据库错误）：{}",
                escape_html(&e.to_string())
            );
        }
        self.monitor_state.set_paused(true);
        let cleared = self.db.clear_pending_notifications().await.unwrap_or(0);
        info!(
            cleared_pending = cleared,
            "Stopped all monitoring & notifications via Telegram command"
        );
        format!(
            "🛑 <b>已一键停止全部监控与推送</b>\n\n\
             • WebSocket 实时订阅与链上扫块已停止\n\
             • 已清空待发送队列：<b>{cleared}</b> 条（不会再补发残留消息）\n\
             • 已静音转账提醒、区块重组、系统异常告警、定时简报与重启通知\n\
             • 停止状态已持久化保存，服务重启后也不会自动恢复发消息\n\n\
             发送 /resume 或点击下方按钮可随时恢复实时监控。"
        )
    }

    async fn cmd_resume(&self) -> String {
        // Advance block cursor to the current BSC tip BEFORE resuming so we never blast
        // historical transfers that occurred while monitoring was stopped.
        let tip = match self.http_pool.get_block_number().await {
            Ok(b) => {
                self.rpc_state.update_latest_chain_block(b);
                Some(b)
            }
            Err(_) => {
                let cached = self.rpc_state.latest_chain_block();
                (cached > 0).then_some(cached)
            }
        };
        if let Some(latest) = tip {
            if self.db.advance_last_processed_block(latest).await.is_ok() {
                self.rpc_state.advance_last_processed_block(latest);
            }
        }

        if let Err(e) = self.db.set_paused(false).await {
            return format!(
                "❌ 恢复监控失败（数据库错误）：{}",
                escape_html(&e.to_string())
            );
        }
        self.monitor_state.set_paused(false);
        self.wake_dispatcher.notify_one();
        let active_cnt = self.monitor_state.active_tokens().len();
        info!(
            active_tokens = active_cnt,
            "Resumed monitoring & notifications via Telegram command"
        );
        if active_cnt == 0 {
            "▶️ <b>已恢复监控开关</b>\n\n⚠️ 当前没有启用的监控代币，请发送 <code>/add 0x合约地址</code> 添加后即可接收实时推送。".to_string()
        } else {
            format!(
                "▶️ <b>已恢复实时监控与推送</b>\n\n\
                 • 已重新订阅 <b>{active_cnt}</b> 个代币的链上转账\n\
                 • 已从当前最新区块起监听（不补发停机期间的历史刷屏）\n\
                 • 发送 /stop 可随时一键彻底停止。"
            )
        }
    }

    async fn cmd_stats(&self) -> String {
        let today_start = beijing_today_start_utc();
        match self.db.get_stats_summary(today_start).await {
            Ok(stats) => format_stats_message(&stats, self.started_at.elapsed().as_secs()),
            Err(e) => format!("❌ 获取统计信息失败：{}", escape_html(&e.to_string())),
        }
    }

    async fn cmd_recent(&self) -> String {
        match self.db.get_recent_transfers(10).await {
            Ok(records) => format_recent_transfers(&records),
            Err(e) => format!("❌ 查询最近转账失败：{}", escape_html(&e.to_string())),
        }
    }

    async fn cmd_token(&self) -> String {
        let tokens = self.monitor_state.active_tokens();
        let global_min = self.monitor_state.min_transfer_amount();
        let counts_by_token = self.db.count_events_by_token().await.unwrap_or_default();
        let mut enriched_list = Vec::with_capacity(tokens.len());
        for token in tokens {
            let price = if let Ok(addr) = token.parsed_address() {
                self.enrichment.get_market_data(addr).await.price_usd
            } else {
                None
            };
            let count = counts_by_token.get(&token.address).copied().unwrap_or(0);
            enriched_list.push((token, price, count));
        }
        format_tokens_info(&enriched_list, &global_min)
    }

    /// Resolve a user-provided token selector: supports raw `0x...` address, pasted BscScan /
    /// DexScreener / GMGN / Ave / PancakeSwap URLs, or case-insensitive Symbol of any known token.
    async fn resolve_token_address(&self, raw: &str) -> Result<Address, String> {
        let trimmed = raw.trim();
        if let Ok(addr) = parse_token_input_address(trimmed) {
            return Ok(addr);
        }
        let all_tokens = self.db.list_all_tokens().await.unwrap_or_default();
        let matches: Vec<_> = all_tokens
            .into_iter()
            .filter(|t| t.symbol.eq_ignore_ascii_case(trimmed))
            .collect();
        match matches.len() {
            1 => matches[0]
                .parsed_address()
                .map_err(|_| format!("❌ 代币记录地址无效：<code>{}</code>", escape_html(trimmed))),
            n if n > 1 => {
                let choices = matches
                    .iter()
                    .map(|t| format!("• {}：<code>{}</code>", escape_html(&t.symbol), escape_html(&t.checksum_address)))
                    .collect::<Vec<_>>()
                    .join("\n");
                Err(format!(
                    "⚠️ 匹配到 {n} 个同名代币，请直接指定完整合约地址：\n{choices}"
                ))
            }
            _ => Err(format!(
                "❌ 无效的 BSC 合约地址或未知代币简称：<code>{}</code>\n请提供 0x 开头的 42 位合约地址（也支持直接粘贴 BscScan / DexScreener / GMGN 链接）。",
                escape_html(trimmed)
            )),
        }
    }

    /// Seamless one-step token switch: validates new ERC-20 on-chain first, atomically disables
    /// old token(s) & enables the new one, optionally sets min amount filter, clears old pending
    /// queue, advances block cursor to tip, hot-reloads WS subscription, and auto-resumes if stopped.
    async fn cmd_switch(&self, args: &[&str], admin_user_id: i64) -> String {
        if args.is_empty() {
            let active = self.monitor_state.active_tokens();
            let global_min = self.monitor_state.min_transfer_amount();
            let active_lines = if active.is_empty() {
                "• 暂无启用监控的代币".to_string()
            } else {
                active
                    .iter()
                    .map(|t| {
                        let eff = t.min_transfer_amount.as_deref().unwrap_or(&global_min);
                        let min_desc = if eff == "0" {
                            "全部非零".to_string()
                        } else {
                            format!("≥ {}", format_decimal_with_commas(eff))
                        };
                        format!(
                            "• <b>{}</b> ({min_desc})：<code>{}</code>",
                            escape_html(&t.symbol),
                            escape_html(&t.checksum_address)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            let history_lines = self
                .db
                .list_all_tokens()
                .await
                .unwrap_or_default()
                .into_iter()
                .filter(|t| !t.enabled)
                .take(5)
                .map(|t| {
                    format!(
                        "• {}：<code>{}</code>",
                        escape_html(&t.symbol),
                        escape_html(&t.checksum_address)
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            let hist_block = if history_lines.is_empty() {
                String::new()
            } else {
                format!("\n\n<b>历史代币（可直接用 Symbol 切回）</b>\n{history_lines}")
            };
            return format!(
                "🔄 <b>一键无缝切换监控代币</b>\n\n\
                 <b>当前监控中</b>\n{active_lines}{hist_block}\n\n\
                 <b>用法示例</b>\n\
                 • <code>/switch 0x新合约地址</code> — 切换代币（自动停用旧币）\n\
                 • <code>/switch 0x新合约地址 1000</code> — 切换并过滤 &lt;1,000 枚的小额转账\n\
                 • <code>/switch 0x新合约地址 5万</code> — 支持 <code>k / w / 万 / m</code> 简写\n\
                 • 也可直接粘贴 BscScan / DexScreener / GMGN 链接或历史代币 Symbol。"
            );
        }

        let addr = match self.resolve_token_address(args[0]).await {
            Ok(a) => a,
            Err(msg) => return msg,
        };

        let mut explicit_zero = false;
        let explicit_min: Option<Option<String>> = if args.len() >= 2 {
            let joined_min = args[1..].join("");
            match normalize_decimal_string(&joined_min) {
                Ok(norm) if norm == "0" => {
                    explicit_zero = true;
                    Some(None)
                }
                Ok(norm) => Some(Some(norm)),
                Err(e) => {
                    return format!(
                        "❌ 最低过滤数量格式无效：{}\n示例：<code>/switch 0x合约地址 1000</code>、<code>/switch 0x合约地址 5万</code> 或 <code>/switch 0x合约地址 0</code>",
                        escape_html(&e.to_string())
                    );
                }
            }
        } else {
            None
        };

        // 1. Validate new ERC-20 metadata AND fetch current BSC tip BEFORE modifying DB or queue
        let token = match self
            .http_pool
            .fetch_token_metadata(addr, Some(admin_user_id))
            .await
        {
            Ok(t) => t,
            Err(e) => {
                return format!(
                    "❌ 读取链上 ERC-20 代币信息失败：{}\n当前原有监控未被改动，请确认地址为有效 BSC ERC-20 合约。",
                    escape_html(&e.to_string())
                );
            }
        };
        let tip = match self.http_pool.get_block_number().await {
            Ok(b) => {
                self.rpc_state.update_latest_chain_block(b);
                Some(b)
            }
            Err(_) => {
                let cached = self.rpc_state.latest_chain_block();
                (cached > 0).then_some(cached)
            }
        };

        let was_paused = self.monitor_state.is_paused();
        let prev_active = self.monitor_state.active_addresses();
        let already_sole_active = prev_active.len() == 1 && prev_active[0] == addr;

        // 2. Atomically switch active token in DB
        let min_override_ref = explicit_min.as_ref().map(|opt| opt.as_deref());
        let replaced = match self
            .db
            .switch_to_single_token(&token, min_override_ref)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                return format!(
                    "❌ 切换代币失败（数据库错误）：{}",
                    escape_html(&e.to_string())
                );
            }
        };

        // If user explicitly passed `0` when switching in single-token mode, also reset global
        // threshold to `"0"` so a stale non-zero global threshold doesn't silently block the new token.
        if explicit_zero
            && self.monitor_state.min_transfer_amount() != "0"
            && self.db.set_min_transfer_amount("0").await.is_ok()
        {
            self.monitor_state.set_min_transfer_amount("0".to_string());
        }

        let stored_token = self
            .db
            .get_token(&token.address)
            .await
            .ok()
            .flatten()
            .unwrap_or(token);

        // 3. Advance block cursor monotonically BEFORE exposing the new token to reconciler
        if let Some(latest) = tip {
            if self.db.advance_last_processed_block(latest).await.is_ok() {
                self.rpc_state.advance_last_processed_block(latest);
            }
        }

        // 4. Atomically hot-swap in-memory token registry & WS subscription BEFORE purging pending queue
        self.monitor_state
            .replace_all_tokens(vec![stored_token.clone()]);

        // 5. Clear stale pending outbox messages from old token(s) (only when replacing or resuming)
        let cleared_pending = if !replaced.is_empty() || was_paused {
            self.db.clear_pending_notifications().await.unwrap_or(0)
        } else {
            0
        };

        // 6. Auto-resume if monitoring was previously stopped via /stop
        let mut auto_resumed = false;
        if self.monitor_state.is_paused() && self.db.set_paused(false).await.is_ok() {
            self.monitor_state.set_paused(false);
            self.wake_dispatcher.notify_one();
            auto_resumed = true;
        }

        // 7. Warm price & DEX pool cache in background
        let price_svc = Arc::clone(self.enrichment.price_service());
        tokio::spawn(async move {
            let _ = price_svc.refresh_token(addr).await;
        });

        let global_min = self.monitor_state.min_transfer_amount();
        let min_line = match stored_token.min_transfer_amount.as_deref() {
            Some(m) => format!(
                "≥ <b>{} {}</b>（低于此数量的小额转账已过滤）",
                escape_html(&format_decimal_with_commas(m)),
                escape_html(&stored_token.symbol)
            ),
            None if global_min == "0" => {
                "<b>全部非零转账</b>（发送 <code>/min 1000</code> 或 <code>/min 5万</code> 可过滤小额）"
                    .to_string()
            }
            None => format!(
                "≥ <b>{} {}</b>（跟随全局阈值）",
                escape_html(&format_decimal_with_commas(&global_min)),
                escape_html(&stored_token.symbol)
            ),
        };

        let title = if already_sole_active {
            "✅ <b>该代币已在监控中，配置已更新</b>"
        } else {
            "🔄 <b>已无缝切换监控代币</b>"
        };

        let replaced_line = if already_sole_active {
            "• 监控目标未变，无需重启 WebSocket 订阅".to_string()
        } else if replaced.is_empty() {
            "• 此前无其他启用代币".to_string()
        } else {
            let names = replaced
                .iter()
                .map(|t| format!("{} ({})", t.symbol, short_addr(&t.checksum_address)))
                .collect::<Vec<_>>()
                .join("、");
            format!("• 已自动停用旧监控：{}", escape_html(&names))
        };

        let mut extra_notes = String::new();
        if cleared_pending > 0 {
            extra_notes.push_str(&format!(
                "\n• 已清空旧待发队列：<b>{cleared_pending}</b> 条"
            ));
        }
        if auto_resumed {
            extra_notes.push_str("\n• 已自动恢复实时监控与推送");
        }

        info!(
            symbol = %stored_token.symbol,
            address = %stored_token.checksum_address,
            replaced = replaced.len(),
            already_sole_active,
            cleared_pending,
            auto_resumed,
            "Seamlessly switched monitored token via Telegram /switch"
        );

        format!(
            "{title}\n\n\
             代币名称：{}\n\
             Symbol：<b>{}</b>（Decimals: {}）\n\
             合约地址：<code>{}</code>\n\
             小额过滤：{min_line}\n\
             {replaced_line}{extra_notes}\n\
             直达：<a href=\"https://bscscan.com/token/{}\">BscScan</a> · <a href=\"https://dexscreener.com/bsc/{}\">DexScreener</a> · <a href=\"https://gmgn.ai/bsc/token/{}\">GMGN</a> · <a href=\"https://ave.ai/token/{}-bsc\">Ave.ai</a>\n\n\
             发送 <code>/min 数量</code> 可随时调整过滤门槛。",
            escape_html(&stored_token.name),
            escape_html(&stored_token.symbol),
            stored_token.decimals,
            escape_html(&stored_token.checksum_address),
            escape_html(&stored_token.checksum_address),
            escape_html(&stored_token.checksum_address),
            escape_html(&stored_token.checksum_address),
            escape_html(&stored_token.checksum_address),
        )
    }

    async fn cmd_min(&self, args: &[&str]) -> String {
        if args.is_empty() {
            let cur = self.monitor_state.min_transfer_amount();
            let cur_disp = if cur == "0" {
                "0（全部非零转账）".to_string()
            } else {
                format!("≥ {} 枚", format_decimal_with_commas(&cur))
            };
            let active = self.monitor_state.active_tokens();
            let token_lines = if active.is_empty() {
                String::new()
            } else {
                let rows = active
                    .iter()
                    .map(|t| {
                        let eff = match t.min_transfer_amount.as_deref() {
                            Some(v) => format!(
                                "≥ {} {}（单独设置）",
                                format_decimal_with_commas(v),
                                t.symbol
                            ),
                            None if cur == "0" => "全部非零（跟随全局）".to_string(),
                            None => format!(
                                "≥ {} {}（跟随全局）",
                                format_decimal_with_commas(&cur),
                                t.symbol
                            ),
                        };
                        format!("• <b>{}</b>：{}", escape_html(&t.symbol), escape_html(&eff))
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                format!("\n\n<b>当前代币生效阈值</b>\n{rows}")
            };
            return format!(
                "💰 <b>小额转账过滤阈值</b>\n\n\
                 全局最低提醒数量：<b>{}</b>{token_lines}\n\n\
                 <b>用法（支持 k / w / 万 / m 简写）</b>\n\
                 • <code>/min 1000</code> 或 <code>/min 5万</code> — 设置过滤小额门槛\n\
                 • <code>/min 0</code> — 关闭过滤，恢复全部非零金额提醒\n\
                 • <code>/min 代币Symbol或合约 2000</code> — 为指定代币单独设阈值\n\
                 • <code>/min all 1000</code> — 清除单独覆盖并统一应用到全部代币",
                escape_html(&cur_disp)
            );
        }

        // Handle `/min 5 万` (spaced unit shorthand) as a single global amount rather than a token selector
        let joined_all = args.join("");
        let is_global_amount = args.len() == 1
            || (args.len() == 2
                && !args[0].eq_ignore_ascii_case("all")
                && args[0] != "全部"
                && normalize_decimal_string(&joined_all).is_ok());

        if is_global_amount {
            let normalized = match normalize_decimal_string(&joined_all) {
                Ok(n) => n,
                Err(e) => {
                    return format!(
                        "❌ 数量格式无效：{}\n示例：<code>/min 1000</code>、<code>/min 5万</code>、<code>/min 10k</code> 或 <code>/min 0</code>",
                        escape_html(&e.to_string())
                    );
                }
            };
            if let Err(e) = self.db.set_min_transfer_amount(&normalized).await {
                return format!("❌ 保存配置失败：{}", escape_html(&e.to_string()));
            }
            self.monitor_state
                .set_min_transfer_amount(normalized.clone());

            let active = self.monitor_state.active_tokens();
            let custom_tokens: Vec<_> = active
                .iter()
                .filter(|t| t.min_transfer_amount.is_some())
                .collect();

            // In single-token mode, clear that single token's separate override so `/min <amount>`
            // always takes effect immediately without surprising the user.
            let mut synced_single: Option<String> = None;
            if active.len() == 1 && custom_tokens.len() == 1 {
                let single = custom_tokens[0];
                if self
                    .db
                    .set_token_min_amount(&single.address, None)
                    .await
                    .is_ok()
                {
                    if let Ok(Some(updated)) = self.db.get_token(&single.address).await {
                        self.monitor_state.upsert_token(updated);
                        synced_single = Some(single.symbol.clone());
                    }
                }
            }

            let disp = format_decimal_with_commas(&normalized);
            let mut reply = if normalized == "0" {
                "✅ 已恢复<b>全部金额提醒</b>（最低提醒数量：0，不再过滤小额转账）。".to_string()
            } else {
                format!(
                    "✅ 已更新最低提醒数量为：<b>{} 枚</b>（低于此数量的小额转账将自动过滤不推送）。",
                    escape_html(&disp)
                )
            };

            if let Some(sym) = synced_single {
                reply.push_str(&format!(
                    "\n• 已同步生效到当前监控代币 <b>{}</b>。",
                    escape_html(&sym)
                ));
            } else if active.len() > 1 && !custom_tokens.is_empty() {
                let list = custom_tokens
                    .iter()
                    .map(|t| {
                        format!(
                            "{} ({})",
                            t.symbol,
                            format_decimal_with_commas(
                                t.min_transfer_amount.as_deref().unwrap_or("0")
                            )
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("、");
                reply.push_str(&format!(
                    "\n\n⚠️ 注意：以下代币仍使用单独阈值：{}。\n如需统一覆盖全部代币，请发送 <code>/min all {}</code>。",
                    escape_html(&list),
                    escape_html(&normalized)
                ));
            }
            reply
        } else {
            let joined_rhs = args[1..].join("");
            // `/min all <amount>` -> set global AND clear all per-token overrides
            if args[0].eq_ignore_ascii_case("all") || args[0] == "全部" {
                let normalized = match normalize_decimal_string(&joined_rhs) {
                    Ok(n) => n,
                    Err(e) => return format!("❌ 数量格式无效：{}", escape_html(&e.to_string())),
                };
                if let Err(e) = self.db.set_min_transfer_amount(&normalized).await {
                    return format!("❌ 保存配置失败：{}", escape_html(&e.to_string()));
                }
                let cleared = self.db.clear_all_token_min_overrides().await.unwrap_or(0);
                self.monitor_state
                    .set_min_transfer_amount(normalized.clone());
                self.monitor_state.clear_all_token_min_overrides();
                let disp = format_decimal_with_commas(&normalized);
                return if normalized == "0" {
                    format!(
                        "✅ 已对<b>全部监控代币</b>恢复全金额提醒（已清除 {cleared} 个单独阈值覆盖）。"
                    )
                } else {
                    format!(
                        "✅ 已将<b>全部监控代币</b>的最低提醒数量统一设为：<b>{} 枚</b>（已清除 {cleared} 个单独阈值覆盖）。",
                        escape_html(&disp)
                    )
                };
            }

            // Per-token override: `/min <Symbol|contract_address|URL> <amount>`
            let addr = match self.resolve_token_address(args[0]).await {
                Ok(a) => a,
                Err(msg) => return msg,
            };
            let normalized = match normalize_decimal_string(&joined_rhs) {
                Ok(n) => n,
                Err(e) => return format!("❌ 数量格式无效：{}", escape_html(&e.to_string())),
            };
            let key = address_key(addr);
            let override_val = if normalized == "0" {
                None
            } else {
                Some(normalized.as_str())
            };
            match self.db.set_token_min_amount(&key, override_val).await {
                Ok(true) => {
                    let mut sym = short_addr(&addr.to_checksum(None));
                    if let Ok(Some(updated)) = self.db.get_token(&key).await {
                        sym = updated.symbol.clone();
                        self.monitor_state.upsert_token(updated);
                    }
                    if normalized == "0" {
                        let global = self.monitor_state.min_transfer_amount();
                        let extra = if global != "0" {
                            "（如需关闭全部过滤，请发送 <code>/min all 0</code>）"
                        } else {
                            ""
                        };
                        format!(
                            "✅ 已清除代币 <b>{}</b> 的单独阈值，当前跟随全局阈值：<b>{}</b>。{extra}",
                            escape_html(&sym),
                            escape_html(&format_decimal_with_commas(&global))
                        )
                    } else {
                        format!(
                            "✅ 已更新代币 <b>{}</b> (<code>{}</code>) 的最低过滤数量为：<b>{} {}</b>（低于此数量的小额转账将不推送）。",
                            escape_html(&sym),
                            escape_html(&addr.to_checksum(None)),
                            escape_html(&format_decimal_with_commas(&normalized)),
                            escape_html(&sym)
                        )
                    }
                }
                Ok(false) => "❌ 未找到该监控代币，请先使用 /switch 或 /add 添加。".to_string(),
                Err(e) => format!("❌ 更新失败：{}", escape_html(&e.to_string())),
            }
        }
    }

    async fn cmd_add(&self, args: &[&str], admin_user_id: i64) -> String {
        let Some(raw_addr) = args.first() else {
            return "❌ 请提供代币合约地址（支持同时设置过滤小额阈值）。\n示例：\n• <code>/add 0x8888cef3923385c7f90ade66d09f41fb16668888</code>\n• <code>/add 0x8888cef3923385c7f90ade66d09f41fb16668888 1000</code>\n• 如需替换当前代币请用 <code>/switch 0x新合约地址 [最低数量]</code>".to_string();
        };

        let addr = match parse_token_input_address(raw_addr) {
            Ok(a) => a,
            Err(_) => {
                return format!(
                    "❌ 无效的 BSC 合约地址：<code>{}</code>",
                    escape_html(raw_addr)
                );
            }
        };

        let explicit_min: Option<Option<String>> = if args.len() >= 2 {
            let joined_min = args[1..].join("");
            match normalize_decimal_string(&joined_min) {
                Ok(norm) if norm == "0" => Some(None),
                Ok(norm) => Some(Some(norm)),
                Err(e) => {
                    return format!(
                        "❌ 最低数量格式无效：{}\n示例：<code>/add 0x合约地址 1000</code> 或 <code>/add 0x合约地址 5万</code>",
                        escape_html(&e.to_string())
                    );
                }
            }
        } else {
            None
        };

        let token = match self
            .http_pool
            .fetch_token_metadata(addr, Some(admin_user_id))
            .await
        {
            Ok(t) => t,
            Err(e) => {
                return format!(
                    "❌ 读取链上 ERC-20 代币信息失败：{}\n请确认该地址为 BSC 链有效 ERC-20 代币合约。",
                    escape_html(&e.to_string())
                );
            }
        };

        if let Err(e) = self.db.upsert_token(&token).await {
            return format!("❌ 保存代币到数据库失败：{}", escape_html(&e.to_string()));
        }

        if let Some(opt_min) = explicit_min {
            let _ = self
                .db
                .set_token_min_amount(&token.address, opt_min.as_deref())
                .await;
        }

        // Re-read persisted row so re-enabling an existing token preserves its per-token min_transfer_amount.
        let stored_token = self
            .db
            .get_token(&token.address)
            .await
            .ok()
            .flatten()
            .unwrap_or(token);

        // Update live registry & trigger immediate WebSocket resubscription
        self.monitor_state.upsert_token(stored_token.clone());

        // Warm price & DEX pool cache in background
        let price_svc = Arc::clone(self.enrichment.price_service());
        tokio::spawn(async move {
            let _ = price_svc.refresh_token(addr).await;
        });

        let global_min = self.monitor_state.min_transfer_amount();
        let min_line = match stored_token.min_transfer_amount.as_deref() {
            Some(m) => format!(
                "≥ {} {}（单独过滤小额）",
                format_decimal_with_commas(m),
                stored_token.symbol
            ),
            None if global_min == "0" => "全部非零（跟随全局）".to_string(),
            None => format!(
                "≥ {} {}（跟随全局）",
                format_decimal_with_commas(&global_min),
                stored_token.symbol
            ),
        };
        let pause_tip = if self.monitor_state.is_paused() {
            "\n\n⚠️ 当前处于已停止状态，发送 /resume 后开始推送。"
        } else {
            "\n\nWebSocket 实时订阅已自动热更新生效。"
        };

        format!(
            "✅ <b>已添加并启用监控代币</b>\n\n\
             代币名称：{}\n\
             Symbol：<b>{}</b>\n\
             Decimals：{}\n\
             小额过滤：{}\n\
             合约地址：<code>{}</code>\n\
             直达：<a href=\"https://bscscan.com/token/{}\">BscScan</a> · <a href=\"https://dexscreener.com/bsc/{}\">DexScreener</a> · <a href=\"https://gmgn.ai/bsc/token/{}\">GMGN</a>{pause_tip}",
            escape_html(&stored_token.name),
            escape_html(&stored_token.symbol),
            stored_token.decimals,
            escape_html(&min_line),
            escape_html(&stored_token.checksum_address),
            escape_html(&stored_token.checksum_address),
            escape_html(&stored_token.checksum_address),
            escape_html(&stored_token.checksum_address),
        )
    }

    async fn cmd_remove(&self, args: &[&str]) -> String {
        let Some(raw_addr) = args.first() else {
            return "❌ 请提供要停用的代币合约地址或 Symbol。\n示例：<code>/remove 0x...</code> 或 <code>/remove USDT</code>".to_string();
        };

        let addr = match self.resolve_token_address(raw_addr).await {
            Ok(a) => a,
            Err(msg) => return msg,
        };

        let key = address_key(addr);
        match self.db.disable_token(&key).await {
            Ok(true) => {
                let removed = self.monitor_state.remove_token(addr);
                if self.monitor_state.active_addresses().is_empty() {
                    let _ = self.db.clear_pending_notifications().await;
                }
                let sym = removed
                    .map(|t| t.symbol)
                    .unwrap_or_else(|| "Token".to_string());
                format!(
                    "🗑 <b>已停止监控代币 {}</b>\n合约：<code>{}</code>\n\nWebSocket 实时订阅已自动更新（历史记录保留在数据库中，发送 <code>/switch {}</code> 可随时切回）。",
                    escape_html(&sym),
                    escape_html(&addr.to_checksum(None)),
                    escape_html(&sym),
                )
            }
            Ok(false) => format!(
                "ℹ️ 代币 <code>{}</code> 当前不在启用的监控列表中。",
                escape_html(&addr.to_checksum(None))
            ),
            Err(e) => format!("❌ 删除监控代币失败：{}", escape_html(&e.to_string())),
        }
    }

    async fn cmd_list(&self) -> String {
        match self.db.list_all_tokens().await {
            Ok(tokens) => format_token_list(&tokens),
            Err(e) => format!("❌ 查询代币列表失败：{}", escape_html(&e.to_string())),
        }
    }

    async fn cmd_summary(&self, args: &[&str]) -> String {
        let mut hours: u32 = 24;
        let mut token_filter: Option<(String, String)> = None;

        let all_tokens = self.db.list_all_tokens().await.unwrap_or_default();

        for arg in args {
            let trimmed = arg.trim();
            let low = trimmed.to_ascii_lowercase();
            let digits = low.trim_end_matches('h');
            if let Ok(v) = digits.parse::<u32>() {
                if (1..=168).contains(&v) {
                    hours = v;
                    continue;
                }
                return "❌ 时间范围无效，应为 1～168 小时。\n用法：<code>/summary 24h</code>、<code>/summary 1h PREDICT</code>".to_string();
            }
            if let Ok(addr) = parse_address(trimmed) {
                let key = address_key(addr);
                let sym = all_tokens
                    .iter()
                    .find(|t| t.address.eq_ignore_ascii_case(&key))
                    .map(|t| t.symbol.clone())
                    .unwrap_or_else(|| short_addr(&address_checksum(addr)));
                token_filter = Some((key, sym));
            } else if let Some(tok) = all_tokens
                .iter()
                .find(|t| t.symbol.eq_ignore_ascii_case(trimmed))
            {
                token_filter = Some((tok.address.clone(), tok.symbol.clone()));
            } else {
                return format!(
                    "❌ 无法识别参数 <code>{}</code>。\n用法：<code>/summary [1h|24h] [代币Symbol或合约地址]</code>",
                    escape_html(trimmed)
                );
            }
        }

        let labels = self.monitor_state.label_map_lowercase();
        let (tok_addr, tok_sym) = match token_filter {
            Some((a, s)) => (Some(a), Some(s)),
            None => (None, None),
        };
        match self
            .db
            .get_period_summary_for_token(hours, &labels, tok_addr.as_deref(), tok_sym)
            .await
        {
            Ok(summary) => format_period_summary(&summary, false),
            Err(e) => format!("❌ 生成资金汇总失败：{}", escape_html(&e.to_string())),
        }
    }

    async fn cmd_whale(&self, args: &[&str]) -> String {
        if args.is_empty() {
            let usd_str = self
                .monitor_state
                .whale_threshold_usd()
                .map(format_usd)
                .unwrap_or_else(|| "已关闭".to_string());
            let amt_str = self
                .monitor_state
                .whale_threshold_amount()
                .unwrap_or_else(|| "已关闭".to_string());
            let route_str = match &self.cfg.whale_chat_id {
                Some(cid) => format!("已配置独立推送通道 (<code>{}</code>)", escape_html(cid)),
                None => "与主群相同（设置 WHALE_CHAT_ID 可启用独立大额通道）".to_string(),
            };
            return format!(
                "🐋 <b>当前大额转账预警阈值</b>\n\n\
                 USD 估值阈值：<b>{}</b>\n\
                 代币数量阈值：<b>{}</b>\n\
                 大额独立通道：{route_str}\n\n\
                 用法：\n\
                 • <code>/whale 5000</code> — 设置大额 USD 阈值为 $5,000（<code>/whale 0</code> 关闭）\n\
                 • <code>/whale amount 100000</code> — 设置大额代币数量阈值（<code>/whale amount 0</code> 关闭）",
                escape_html(&usd_str),
                escape_html(&amt_str),
            );
        }

        if args[0].eq_ignore_ascii_case("amount") || args[0] == "数量" {
            let Some(raw) = args.get(1) else {
                return "❌ 请提供大额代币数量。\n示例：<code>/whale amount 100000</code> 或 <code>/whale amount 0</code>".to_string();
            };
            let trimmed = raw.trim();
            let new_val = if trimmed == "0" || trimmed.eq_ignore_ascii_case("off") {
                None
            } else {
                match normalize_decimal_string(trimmed) {
                    Ok(n) if n != "0" => Some(n),
                    Ok(_) => None,
                    Err(e) => {
                        return format!("❌ 数量格式无效：{}", escape_html(&e.to_string()));
                    }
                }
            };
            if let Err(e) = self.db.set_whale_threshold_amount(new_val.as_deref()).await {
                return format!("❌ 保存大额数量阈值失败：{}", escape_html(&e.to_string()));
            }
            self.monitor_state
                .set_whale_threshold_amount(new_val.clone());
            return match new_val {
                Some(v) => format!(
                    "✅ 已更新大额代币数量阈值为：<b>{}</b>（即时生效）。",
                    escape_html(&v)
                ),
                None => "✅ 已关闭按代币数量触发大额预警。".to_string(),
            };
        }

        let cleaned: String = args[0]
            .trim()
            .trim_start_matches('$')
            .chars()
            .filter(|&c| c != ',' && c != '_')
            .collect();
        let trimmed = cleaned.as_str();
        let new_usd = if trimmed == "0" || trimmed.eq_ignore_ascii_case("off") {
            None
        } else {
            match Decimal::from_str(trimmed) {
                Ok(d) if d > Decimal::ZERO => Some(d),
                Ok(d) if d == Decimal::ZERO => None,
                _ => {
                    return "❌ USD 金额格式无效。\n示例：<code>/whale 5000</code> 或 <code>/whale 0</code>".to_string();
                }
            }
        };
        if let Err(e) = self.db.set_whale_threshold_usd(new_usd).await {
            return format!("❌ 保存大额 USD 阈值失败：{}", escape_html(&e.to_string()));
        }
        self.monitor_state.set_whale_threshold_usd(new_usd);
        match new_usd {
            Some(d) => format!(
                "✅ 已更新大额 USD 阈值为：<b>{}</b>（即时生效）。",
                escape_html(&format_usd(d))
            ),
            None => "✅ 已关闭按 USD 估值触发大额预警。".to_string(),
        }
    }

    async fn cmd_types(&self, args: &[&str]) -> String {
        if args.is_empty() {
            let cur = self.monitor_state.notify_types();
            let csv = format_notify_types_csv(&cur);
            return format!(
                "🎛 <b>当前启用通知的交易类型</b>\n\n\
                 已启用：<code>{}</code>\n\n\
                 用法：\n\
                 • <code>/types buy,sell</code> — 仅推送买入和卖出\n\
                 • <code>/types buy,sell,transfer</code> — 推送买卖与普通转账\n\
                 • <code>/types all</code> — 恢复全部 6 种类型（buy, sell, transfer, mint, burn, unknown）\n\n\
                 <i>注：⭐ 重点盯盘钱包会自动穿透交易类型过滤。</i>",
                escape_html(&csv)
            );
        }

        let joined = args.join(",");
        let parsed = match parse_notify_types(&joined) {
            Ok(s) => s,
            Err(e) => return format!("❌ {}", escape_html(&e.to_string())),
        };
        let csv = format_notify_types_csv(&parsed);
        if let Err(e) = self.db.set_notify_types(&csv).await {
            return format!("❌ 保存类型过滤配置失败：{}", escape_html(&e.to_string()));
        }
        self.monitor_state.set_notify_types(parsed);
        format!(
            "✅ 已更新通知交易类型过滤：<code>{}</code>（即时生效）。",
            escape_html(&csv)
        )
    }

    async fn cmd_report(&self, args: &[&str]) -> String {
        if args.is_empty() {
            let hours = self.monitor_state.daily_report_hours();
            let display = if hours.is_empty() {
                "已关闭".to_string()
            } else {
                hours
                    .iter()
                    .map(|h| format!("{h:02}:00"))
                    .collect::<Vec<_>>()
                    .join("、")
            };
            return format!(
                "🗞 <b>定时 24h 资金简报（北京时间 UTC+8）</b>\n\n\
                 当前计划：<b>{}</b>\n\n\
                 用法：\n\
                 • <code>/report 09,21</code> — 每天 09:00 与 21:00 推送 24h 简报\n\
                 • <code>/report 20</code> — 每天 20:00 推送一次\n\
                 • <code>/report off</code> — 关闭定时简报",
                escape_html(&display)
            );
        }

        let joined = args.join(",");
        let hours = match parse_daily_report_hours(&joined) {
            Ok(h) => h,
            Err(e) => return format!("❌ {}", escape_html(&e.to_string())),
        };
        let csv = format_daily_report_hours(&hours);
        if let Err(e) = self.db.set_daily_report_hours(&csv).await {
            return format!("❌ 保存定时简报配置失败：{}", escape_html(&e.to_string()));
        }
        self.monitor_state.set_daily_report_hours(hours.clone());
        if hours.is_empty() {
            "✅ 已关闭定时资金简报。".to_string()
        } else {
            let pretty = hours
                .iter()
                .map(|h| format!("{h:02}:00"))
                .collect::<Vec<_>>()
                .join("、");
            format!(
                "✅ 已设置北京时间定时资金简报：<b>{}</b>（即时生效）。",
                escape_html(&pretty)
            )
        }
    }

    fn cmd_labels(&self) -> String {
        let rules = self.monitor_state.all_address_rules();
        format_address_rules(&rules)
    }

    async fn cmd_label(&self, args: &[&str]) -> String {
        if args.len() < 2 {
            return "❌ 用法：<code>/label 0x地址 备注名</code>\n示例：<code>/label 0x1234... 币安热钱包</code>".to_string();
        }
        let addr = match parse_address(args[0]) {
            Ok(a) => a,
            Err(_) => {
                return format!("❌ 无效的 BSC 地址：<code>{}</code>", escape_html(args[0]));
            }
        };
        let label = args[1..]
            .join(" ")
            .trim()
            .chars()
            .take(48)
            .collect::<String>();
        if label.is_empty() {
            return "❌ 备注名不能为空。".to_string();
        }

        let existing = self.monitor_state.get_address_rule(&addr);
        let rule = AddressRule {
            address: address_key(addr),
            checksum_address: address_checksum(addr),
            label: Some(label.clone()),
            is_watched: existing.as_ref().is_some_and(|r| r.is_watched),
            is_ignored: existing.as_ref().is_some_and(|r| r.is_ignored),
            updated_at: Utc::now().timestamp(),
        };
        if let Err(e) = self.db.upsert_address_rule(&rule).await {
            return format!("❌ 保存地址标签失败：{}", escape_html(&e.to_string()));
        }
        self.monitor_state.upsert_address_rule(rule.clone());
        format!(
            "🏷️ 已为地址添加标签：<b>[{}]</b>\n<code>{}</code>",
            escape_html(&label),
            escape_html(&rule.checksum_address)
        )
    }

    async fn cmd_unlabel(&self, args: &[&str]) -> String {
        let Some(raw) = args.first() else {
            return "❌ 用法：<code>/unlabel 0x地址</code>".to_string();
        };
        let addr = match parse_address(raw) {
            Ok(a) => a,
            Err(_) => return format!("❌ 无效的 BSC 地址：<code>{}</code>", escape_html(raw)),
        };
        let key = address_key(addr);
        let Some(mut existing) = self.monitor_state.get_address_rule(&addr) else {
            return format!(
                "ℹ️ 地址 <code>{}</code> 未配置任何标签或规则。",
                escape_html(&address_checksum(addr))
            );
        };
        existing.label = None;
        existing.updated_at = Utc::now().timestamp();
        if !existing.is_watched && !existing.is_ignored {
            if let Err(e) = self.db.delete_address_rule(&key).await {
                return format!("❌ 删除标签失败：{}", escape_html(&e.to_string()));
            }
            self.monitor_state.remove_address_rule(&addr);
        } else {
            if let Err(e) = self.db.upsert_address_rule(&existing).await {
                return format!("❌ 更新地址规则失败：{}", escape_html(&e.to_string()));
            }
            self.monitor_state.upsert_address_rule(existing);
        }
        format!(
            "✅ 已移除地址 <code>{}</code> 的备注标签。",
            escape_html(&address_checksum(addr))
        )
    }

    async fn cmd_watch(&self, args: &[&str]) -> String {
        let Some(raw) = args.first() else {
            return "❌ 用法：<code>/watch 0x地址 [可选备注名]</code>\n重点盯盘钱包将无视最低金额与类型过滤，立即触发 ⭐ 强提醒。".to_string();
        };
        let addr = match parse_address(raw) {
            Ok(a) => a,
            Err(_) => return format!("❌ 无效的 BSC 地址：<code>{}</code>", escape_html(raw)),
        };
        let existing = self.monitor_state.get_address_rule(&addr);
        let new_label = if args.len() > 1 {
            let joined = args[1..]
                .join(" ")
                .trim()
                .chars()
                .take(48)
                .collect::<String>();
            if joined.is_empty() {
                existing.and_then(|r| r.label)
            } else {
                Some(joined)
            }
        } else {
            existing.and_then(|r| r.label)
        };
        let rule = AddressRule {
            address: address_key(addr),
            checksum_address: address_checksum(addr),
            label: new_label.clone(),
            is_watched: true,
            is_ignored: false,
            updated_at: Utc::now().timestamp(),
        };
        if let Err(e) = self.db.upsert_address_rule(&rule).await {
            return format!("❌ 保存重点盯盘规则失败：{}", escape_html(&e.to_string()));
        }
        self.monitor_state.upsert_address_rule(rule.clone());
        let lbl_note = new_label
            .as_deref()
            .map(|l| format!(" 🏷️ <b>[{}]</b>", escape_html(l)))
            .unwrap_or_default();
        format!(
            "⭐ <b>已加入重点盯盘钱包</b>{lbl_note}\n<code>{}</code>\n\n该地址任意金额与类型的代币变动都将立即发送强提醒。",
            escape_html(&rule.checksum_address)
        )
    }

    async fn cmd_unwatch(&self, args: &[&str]) -> String {
        let Some(raw) = args.first() else {
            return "❌ 用法：<code>/unwatch 0x地址</code>".to_string();
        };
        let addr = match parse_address(raw) {
            Ok(a) => a,
            Err(_) => return format!("❌ 无效的 BSC 地址：<code>{}</code>", escape_html(raw)),
        };
        let key = address_key(addr);
        let Some(mut existing) = self.monitor_state.get_address_rule(&addr) else {
            return format!(
                "ℹ️ 地址 <code>{}</code> 当前不在重点盯盘列表中。",
                escape_html(&address_checksum(addr))
            );
        };
        existing.is_watched = false;
        existing.updated_at = Utc::now().timestamp();
        if existing.label.is_none() && !existing.is_ignored {
            if let Err(e) = self.db.delete_address_rule(&key).await {
                return format!("❌ 取消重点盯盘失败：{}", escape_html(&e.to_string()));
            }
            self.monitor_state.remove_address_rule(&addr);
        } else {
            if let Err(e) = self.db.upsert_address_rule(&existing).await {
                return format!("❌ 更新地址规则失败：{}", escape_html(&e.to_string()));
            }
            self.monitor_state.upsert_address_rule(existing);
        }
        format!(
            "✅ 已取消地址 <code>{}</code> 的重点盯盘。",
            escape_html(&address_checksum(addr))
        )
    }

    async fn cmd_ignore(&self, args: &[&str]) -> String {
        let Some(raw) = args.first() else {
            return "❌ 用法：<code>/ignore 0x地址 [可选备注名]</code>\n屏蔽后的地址转账仍会记录入库，但不再发送 Telegram 提醒（若对手方为重点盯盘钱包仍会提醒）。".to_string();
        };
        let addr = match parse_address(raw) {
            Ok(a) => a,
            Err(_) => return format!("❌ 无效的 BSC 地址：<code>{}</code>", escape_html(raw)),
        };
        let existing = self.monitor_state.get_address_rule(&addr);
        let new_label = if args.len() > 1 {
            let joined = args[1..]
                .join(" ")
                .trim()
                .chars()
                .take(48)
                .collect::<String>();
            if joined.is_empty() {
                existing.and_then(|r| r.label)
            } else {
                Some(joined)
            }
        } else {
            existing.and_then(|r| r.label)
        };
        let rule = AddressRule {
            address: address_key(addr),
            checksum_address: address_checksum(addr),
            label: new_label.clone(),
            is_watched: false,
            is_ignored: true,
            updated_at: Utc::now().timestamp(),
        };
        if let Err(e) = self.db.upsert_address_rule(&rule).await {
            return format!("❌ 保存屏蔽规则失败：{}", escape_html(&e.to_string()));
        }
        self.monitor_state.upsert_address_rule(rule.clone());
        let lbl_note = new_label
            .as_deref()
            .map(|l| format!(" 🏷️ <b>[{}]</b>", escape_html(l)))
            .unwrap_or_default();
        format!(
            "🚫 <b>已屏蔽该地址提醒</b>{lbl_note}\n<code>{}</code>",
            escape_html(&rule.checksum_address)
        )
    }

    async fn cmd_unignore(&self, args: &[&str]) -> String {
        let Some(raw) = args.first() else {
            return "❌ 用法：<code>/unignore 0x地址</code>".to_string();
        };
        let addr = match parse_address(raw) {
            Ok(a) => a,
            Err(_) => return format!("❌ 无效的 BSC 地址：<code>{}</code>", escape_html(raw)),
        };
        let key = address_key(addr);
        let Some(mut existing) = self.monitor_state.get_address_rule(&addr) else {
            return format!(
                "ℹ️ 地址 <code>{}</code> 当前不在屏蔽列表中。",
                escape_html(&address_checksum(addr))
            );
        };
        existing.is_ignored = false;
        existing.updated_at = Utc::now().timestamp();
        if existing.label.is_none() && !existing.is_watched {
            if let Err(e) = self.db.delete_address_rule(&key).await {
                return format!("❌ 取消屏蔽失败：{}", escape_html(&e.to_string()));
            }
            self.monitor_state.remove_address_rule(&addr);
        } else {
            if let Err(e) = self.db.upsert_address_rule(&existing).await {
                return format!("❌ 更新地址规则失败：{}", escape_html(&e.to_string()));
            }
            self.monitor_state.upsert_address_rule(existing);
        }
        format!(
            "✅ 已恢复地址 <code>{}</code> 的正常提醒。",
            escape_html(&address_checksum(addr))
        )
    }

    async fn cmd_backfill(&self, args: &[&str]) -> String {
        let mut target_tokens = Vec::new();
        let mut blocks: u64 = 500;
        let mut notify = false;

        for arg in args {
            let trimmed = arg.trim();
            if trimmed.eq_ignore_ascii_case("notify")
                || trimmed.eq_ignore_ascii_case("push")
                || trimmed == "通知"
            {
                notify = true;
            } else if let Ok(addr) = parse_address(trimmed) {
                if self.monitor_state.get_token(&addr).is_none() {
                    return format!(
                        "❌ 代币 <code>{}</code> 当前未启用监控，请先执行 /add 添加。",
                        escape_html(&address_checksum(addr))
                    );
                }
                target_tokens.push(addr);
            } else if let Ok(n) = trimmed.parse::<u64>() {
                if n == 0 || n > MAX_MANUAL_BACKFILL_BLOCKS {
                    return format!(
                        "❌ 回溯区块数需在 1 ~ {} 之间。",
                        insert_commas(&MAX_MANUAL_BACKFILL_BLOCKS.to_string())
                    );
                }
                blocks = n;
            } else {
                return "❌ 参数格式无效。\n用法：\n• <code>/backfill 500</code> — 静默回溯最近 500 块（全部代币）\n• <code>/backfill 0x代币合约 1000</code> — 回溯指定代币最近 1,000 块\n• <code>/backfill 200 notify</code> — 回溯并同时推送 Telegram 提醒".to_string();
            }
        }

        if notify && self.monitor_state.is_paused() {
            return "🛑 当前监控已停止，无法开启 <code>notify</code> 推送回溯。\n• 如只需补查入库（不发提醒），请去掉 <code>notify</code>（例如 <code>/backfill 500</code>）\n• 如需恢复推送，请先发送 /resume。".to_string();
        }

        match self
            .processor
            .backfill_blocks(&target_tokens, blocks, notify)
            .await
        {
            Ok(rep) => format!(
                "⏪ <b>历史区块回溯完成</b>\n\n\
                 回溯区间：<code>{}</code> → <code>{}</code>（共 {} 块）\n\
                 扫描日志：<b>{}</b> 条\n\
                 新增入库：<b>{}</b> 笔（已自动去重）\n\
                 推送模式：{}\n\
                 完成时间：{} (UTC+8)",
                insert_commas(&rep.from_block.to_string()),
                insert_commas(&rep.to_block.to_string()),
                insert_commas(&rep.block_count.to_string()),
                insert_commas(&rep.scanned_logs.to_string()),
                insert_commas(&rep.inserted_events.to_string()),
                if rep.notify {
                    "已推送至 Telegram"
                } else {
                    "静默入库（不刷屏，可在网页控制台和 /summary 查看）"
                },
                format_beijing_time(Utc::now().timestamp()),
            ),
            Err(e) => format!("❌ 历史区块回溯失败：{}", escape_html(&e.to_string())),
        }
    }
}
