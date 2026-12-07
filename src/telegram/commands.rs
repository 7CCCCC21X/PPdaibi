use crate::config::Config;
use crate::db::Database;
use crate::enrich::EnrichmentService;
use crate::health::run_active_check;
use crate::math::{insert_commas, normalize_decimal_string};
use crate::monitor::MonitorState;
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::telegram::formatter::{
    beijing_today_start_utc, build_menu_keyboard, escape_html, format_active_check_report,
    format_beijing_time, format_help_message, format_recent_transfers, format_stats_message,
    format_status_message, format_test_preview_alert, format_token_list, format_tokens_info,
};
use crate::telegram::{TelegramClient, TelegramSendOutcome, TgCallbackQuery, TgMessage};
use crate::types::{address_key, parse_address};
use chrono::Utc;
use moka::future::Cache;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{debug, info, warn};

const POLL_TIMEOUT_SECS: u64 = 25;

pub struct CommandHandler {
    cfg: Arc<Config>,
    db: Database,
    tg: Arc<TelegramClient>,
    http_pool: Arc<HttpRpcPool>,
    enrichment: Arc<EnrichmentService>,
    monitor_state: Arc<MonitorState>,
    rpc_state: Arc<RpcRuntimeState>,
    started_at: Instant,
    unauth_reply_cache: Cache<i64, ()>,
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
        monitor_state: Arc<MonitorState>,
        rpc_state: Arc<RpcRuntimeState>,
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
            monitor_state,
            rpc_state,
            started_at,
            unauth_reply_cache,
            shutdown_rx,
        }
    }

    pub async fn run(mut self) {
        // Ensure no stale webhook blocks long-polling getUpdates
        if let Err(e) = self.tg.delete_webhook().await {
            warn!(error = %e, "Failed clearing stale Telegram webhook on startup (continuing)");
        }
        if let Err(e) = self.tg.set_my_commands().await {
            warn!(error = %e, "Failed registering bot command menu with Telegram (continuing)");
        }

        let mut offset = self.db.get_telegram_update_offset().await.unwrap_or(0);
        info!(offset, "Telegram command polling loop started");

        loop {
            if *self.shutdown_rx.borrow() {
                info!("Telegram command handler shutting down");
                break;
            }

            let updates = tokio::select! {
                res = self.tg.get_updates(offset, POLL_TIMEOUT_SECS) => {
                    match res {
                        Ok(u) => u,
                        Err(e) => {
                            warn!(error = %e, "Telegram getUpdates failed; retrying in 3s");
                            tokio::select! {
                                _ = tokio::time::sleep(Duration::from_secs(3)) => {}
                                _ = self.shutdown_rx.changed() => {
                                    if *self.shutdown_rx.borrow() {
                                        break;
                                    }
                                }
                            }
                            continue;
                        }
                    }
                }
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        break;
                    }
                    continue;
                }
            };

            for upd in updates {
                let next_offset = upd.update_id + 1;
                if next_offset > offset {
                    offset = next_offset;
                    if let Err(e) = self.db.set_telegram_update_offset(offset).await {
                        warn!(error = %e, "Failed persisting telegram_update_offset");
                    }
                }

                if let Some(msg) = upd.message {
                    self.handle_message(msg).await;
                }
                if let Some(cb) = upd.callback_query {
                    self.handle_callback_query(cb).await;
                }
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
                let _ = self
                    .tg
                    .send_html(
                        &chat_id_str,
                        "⛔ <b>无权限操作</b>\n当前账号不在管理员白名单内，无法执行管理指令。",
                    )
                    .await;
            }
            return;
        }

        let mut parts = trimmed.split_whitespace();
        let raw_cmd = parts.next().unwrap_or("");
        // Strip optional `@BotUsername` suffix used in group chats
        let cmd = raw_cmd
            .split('@')
            .next()
            .unwrap_or(raw_cmd)
            .to_ascii_lowercase();
        let args: Vec<&str> = parts.collect();

        debug!(user_id = user.id, cmd = %cmd, ?args, "Executing authorized admin command");

        match cmd.as_str() {
            "/start" | "/menu" => {
                let reply = self.cmd_start().await;
                let kb = build_menu_keyboard(self.monitor_state.is_paused());
                let _ = self
                    .tg
                    .send_html_with_markup(&chat_id_str, &reply, Some(kb))
                    .await;
            }
            "/check" => {
                let reply = self.cmd_check().await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/test" => {
                let reply = self.cmd_test().await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/status" => {
                let reply = self.cmd_status().await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/pause" => {
                let reply = self.cmd_pause().await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/resume" => {
                let reply = self.cmd_resume().await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/stats" => {
                let reply = self.cmd_stats().await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/recent" => {
                let reply = self.cmd_recent().await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/token" => {
                let reply = self.cmd_token().await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/min" => {
                let reply = self.cmd_min(&args).await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/add" => {
                let reply = self.cmd_add(&args, user.id).await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/remove" => {
                let reply = self.cmd_remove(&args).await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/list" => {
                let reply = self.cmd_list().await;
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            "/help" => {
                let reply = format_help_message();
                let _ = self.tg.send_html(&chat_id_str, &reply).await;
            }
            _ => {
                let _ = self
                    .tg
                    .send_html(
                        &chat_id_str,
                        "❓ 未知指令，请发送 /menu 打开菜单或 /help 查看全部可用命令。",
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
            "cmd:recent" => self.cmd_recent().await,
            "cmd:token" => self.cmd_token().await,
            "cmd:list" => self.cmd_list().await,
            "cmd:pause" => self.cmd_pause().await,
            "cmd:resume" => self.cmd_resume().await,
            "cmd:min0" => self.cmd_min(&["0"]).await,
            "cmd:help" => format_help_message(),
            _ => return,
        };

        let kb = if matches!(data, "cmd:pause" | "cmd:resume") {
            Some(build_menu_keyboard(self.monitor_state.is_paused()))
        } else {
            None
        };
        let _ = self.tg.send_html_with_markup(&chat_id, &reply, kb).await;
    }

    async fn cmd_check(&self) -> String {
        let report = run_active_check(
            &self.db,
            &self.http_pool,
            &self.rpc_state,
            &self.monitor_state,
            &self.tg,
            self.started_at,
        )
        .await;
        format_active_check_report(&report)
    }

    async fn cmd_start(&self) -> String {
        let tokens = self.monitor_state.active_tokens();
        let paused = self.monitor_state.is_paused();
        let min_amount = self.monitor_state.min_transfer_amount();
        let snap = self.rpc_state.snapshot();
        format!(
            "🤖 <b>BSC 链代币转账实时监控机器人</b>\n\n\
             状态：{}\n\
             监控代币：{} 个\n\
             最低提醒数量：{}\n\
             最新区块：{}\n\
             已处理区块：{}\n\n\
             点击下方快捷菜单按钮，或使用输入框左侧 <b>☰ 菜单</b> 快捷调用指令。",
            if paused {
                "⏸ 通知已暂停"
            } else {
                "🟢 运行中"
            },
            tokens.len(),
            escape_html(&min_amount),
            insert_commas(&snap.latest_chain_block.to_string()),
            insert_commas(&snap.last_processed_block.to_string()),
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
                format!(
                    "❌ 推送失败 (目标 Chat: <code>{}</code>)：{}",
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
        let min_amount = self.monitor_state.min_transfer_amount();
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

    async fn cmd_pause(&self) -> String {
        if let Err(e) = self.db.set_paused(true).await {
            return format!("❌ 暂停失败（数据库错误）：{}", escape_html(&e.to_string()));
        }
        self.monitor_state.set_paused(true);
        "⏸ <b>已暂停转账提醒通知</b>\n\n链上同步和事件记录仍在后台正常运行，发送 /resume 可随时恢复提醒。".to_string()
    }

    async fn cmd_resume(&self) -> String {
        if let Err(e) = self.db.set_paused(false).await {
            return format!("❌ 恢复失败（数据库错误）：{}", escape_html(&e.to_string()));
        }
        self.monitor_state.set_paused(false);
        "▶️ <b>已恢复转账提醒通知</b>\n\n所有符合条件的实时转账将立即推送提醒。".to_string()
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
        let mut enriched_list = Vec::with_capacity(tokens.len());
        for token in tokens {
            let price = if let Ok(addr) = token.parsed_address() {
                self.enrichment.get_market_data(addr).await.price_usd
            } else {
                None
            };
            let count = self
                .db
                .count_events_for_token(&token.address)
                .await
                .unwrap_or(0);
            enriched_list.push((token, price, count));
        }
        format_tokens_info(&enriched_list, &global_min)
    }

    async fn cmd_min(&self, args: &[&str]) -> String {
        if args.is_empty() {
            let cur = self.monitor_state.min_transfer_amount();
            return format!(
                "⚙️ 当前全局最低提醒数量：<b>{}</b>\n\n用法：\n• <code>/min 1000</code> — 设置最低提醒数量为 1,000\n• <code>/min 0</code> — 恢复全部金额提醒\n• <code>/min 合约地址 500</code> — 为指定代币单独设置阈值",
                escape_html(&cur)
            );
        }

        if args.len() == 1 {
            let normalized = match normalize_decimal_string(args[0]) {
                Ok(n) => n,
                Err(e) => {
                    return format!(
                        "❌ 数量格式无效：{}\n示例：<code>/min 1000</code> 或 <code>/min 0</code>",
                        escape_html(&e.to_string())
                    );
                }
            };
            if let Err(e) = self.db.set_min_transfer_amount(&normalized).await {
                return format!("❌ 保存配置失败：{}", escape_html(&e.to_string()));
            }
            self.monitor_state
                .set_min_transfer_amount(normalized.clone());
            if normalized == "0" {
                "✅ 已恢复<b>全部金额提醒</b>（最低提醒数量：0）。".to_string()
            } else {
                format!(
                    "✅ 已更新全局最低提醒数量为：<b>{}</b>（低于此数量的转账将不发送提醒）。",
                    escape_html(&normalized)
                )
            }
        } else {
            // Optional per-token override: /min <contract_address> <amount>
            let addr = match parse_address(args[0]) {
                Ok(a) => a,
                Err(_) => {
                    return "❌ 合约地址格式无效。\n用法：<code>/min 1000</code> 或 <code>/min 0x合约地址 1000</code>"
                        .to_string();
                }
            };
            let normalized = match normalize_decimal_string(args[1]) {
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
                    if let Ok(Some(updated)) = self.db.get_token(&key).await {
                        self.monitor_state.upsert_token(updated);
                    }
                    format!(
                        "✅ 已更新代币 <code>{}</code> 的最低提醒数量为：<b>{}</b>。",
                        escape_html(&addr.to_checksum(None)),
                        escape_html(&normalized)
                    )
                }
                Ok(false) => "❌ 未找到该监控代币，请先使用 /add 添加。".to_string(),
                Err(e) => format!("❌ 更新失败：{}", escape_html(&e.to_string())),
            }
        }
    }

    async fn cmd_add(&self, args: &[&str], admin_user_id: i64) -> String {
        let Some(raw_addr) = args.first() else {
            return "❌ 请提供代币合约地址。\n示例：<code>/add 0x8888cef3923385c7f90ade66d09f41fb16668888</code>".to_string();
        };

        let addr = match parse_address(raw_addr) {
            Ok(a) => a,
            Err(_) => {
                return format!(
                    "❌ 无效的 BSC 合约地址：<code>{}</code>",
                    escape_html(raw_addr)
                );
            }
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

        // Update live registry & trigger immediate WebSocket resubscription
        self.monitor_state.upsert_token(token.clone());

        // Warm price & DEX pool cache in background
        let price_svc = Arc::clone(self.enrichment.price_service());
        tokio::spawn(async move {
            let _ = price_svc.refresh_token(addr).await;
        });

        format!(
            "✅ <b>已添加并启用监控代币</b>\n\n\
             代币名称：{}\n\
             Symbol：<b>{}</b>\n\
             Decimals：{}\n\
             合约地址：<code>{}</code>\n\n\
             WebSocket 实时订阅已自动热更新生效。",
            escape_html(&token.name),
            escape_html(&token.symbol),
            token.decimals,
            escape_html(&token.checksum_address),
        )
    }

    async fn cmd_remove(&self, args: &[&str]) -> String {
        let Some(raw_addr) = args.first() else {
            return "❌ 请提供要删除的代币合约地址。\n示例：<code>/remove 0x...</code>".to_string();
        };

        let addr = match parse_address(raw_addr) {
            Ok(a) => a,
            Err(_) => {
                return format!(
                    "❌ 无效的 BSC 合约地址：<code>{}</code>",
                    escape_html(raw_addr)
                );
            }
        };

        let key = address_key(addr);
        match self.db.disable_token(&key).await {
            Ok(true) => {
                let removed = self.monitor_state.remove_token(addr);
                let sym = removed
                    .map(|t| t.symbol)
                    .unwrap_or_else(|| "Token".to_string());
                format!(
                    "🗑 <b>已停止监控代币 {}</b>\n合约：<code>{}</code>\n\nWebSocket 实时订阅已自动更新（历史记录保留在数据库中）。",
                    escape_html(&sym),
                    escape_html(&addr.to_checksum(None)),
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
}
