use crate::config::Config;
use crate::db::Database;
use crate::enrich::EnrichmentService;
use crate::math::normalize_decimal_string;
use crate::monitor::MonitorState;
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::telegram::formatter::{
    beijing_today_start_utc, escape_html, format_help_message, format_recent_transfers,
    format_stats_message, format_status_message, format_token_list, format_tokens_info,
};
use crate::telegram::{TelegramClient, TgMessage};
use crate::types::{address_key, parse_address};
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

        let reply = match cmd.as_str() {
            "/start" => self.cmd_start().await,
            "/status" => self.cmd_status().await,
            "/pause" => self.cmd_pause().await,
            "/resume" => self.cmd_resume().await,
            "/stats" => self.cmd_stats().await,
            "/recent" => self.cmd_recent().await,
            "/token" => self.cmd_token().await,
            "/min" => self.cmd_min(&args).await,
            "/add" => self.cmd_add(&args, user.id).await,
            "/remove" => self.cmd_remove(&args).await,
            "/list" => self.cmd_list().await,
            "/help" => format_help_message(),
            _ => "❓ 未知指令，请发送 /help 查看全部可用命令。".to_string(),
        };

        let _ = self.tg.send_html(&chat_id_str, &reply).await;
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
             发送 /status 查看详细运行状态，发送 /help 查看所有指令。",
            if paused {
                "⏸ 通知已暂停"
            } else {
                "🟢 运行中"
            },
            tokens.len(),
            escape_html(&min_amount),
            snap.latest_chain_block,
            snap.last_processed_block,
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
