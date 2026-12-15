use crate::health::ActiveCheckReport;
use crate::math::{format_token_amount, format_usd, insert_commas};
use crate::rpc::http::HttpNodeStatus;
use crate::rpc::RpcTelemetrySnapshot;
use crate::types::{
    AddressRule, MonitoredToken, PeriodSummary, StatsSummary, TransferEventRecord, TransferType,
};
use chrono::{DateTime, FixedOffset, Utc};
use rust_decimal::Decimal;
use std::str::FromStr;

/// UTC+8 Beijing Time fixed offset (independent of container OS timezone).
pub fn beijing_offset() -> FixedOffset {
    FixedOffset::east_opt(8 * 3600).expect("valid UTC+8 offset")
}

/// Format Unix epoch seconds into Beijing time `YYYY-MM-DD HH:mm:ss`.
pub fn format_beijing_time(epoch_secs: i64) -> String {
    let dt = DateTime::<Utc>::from_timestamp(epoch_secs, 0).unwrap_or_else(Utc::now);
    dt.with_timezone(&beijing_offset())
        .format("%Y-%m-%d %H:%M:%S")
        .to_string()
}

/// Start of today (00:00:00) in Beijing time converted back to UTC epoch seconds.
pub fn beijing_today_start_utc() -> i64 {
    let tz = beijing_offset();
    let now_bj = Utc::now().with_timezone(&tz);
    now_bj
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .and_then(|naive| naive.and_local_timezone(tz).single())
        .map(|dt| dt.with_timezone(&Utc).timestamp())
        .unwrap_or(0)
}

/// Escape special characters for Telegram HTML parse mode.
pub fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

pub fn short_addr(addr: &str) -> String {
    if addr.len() > 14 {
        format!("{}...{}", &addr[..6], &addr[addr.len() - 4..])
    } else {
        addr.to_string()
    }
}

pub fn format_duration_zh(secs: u64) -> String {
    let days = secs / 86_400;
    let hours = (secs % 86_400) / 3_600;
    let mins = (secs % 3_600) / 60;
    let rem = secs % 60;
    if days > 0 {
        format!("{days}天 {hours}小时 {mins}分")
    } else if hours > 0 {
        format!("{hours}小时 {mins}分 {rem}秒")
    } else if mins > 0 {
        format!("{mins}分 {rem}秒")
    } else {
        format!("{rem}秒")
    }
}

pub struct TransferAlertView<'a> {
    pub token_symbol: &'a str,
    pub token_name: &'a str,
    pub token_checksum_address: &'a str,
    pub transfer_type: TransferType,
    pub amount_formatted: &'a str,
    pub usd_value: Option<Decimal>,
    pub is_whale: bool,
    pub is_watched: bool,
    pub from_checksum: &'a str,
    pub to_checksum: &'a str,
    pub from_label: Option<&'a str>,
    pub to_label: Option<&'a str>,
    pub from_balance: Option<&'a str>,
    pub to_balance: Option<&'a str>,
    pub block_number: u64,
    pub block_timestamp: i64,
    pub detect_latency_ms: i64,
    pub tx_hash: &'a str,
    pub is_backfill: bool,
}

/// Format the core Chinese Telegram transfer notification strictly matching the required layout.
pub fn format_transfer_alert(v: &TransferAlertView<'_>) -> String {
    let sym = escape_html(v.token_symbol);
    let name = escape_html(v.token_name);
    let from_bal = v
        .from_balance
        .map(|b| format!("{} {}", escape_html(b), sym))
        .unwrap_or_else(|| "暂不可用".to_string());
    let to_bal = v
        .to_balance
        .map(|b| format!("{} {}", escape_html(b), sym))
        .unwrap_or_else(|| "暂不可用".to_string());

    let mut msg = String::with_capacity(832);
    if v.is_watched {
        msg.push_str("⭐ <b>【重点钱包异动】</b>\n");
    }
    if v.is_whale {
        msg.push_str("🐋🔥 <b>【大额转账预警】</b>\n");
    }
    msg.push_str("🚨 <b>BSC 代币转移监控</b>\n\n");

    msg.push_str(&format!("代币：<b>{sym}</b> ({name})\n"));
    msg.push_str(&format!("类型：<b>{}</b>\n", v.transfer_type.zh_label()));
    msg.push_str(&format!(
        "数量：<b>{} {}</b>\n",
        escape_html(v.amount_formatted),
        sym
    ));
    if let Some(usd) = v.usd_value {
        msg.push_str(&format!("估值：<b>{}</b>\n", escape_html(&format_usd(usd))));
    }

    let from_lbl_part = v
        .from_label
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|l| format!(" 🏷️ <b>[{}]</b>", escape_html(l)))
        .unwrap_or_default();
    let to_lbl_part = v
        .to_label
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|l| format!(" 🏷️ <b>[{}]</b>", escape_html(l)))
        .unwrap_or_default();

    msg.push_str(&format!(
        "\n📤 转出地址：{from_lbl_part}\n<code>{}</code>\n\n",
        escape_html(v.from_checksum)
    ));
    msg.push_str(&format!(
        "📥 接收地址：{to_lbl_part}\n<code>{}</code>\n\n",
        escape_html(v.to_checksum)
    ));

    msg.push_str(&format!("转出地址剩余余额：{from_bal}\n"));
    msg.push_str(&format!("接收地址最新余额：{to_bal}\n\n"));

    msg.push_str(&format!(
        "区块高度：{}\n",
        insert_commas(&v.block_number.to_string())
    ));
    msg.push_str(&format!(
        "时间：{} (UTC+8)\n",
        format_beijing_time(v.block_timestamp)
    ));
    let latency_label = if v.is_backfill {
        format!("{} ms（补查）", v.detect_latency_ms.max(0))
    } else {
        format!("{} ms", v.detect_latency_ms.max(0))
    };
    msg.push_str(&format!("监控延迟：{latency_label}\n\n"));

    msg.push_str(&format!(
        "🔗 <a href=\"https://bscscan.com/tx/{}\">查看链上交易</a>\n",
        escape_html(v.tx_hash)
    ));
    msg.push_str(&format!(
        "🔗 <a href=\"https://bscscan.com/address/{}\">查看转出地址</a>\n",
        escape_html(v.from_checksum)
    ));
    msg.push_str(&format!(
        "🔗 <a href=\"https://bscscan.com/address/{}\">查看接收地址</a>\n",
        escape_html(v.to_checksum)
    ));
    msg.push_str(&format!(
        "🔗 <a href=\"https://dexscreener.com/bsc/{}\">查看代币行情</a>",
        escape_html(v.token_checksum_address)
    ));

    msg
}

/// Format a reorg retraction notice when a previously alerted transfer is orphaned.
pub fn format_reorg_alert(ev: &TransferEventRecord) -> String {
    let sym = escape_html(&ev.token_symbol);
    format!(
        "⚠️ <b>BSC 区块重组通知（交易已回滚）</b>\n\n\
         原区块高度：{}\n\
         代币：<b>{}</b>\n\
         数量：<b>{} {}</b>\n\
         交易哈希：<code>{}</code>\n\
         说明：该笔转账所在区块发生链重组并被孤立，系统已自动重扫规范链最新区块。\n\
         时间：{} (UTC+8)",
        insert_commas(&ev.block_number.to_string()),
        sym,
        escape_html(&ev.amount_formatted),
        sym,
        escape_html(&ev.tx_hash),
        format_beijing_time(Utc::now().timestamp()),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn format_startup_message(
    tokens: &[MonitoredToken],
    start_block: u64,
    is_resumed: bool,
    min_amount: &str,
    ws_count: usize,
    http_count: usize,
    db_backend: &str,
    paused: bool,
) -> String {
    let token_lines: String = tokens
        .iter()
        .map(|t| {
            format!(
                "• <b>{}</b> ({}, decimals={})\n  <code>{}</code>",
                escape_html(&t.symbol),
                escape_html(&t.name),
                t.decimals,
                escape_html(&t.checksum_address)
            )
        })
        .collect::<Vec<_>>()
        .join("\n");

    let mode = if is_resumed {
        "断点续传（自动补查遗漏区块）"
    } else {
        "首次启动（从最新区块开始）"
    };
    let notify_state = if paused {
        "🛑 已停止（来自持久化配置）"
    } else {
        "✅ 已开启"
    };

    format!(
        "✅ <b>BSC 代币转移监控机器人已启动</b>\n\n\
         网络：BNB Smart Chain (Chain ID: 56)\n\
         启动模式：{mode}\n\
         起始区块：{}\n\
         通知状态：{notify_state}\n\
         最低提醒数量：{}\n\
         RPC 节点：WS {ws_count} 个 / HTTP {http_count} 个\n\
         数据库：{db_backend}\n\
         启动时间：{} (UTC+8)\n\n\
         <b>监控代币列表（{}）：</b>\n{}",
        insert_commas(&start_block.to_string()),
        escape_html(min_amount),
        format_beijing_time(Utc::now().timestamp()),
        tokens.len(),
        if token_lines.is_empty() {
            "暂无启用的代币，请使用 /add 添加".to_string()
        } else {
            token_lines
        }
    )
}

#[allow(clippy::too_many_arguments)]
pub fn format_status_message(
    uptime_secs: u64,
    paused: bool,
    min_amount: &str,
    telemetry: &RpcTelemetrySnapshot,
    http_nodes: &[HttpNodeStatus],
    queue_pending: i64,
    queue_dead: i64,
    db_ok: bool,
    db_backend: &str,
    token_count: usize,
    last_event_at: Option<i64>,
) -> String {
    let ws_line = if !telemetry.ws_enabled {
        "未配置（HTTP 轮询模式）".to_string()
    } else if telemetry.ws_connected {
        format!(
            "🟢 已连接 ({})",
            escape_html(telemetry.active_ws_url.as_deref().unwrap_or("unknown"))
        )
    } else {
        format!("🔴 已断开（已持续 {}s）", telemetry.ws_disconnected_secs)
    };

    let healthy_http = http_nodes.iter().filter(|n| n.healthy).count();
    let http_detail: String = http_nodes
        .iter()
        .map(|n| {
            let icon = if n.healthy { "🟢" } else { "🔴" };
            let lat = n
                .last_latency_ms
                .map(|m| format!("{m}ms"))
                .unwrap_or_else(|| "-".to_string());
            format!("  {icon} {} ({lat})", escape_html(&n.url_redacted))
        })
        .collect::<Vec<_>>()
        .join("\n");

    let last_ev = last_event_at
        .map(format_beijing_time)
        .unwrap_or_else(|| "暂无记录".to_string());

    format!(
        "📊 <b>BSC 监控运行状态</b>\n\n\
         运行状态：{}\n\
         运行时长：{}\n\
         监控代币数：{token_count}\n\
         最低提醒数量：{}\n\n\
         <b>链路同步</b>\n\
         WebSocket：{ws_line}\n\
         HTTP 节点：{healthy_http}/{}\n{http_detail}\n\
         最新区块：{}\n\
         已处理区块：{}\n\
         当前落后：{} 区块\n\n\
         <b>持久化与队列</b>\n\
         数据库：{} ({db_backend})\n\
         待发送队列：{queue_pending} 条\n\
         死信队列：{queue_dead} 条\n\
         最近一次转账：{last_ev}\n\
         查询时间：{} (UTC+8)",
        if paused {
            "🛑 已停止监控与全部推送（发送 /resume 恢复）"
        } else {
            "🟢 正常运行中"
        },
        format_duration_zh(uptime_secs),
        escape_html(min_amount),
        http_nodes.len(),
        insert_commas(&telemetry.latest_chain_block.to_string()),
        insert_commas(&telemetry.last_processed_block.to_string()),
        telemetry.block_lag,
        if db_ok { "🟢 正常" } else { "🔴 异常" },
        format_beijing_time(Utc::now().timestamp()),
    )
}

pub fn format_stats_message(stats: &StatsSummary, uptime_secs: u64) -> String {
    let b = &stats.type_breakdown;
    let last_ev = stats
        .last_event_at
        .map(format_beijing_time)
        .unwrap_or_else(|| "暂无".to_string());
    format!(
        "📈 <b>BSC 监控统计数据</b>\n\n\
         <b>转账捕获统计</b>\n\
         累计捕获事件：{}\n\
         今日捕获事件：{}\n\
         已触发提醒：{}\n\
         已过滤事件：{}\n\
         大额转账事件：{}\n\
         区块重组回滚：{}\n\n\
         <b>类型分布（有效事件）</b>\n\
         • 普通转账：{}\n\
         • 买入：{}\n\
         • 卖出：{}\n\
         • 铸造：{}\n\
         • 销毁：{}\n\
         • 未知：{}\n\n\
         <b>系统与队列指标</b>\n\
         TG 已发送：{}\n\
         TG 发送失败重试：{}\n\
         队列待发 / 发送中 / 死信：{} / {} / {}\n\
         WS 重连次数：{}\n\
         HTTP 补查次数 / 补获事件：{} / {}\n\
         RPC 错误计数：{}\n\
         运行时长：{}\n\
         最近事件时间：{last_ev}",
        insert_commas(&stats.total_events.to_string()),
        insert_commas(&stats.today_events.to_string()),
        insert_commas(&stats.notified_events.to_string()),
        insert_commas(&stats.filtered_events.to_string()),
        insert_commas(&stats.whale_events.to_string()),
        insert_commas(&stats.reorged_events.to_string()),
        insert_commas(&b.transfer.to_string()),
        insert_commas(&b.buy.to_string()),
        insert_commas(&b.sell.to_string()),
        insert_commas(&b.mint.to_string()),
        insert_commas(&b.burn.to_string()),
        insert_commas(&b.unknown.to_string()),
        insert_commas(&stats.notifications_sent.to_string()),
        insert_commas(&stats.notifications_failed.to_string()),
        stats.queue.pending,
        stats.queue.sending,
        stats.queue.dead_letter,
        stats.ws_reconnects,
        stats.http_backfill_runs,
        stats.http_backfill_events,
        stats.rpc_errors,
        format_duration_zh(uptime_secs),
    )
}

pub fn format_recent_transfers(records: &[TransferEventRecord]) -> String {
    if records.is_empty() {
        return "📜 <b>最近 10 笔转账记录</b>\n\n暂无已捕获的转账记录。".to_string();
    }
    let mut out = String::from("📜 <b>最近 10 笔转账记录</b>\n");
    for (idx, r) in records.iter().enumerate() {
        let t_type = TransferType::from_str(&r.transfer_type)
            .unwrap_or(TransferType::Unknown)
            .zh_label();
        let whale_tag = if r.is_whale { "🐋 " } else { "" };
        let usd_part = r
            .usd_value
            .as_deref()
            .and_then(|s| Decimal::from_str(s).ok())
            .map(|d| format!(" ({})", escape_html(&format_usd(d))))
            .unwrap_or_default();
        let status_tag = if r.notified {
            ""
        } else if r.filtered_out {
            " [已过滤]"
        } else {
            ""
        };
        out.push_str(&format!(
            "\n{}. {whale_tag}<b>{} {}</b>{usd_part} · {t_type}{status_tag}\n   <code>{}</code> → <code>{}</code>\n   区块 {} · {} · <a href=\"https://bscscan.com/tx/{}\">BscScan</a>",
            idx + 1,
            escape_html(&r.amount_formatted),
            escape_html(&r.token_symbol),
            escape_html(&short_addr(&r.from_address)),
            escape_html(&short_addr(&r.to_address)),
            insert_commas(&r.block_number.to_string()),
            format_beijing_time(r.block_timestamp),
            escape_html(&r.tx_hash),
        ));
    }
    out
}

pub fn format_tokens_info(
    tokens: &[(MonitoredToken, Option<Decimal>, i64)],
    global_min: &str,
) -> String {
    if tokens.is_empty() {
        return "🪙 <b>监控代币信息</b>\n\n当前没有启用的监控代币，请发送 <code>/switch 0x合约地址 [最低数量]</code> 或 <code>/add 0x合约地址</code> 开始监控。"
            .to_string();
    }
    let global_display = if global_min == "0" {
        "0（全部非零转账）".to_string()
    } else {
        format!(
            "≥ {} 枚（过滤小额）",
            crate::math::format_decimal_with_commas(global_min)
        )
    };
    let mut out = format!(
        "🪙 <b>当前监控代币信息（共 {} 个）</b>\n全局最低提醒阈值：{}\n",
        tokens.len(),
        escape_html(&global_display)
    );
    for (t, price, event_count) in tokens {
        let price_str = price
            .map(format_usd)
            .unwrap_or_else(|| "暂不可用".to_string());
        let min_line = match t.min_transfer_amount.as_deref() {
            Some(custom) => format!(
                "≥ {} {}（单独过滤小额）",
                crate::math::format_decimal_with_commas(custom),
                t.symbol
            ),
            None if global_min == "0" => "0（跟随全局·全部非零）".to_string(),
            None => format!(
                "≥ {} {}（跟随全局）",
                crate::math::format_decimal_with_commas(global_min),
                t.symbol
            ),
        };
        out.push_str(&format!(
            "\n• <b>{}</b> ({})\n  合约：<code>{}</code>\n  Decimals：{}\n  参考价格：{}\n  生效过滤阈值：{}\n  已捕获笔数：{}\n  <a href=\"https://bscscan.com/token/{}\">BscScan</a> · <a href=\"https://dexscreener.com/bsc/{}\">DexScreener</a> · <a href=\"https://gmgn.ai/bsc/token/{}\">GMGN</a> · <a href=\"https://ave.ai/token/{}-bsc\">Ave.ai</a>",
            escape_html(&t.symbol),
            escape_html(&t.name),
            escape_html(&t.checksum_address),
            t.decimals,
            escape_html(&price_str),
            escape_html(&min_line),
            insert_commas(&event_count.to_string()),
            escape_html(&t.checksum_address),
            escape_html(&t.checksum_address),
            escape_html(&t.checksum_address),
            escape_html(&t.checksum_address),
        ));
    }
    out
}

pub fn format_token_list(tokens: &[MonitoredToken]) -> String {
    if tokens.is_empty() {
        return "📋 <b>监控代币列表</b>\n\n暂无监控代币，发送 <code>/switch 0x合约地址 [最低数量]</code> 立即开始监控。".to_string();
    }
    let mut out = format!("📋 <b>所有监控代币（共 {} 个）</b>\n", tokens.len());
    for (i, t) in tokens.iter().enumerate() {
        let icon = if t.enabled {
            "🟢 监控中"
        } else {
            "⚪️ 已停用"
        };
        let min_tag = match t.min_transfer_amount.as_deref() {
            Some(m) => format!(
                " · 单独阈值 ≥ {} {}",
                crate::math::format_decimal_with_commas(m),
                t.symbol
            ),
            None => String::new(),
        };
        out.push_str(&format!(
            "\n{}. {icon} <b>{}</b> ({}, decimals={}){}\n   <code>{}</code>\n   <a href=\"https://bscscan.com/token/{}\">BscScan</a> · <a href=\"https://dexscreener.com/bsc/{}\">DexScreener</a> · <a href=\"https://gmgn.ai/bsc/token/{}\">GMGN</a>",
            i + 1,
            escape_html(&t.symbol),
            escape_html(&t.name),
            t.decimals,
            escape_html(&min_tag),
            escape_html(&t.checksum_address),
            escape_html(&t.checksum_address),
            escape_html(&t.checksum_address),
            escape_html(&t.checksum_address),
        ));
    }
    out.push_str("\n\n💡 <i>发送 <code>/switch 合约地址或Symbol [最低数量]</code> 可一键无缝切换监控目标。</i>");
    out
}

pub fn format_help_message() -> String {
    "🤖 <b>BSC 代币转账监控机器人指令帮助</b>\n\n\
     <b>🔄 无缝切换与小额过滤</b>\n\
     /switch 合约地址或链接 [最低数量] — 一键无缝切换监控代币（自动停用旧币、热更新 WS、清空旧队列；支持 1000 / 10k / 5万）\n\
     /min 1000 或 /min 5万 — 设置过滤小额的最低代币数量（/min 0 恢复全金额；/min 代币 数量 单独设置；/min all 数量 统一覆盖）\n\
     /stop — 一键彻底停止全部监控与推送（清空待发队列、取消链上订阅、静音告警/简报/重启通知）\n\
     /resume — 一键恢复实时监控与推送（从当前最新区块起监听，不补发停机期间刷屏）\n\
     /pause — 停止监控与推送（与 /stop 相同）\n\n\
     <b>🪙 多币管理与历史回溯</b>\n\
     /token — 查看当前监控代币详细信息、价格与生效过滤阈值\n\
     /list — 查看所有监控代币（含已停用历史，可用 Symbol 快速切回）\n\
     /add 合约地址 [最低数量] — 追加监控新代币（保留现有代币，支持粘贴浏览器链接）\n\
     /remove 合约地址或Symbol — 停用指定监控代币\n\
     /backfill [块数|代币 块数] [notify] — 手动补查历史区块（默认静默入库，上限 10,000 块）\n\n\
     <b>📊 状态与巡检</b>\n\
     /menu — 打开快捷操作菜单面板\n\
     /check — 实时检测全链路健康状态（不发测试消息）\n\
     /test — 全链路自检并向目标群发送一条模拟测试通知\n\
     /status — 查看运行状态、RPC 节点、区块同步与队列\n\
     /stats — 查看监控统计与类型分布\n\
     /summary [1h|24h] [代币Symbol或合约] — 查看近 1h/24h 买卖资金汇总与 Top 5 活跃地址\n\
     /recent — 查看最近 10 笔转账\n\
     /chatid — 查看当前会话准确 Chat ID 与通知目标配置\n\
     /start — 启动并查看机器人摘要\n\n\
     <b>⚙️ 大额预警、类型过滤与定时简报</b>\n\
     /whale 5000 或 /whale amount 100000 — 热修改大额 USD/数量阈值（0 关闭）\n\
     /types [buy,sell,...|all] — 设置推送的交易类型过滤\n\
     /report [09,21|off] — 设置北京时间定时资金简报整点\n\n\
     <b>🏷️ 地址簿（标签 / 重点盯盘 / 屏蔽）</b>\n\
     /labels — 查看全部地址规则（标签/盯盘/屏蔽）\n\
     /label 地址 备注名 — 为地址打标签（/unlabel 移除）\n\
     /watch 地址 [备注名] — 重点盯盘钱包，穿透阈值过滤（/unwatch 取消）\n\
     /ignore 地址 [备注名] — 屏蔽噪声地址提醒（/unignore 取消）\n\
     /help — 查看本帮助说明\n\n\
     <i>所有管理指令与菜单按钮均受 TELEGRAM_ADMIN_IDS 白名单保护。</i>"
        .to_string()
}

/// Build the interactive inline keyboard menu shown by `/menu` and `/start`.
pub fn build_menu_keyboard(paused: bool) -> serde_json::Value {
    let toggle_btn = if paused {
        serde_json::json!({ "text": "▶️ 一键恢复监控", "callback_data": "cmd:resume" })
    } else {
        serde_json::json!({ "text": "🛑 一键停止监控", "callback_data": "cmd:stop" })
    };

    serde_json::json!({
        "inline_keyboard": [
            [
                toggle_btn
            ],
            [
                { "text": "🩺 检测状态", "callback_data": "cmd:check" },
                { "text": "🧪 发送测试提醒", "callback_data": "cmd:test" }
            ],
            [
                { "text": "📊 运行状态", "callback_data": "cmd:status" },
                { "text": "📈 监控统计", "callback_data": "cmd:stats" }
            ],
            [
                { "text": "💰 24h 资金汇总", "callback_data": "cmd:summary" },
                { "text": "🏷️ 地址簿规则", "callback_data": "cmd:labels" }
            ],
            [
                { "text": "📜 最近 10 笔", "callback_data": "cmd:recent" },
                { "text": "🪙 代币信息", "callback_data": "cmd:token" }
            ],
            [
                { "text": "📋 代币列表", "callback_data": "cmd:list" },
                { "text": "🔓 全金额 (/min 0)", "callback_data": "cmd:min0" }
            ],
            [
                { "text": "❓ 全部指令帮助", "callback_data": "cmd:help" }
            ]
        ]
    })
}

pub fn format_address_rules(rules: &[AddressRule]) -> String {
    if rules.is_empty() {
        return "🏷️ <b>地址簿（标签 / 重点盯盘 / 屏蔽）</b>\n\n\
                暂无配置的地址规则。\n\n\
                快速上手：\n\
                • <code>/label 0x地址 币安热钱包</code> — 添加备注标签\n\
                • <code>/watch 0x地址 庄家钱包</code> — 重点盯盘（无视最低阈值）\n\
                • <code>/ignore 0x地址 刷量机器人</code> — 屏蔽该地址提醒"
            .to_string();
    }
    let watched_cnt = rules.iter().filter(|r| r.is_watched).count();
    let ignored_cnt = rules.iter().filter(|r| r.is_ignored).count();
    let mut out = format!(
        "🏷️ <b>地址簿规则（共 {} 条 · ⭐ 盯盘 {watched_cnt} · 🚫 屏蔽 {ignored_cnt}）</b>\n",
        rules.len()
    );
    for (idx, r) in rules.iter().take(40).enumerate() {
        let mut badges = Vec::new();
        if r.is_watched {
            badges.push("⭐ 重点盯盘");
        }
        if r.is_ignored {
            badges.push("🚫 已屏蔽");
        }
        let badge_str = if badges.is_empty() {
            String::new()
        } else {
            format!(" [{}]", badges.join(" · "))
        };
        let label_str = r
            .label
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(|l| format!(" <b>{}</b>", escape_html(l)))
            .unwrap_or_default();
        out.push_str(&format!(
            "\n{}.{label_str}{badge_str}\n   <code>{}</code>",
            idx + 1,
            escape_html(&r.checksum_address),
        ));
    }
    if rules.len() > 40 {
        out.push_str("\n\n<i>仅展示前 40 条，完整列表请在网页控制台查看。</i>");
    }
    out
}

pub fn format_period_summary(s: &PeriodSummary, is_scheduled: bool) -> String {
    let scope = s
        .token_symbol
        .as_deref()
        .map(|sym| format!("{} · ", escape_html(sym)))
        .unwrap_or_default();
    let title = if is_scheduled {
        format!(
            "🗞 <b>BSC 监控定时资金简报（{scope}近 {} 小时）</b>",
            s.hours
        )
    } else {
        format!("💰 <b>BSC 监控资金汇总（{scope}近 {} 小时）</b>", s.hours)
    };

    let format_top_list = |items: &[crate::types::TopAddressStat]| -> String {
        if items.is_empty() {
            return "  暂无记录".to_string();
        }
        items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                let lbl = item
                    .label
                    .as_deref()
                    .filter(|l| !l.trim().is_empty())
                    .map(|l| format!("🏷️ <b>[{}]</b> ", escape_html(l)))
                    .unwrap_or_default();
                let usd_part = item
                    .total_usd
                    .as_deref()
                    .map(|u| format!(" · {}", escape_html(u)))
                    .unwrap_or_default();
                format!(
                    "  {}. {lbl}<code>{}</code> — {} 笔{usd_part}",
                    i + 1,
                    escape_html(&short_addr(&item.address)),
                    item.tx_count
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };

    let net_flow_icon = if s.net_flow_sign > 0 {
        "📈"
    } else if s.net_flow_sign < 0 {
        "📉"
    } else {
        "⚖️"
    };

    format!(
        "{title}\n\n\
         <b>交易概况</b>\n\
         捕获总笔数：<b>{}</b>（大额：{} 笔）\n\
         🟢 买入：<b>{}</b> 笔 · 估算 <b>{}</b>\n\
         🔴 卖出：<b>{}</b> 笔 · 估算 <b>{}</b>\n\
         {net_flow_icon} 买卖净流向：<b>{}</b>\n\
         💵 估算总成交额：<b>{}</b>\n\
         其他类型：转账 {} · 铸造 {} · 销毁 {} · 未知 {}\n\n\
         <b>📤 Top 5 活跃转出地址</b>\n{}\n\n\
         <b>📥 Top 5 活跃接收地址</b>\n{}\n\n\
         统计时间：{} (UTC+8)",
        insert_commas(&s.total_events.to_string()),
        insert_commas(&s.whale_count.to_string()),
        insert_commas(&s.buy_count.to_string()),
        escape_html(&s.buy_usd_total),
        insert_commas(&s.sell_count.to_string()),
        escape_html(&s.sell_usd_total),
        escape_html(&s.net_flow_usd),
        escape_html(&s.total_usd_volume),
        s.transfer_count,
        s.mint_count,
        s.burn_count,
        s.unknown_count,
        format_top_list(&s.top_senders),
        format_top_list(&s.top_receivers),
        format_beijing_time(Utc::now().timestamp()),
    )
}

/// Format active health check report for `/check` (no test alert sent to notification channel).
pub fn format_active_check_report(r: &ActiveCheckReport) -> String {
    let overall_badge = match r.overall_status {
        "healthy" => "🟢 <b>一切正常</b>",
        "warning" => "🟡 <b>运行中（存在告警项）</b>",
        _ => "🔴 <b>存在异常（请按下方建议排查）</b>",
    };

    let db_line = if r.db_ok {
        format!("🟢 正常 ({}, {} ms)", r.db_backend, r.db_latency_ms)
    } else {
        format!(
            "🔴 异常：{}",
            escape_html(r.db_error.as_deref().unwrap_or("unknown"))
        )
    };

    let rpc_line = if r.rpc_ok {
        format!(
            "🟢 正常 (Chain ID: {}, 区块 {}, {} ms, 节点 {}/{})",
            r.rpc_chain_id.unwrap_or(56),
            insert_commas(&r.rpc_latest_block.to_string()),
            r.rpc_latency_ms,
            r.rpc_healthy_nodes,
            r.rpc_total_nodes
        )
    } else {
        format!(
            "🔴 异常：{}",
            escape_html(r.rpc_error.as_deref().unwrap_or("unknown"))
        )
    };

    let ws_line = if !r.ws_enabled {
        "ℹ️ 未配置 WS（HTTP 轮询模式）".to_string()
    } else if r.ws_connected {
        let age = r
            .ws_last_message_age_secs
            .map(|s| format!("，{s}s 前收到链上推送"))
            .unwrap_or_default();
        format!(
            "🟢 已连接 ({}){age}",
            escape_html(r.ws_active_url.as_deref().unwrap_or("unknown"))
        )
    } else {
        format!(
            "🟡 已断开（持续 {}s，HTTP 补查兜底中）",
            r.ws_disconnected_secs
        )
    };

    let tg_line = if r.telegram_ok {
        let bot_name = r
            .telegram_bot_username
            .as_deref()
            .map(|u| format!("@{u}"))
            .unwrap_or_else(|| "Bot".to_string());
        let wh_note = match &r.telegram_webhook_url {
            Some(url) => format!("，🔴 残留 Webhook: {}", escape_html(url)),
            None => "，Webhook: 无冲突".to_string(),
        };
        format!(
            "🟢 正常 ({}, {} ms{wh_note})",
            escape_html(&bot_name),
            r.telegram_latency_ms
        )
    } else {
        format!(
            "🔴 异常：{}",
            escape_html(r.telegram_error.as_deref().unwrap_or("unknown"))
        )
    };

    let token_line = if r.token_check_ok {
        format!(
            "🟢 {}（共启用 {} 个，阈值 {}，通知{}）",
            escape_html(&r.token_summary),
            r.monitored_tokens,
            escape_html(&r.min_transfer_amount),
            if r.paused {
                "🛑 已停止监控"
            } else {
                "已开启"
            }
        )
    } else {
        format!("🟡 {}", escape_html(&r.token_summary))
    };

    let sync_icon = if r.block_lag >= 120 { "🟡" } else { "🟢" };
    let queue_icon = if r.queue_dead_letter > 0 || r.queue_pending >= 20 {
        "🟡"
    } else {
        "🟢"
    };

    let issues_block = if r.issues.is_empty() {
        String::new()
    } else {
        let items: String = r
            .issues
            .iter()
            .map(|i| format!("• {}", escape_html(i)))
            .collect::<Vec<_>>()
            .join("\n");
        format!("\n\n<b>排查建议：</b>\n{items}")
    };

    format!(
        "🩺 <b>BSC 监控全链路状态检测</b>\n\
         综合结论：{overall_badge}\n\n\
         数据库：{db_line}\n\
         HTTP RPC：{rpc_line}\n\
         WebSocket：{ws_line}\n\
         区块同步：{sync_icon} 已处理 {} / 落后 {} 块\n\
         Telegram API：{tg_line}\n\
         监控合约：{token_line}\n\
         通知队列：{queue_icon} 待发 {} / 发送中 {} / 已发 {} / 死信 {}\n\
         运行时长：{} · 检测耗时：{} ms\n\
         检测时间：{} (UTC+8){issues_block}",
        insert_commas(&r.last_processed_block.to_string()),
        r.block_lag,
        r.queue_pending,
        r.queue_sending,
        insert_commas(&r.queue_sent.to_string()),
        r.queue_dead_letter,
        format_duration_zh(r.uptime_secs),
        r.total_check_ms,
        format_beijing_time(Utc::now().timestamp()),
    )
}

/// Format a clearly labeled simulated transfer notification sent by `/test` to verify formatting
/// and target chat delivery permissions without misleading operators.
pub fn format_test_preview_alert(
    token: Option<&MonitoredToken>,
    latest_block: u64,
    rpc_latency_ms: u64,
) -> String {
    let (sym, name, contract) = match token {
        Some(t) => (
            t.symbol.as_str(),
            t.name.as_str(),
            t.checksum_address.as_str(),
        ),
        None => (
            "PREDICT",
            "Predict",
            "0x8888cef3923385c7F90ADE66d09f41fB16668888",
        ),
    };
    let preview = format_transfer_alert(&TransferAlertView {
        token_symbol: sym,
        token_name: name,
        token_checksum_address: contract,
        transfer_type: TransferType::Transfer,
        amount_formatted: "1,000,000",
        usd_value: Some(Decimal::from(12_500u64)),
        is_whale: false,
        is_watched: false,
        from_checksum: "0x0000000000000000000000000000000000001001",
        to_checksum: "0x0000000000000000000000000000000000002002",
        from_label: None,
        to_label: None,
        from_balance: Some("5,000,000"),
        to_balance: Some("1,000,000"),
        block_number: latest_block,
        block_timestamp: Utc::now().timestamp(),
        detect_latency_ms: rpc_latency_ms as i64,
        tx_hash: "0x0000000000000000000000000000000000000000000000000000000000000000",
        is_backfill: false,
    });
    format!("🧪 <b>【测试通知 · 非真实链上转账】</b>\n\n{preview}")
}

/// Helper kept for formatting exact U256 balances when needed in tests/commands.
#[allow(dead_code)]
pub fn format_raw_balance(raw: alloy_primitives::U256, decimals: u8) -> String {
    format_token_amount(raw, decimals)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    #[test]
    fn test_transfer_alert_format_contains_all_required_fields() {
        let view = TransferAlertView {
            token_symbol: "PREDICT",
            token_name: "Predict",
            token_checksum_address: "0x8888Cef3923385c7f90ADe66d09f41FB16668888",
            transfer_type: TransferType::Buy,
            amount_formatted: "1,000,000",
            usd_value: Some(Decimal::from_str("12500").unwrap()),
            is_whale: true,
            is_watched: true,
            from_checksum: "0x1111111111111111111111111111111111111111",
            to_checksum: "0x2222222222222222222222222222222222222222",
            from_label: Some("币安热钱包"),
            to_label: Some("重点鲸鱼 #1"),
            from_balance: Some("500,000"),
            to_balance: Some("1,000,000"),
            block_number: 137_884_170,
            block_timestamp: 1_733_542_521,
            detect_latency_ms: 328,
            tx_hash: "0xabcdef",
            is_backfill: false,
        };

        let msg = format_transfer_alert(&view);
        assert!(msg.contains("重点钱包异动"));
        assert!(msg.contains("大额转账预警"));
        assert!(msg.contains("[币安热钱包]"));
        assert!(msg.contains("[重点鲸鱼 #1]"));
        assert!(msg.contains("🚨 <b>BSC 代币转移监控</b>"));
        assert!(msg.contains("PREDICT"));
        assert!(msg.contains("买入"));
        assert!(msg.contains("1,000,000 PREDICT"));
        assert!(msg.contains("$12,500.00"));
        assert!(msg.contains("<code>0x1111111111111111111111111111111111111111</code>"));
        assert!(msg.contains("<code>0x2222222222222222222222222222222222222222</code>"));
        assert!(msg.contains("137,884,170"));
        assert!(msg.contains("328 ms"));
        assert!(msg.contains("https://bscscan.com/tx/0xabcdef"));
        assert!(
            msg.contains("https://dexscreener.com/bsc/0x8888Cef3923385c7f90ADe66d09f41FB16668888")
        );
        assert!(msg.contains("UTC+8"));
    }

    #[test]
    fn test_beijing_time_offset_exact() {
        // 2025-01-01 00:00:00 UTC == 2025-01-01 08:00:00 UTC+8
        assert_eq!(format_beijing_time(1_735_689_600), "2025-01-01 08:00:00");
    }
}
