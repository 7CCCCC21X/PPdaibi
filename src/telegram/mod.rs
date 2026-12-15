pub mod commands;
pub mod dispatcher;
pub mod formatter;

use anyhow::{Context, Result};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

const SEND_TIMEOUT: Duration = Duration::from_secs(15);
const POLL_HTTP_TIMEOUT: Duration = Duration::from_secs(40);
/// Telegram Bot API hard limit is 4,096 characters; leave headroom for closing tags & notice.
const TELEGRAM_MAX_HTML_CHARS: usize = 4_000;
const TRUNCATION_NOTICE: &str = "\n\n<i>…（消息过长已自动截断）</i>";

#[derive(Debug, Clone)]
pub enum TelegramSendOutcome {
    Sent(Option<i64>),
    RateLimited {
        retry_after_secs: u64,
        description: String,
    },
    PermanentError(String),
    RetryableError(String),
    /// Network timeout or mid-response reset after transmitting request: delivery is uncertain.
    AmbiguousTransportError(String),
}

#[derive(Debug)]
pub enum GetUpdatesError {
    /// HTTP 409 Conflict (webhook active or another poller using the same bot token).
    Conflict(String),
    /// Any other transient/API error.
    Other(anyhow::Error),
}

impl std::fmt::Display for GetUpdatesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Conflict(msg) => write!(f, "Telegram getUpdates HTTP 409 conflict: {msg}"),
            Self::Other(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for GetUpdatesError {}

#[derive(Debug, Deserialize)]
struct TgResponse<T> {
    ok: bool,
    result: Option<T>,
    error_code: Option<i64>,
    description: Option<String>,
    parameters: Option<TgResponseParameters>,
}

#[derive(Debug, Deserialize)]
struct TgResponseParameters {
    retry_after: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct TgSentMessage {
    message_id: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgUpdate {
    pub update_id: i64,
    pub message: Option<TgMessage>,
    pub callback_query: Option<TgCallbackQuery>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgCallbackQuery {
    pub id: String,
    pub from: TgUser,
    pub message: Option<TgMessage>,
    pub data: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgMessage {
    pub message_id: i64,
    pub from: Option<TgUser>,
    pub chat: TgChat,
    pub text: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgUser {
    pub id: i64,
    pub username: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgChat {
    pub id: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgBotInfo {
    pub id: i64,
    pub username: Option<String>,
    pub first_name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgWebhookInfo {
    pub url: String,
    pub pending_update_count: Option<i64>,
}

/// Strip request URLs from `reqwest::Error` so `TELEGRAM_BOT_TOKEN` in `/bot<TOKEN>/...`
/// can NEVER leak into logs, SQLite `last_error`, or unauthenticated diagnostic APIs.
fn sanitize_tg_err(err: reqwest::Error) -> reqwest::Error {
    err.without_url()
}

fn parse_retry_after_header(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|s| s.clamp(1, 300))
}

/// Safely truncate Telegram HTML to stay within Telegram's 4,096-character limit without
/// slicing inside `<tag>` / `&entity;` tokens and while closing any open formatting tags.
pub fn truncate_telegram_html(html: &str, max_chars: usize) -> Cow<'_, str> {
    let total_chars = html.chars().count();
    if total_chars <= max_chars {
        return Cow::Borrowed(html);
    }

    let suffix_reserve = TRUNCATION_NOTICE.chars().count() + 64;
    let budget = max_chars.saturating_sub(suffix_reserve).max(64);

    let mut out = String::with_capacity(budget + suffix_reserve);
    let mut open_tags: Vec<String> = Vec::new();
    let mut emitted_chars = 0usize;
    let bytes = html.as_bytes();
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes[i];
        if b == b'<' {
            let Some(rel_end) = html[i..].find('>') else {
                break;
            };
            let tag_str = &html[i..=i + rel_end];
            let tag_chars = tag_str.chars().count();
            if emitted_chars + tag_chars > budget {
                break;
            }

            let inner = tag_str[1..tag_str.len() - 1].trim();
            if let Some(closing) = inner.strip_prefix('/') {
                let name = closing
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_ascii_lowercase();
                if let Some(pos) = open_tags.iter().rposition(|t| t == &name) {
                    open_tags.remove(pos);
                }
            } else if !inner.ends_with('/') {
                let name = inner
                    .split(|c: char| c.is_whitespace() || c == '=')
                    .next()
                    .unwrap_or("")
                    .to_ascii_lowercase();
                if matches!(
                    name.as_str(),
                    "b" | "strong"
                        | "i"
                        | "em"
                        | "u"
                        | "ins"
                        | "s"
                        | "strike"
                        | "del"
                        | "code"
                        | "pre"
                        | "a"
                        | "blockquote"
                        | "tg-spoiler"
                ) {
                    open_tags.push(name);
                }
            }

            out.push_str(tag_str);
            emitted_chars += tag_chars;
            i += rel_end + 1;
        } else if b == b'&' {
            if let Some(rel_semi) = html[i..].find(';') {
                if rel_semi <= 12 {
                    let entity = &html[i..=i + rel_semi];
                    let ent_chars = entity.chars().count();
                    if emitted_chars + ent_chars > budget {
                        break;
                    }
                    out.push_str(entity);
                    emitted_chars += ent_chars;
                    i += rel_semi + 1;
                    continue;
                }
            }
            if emitted_chars + 1 > budget {
                break;
            }
            out.push('&');
            emitted_chars += 1;
            i += 1;
        } else {
            let ch = html[i..].chars().next().unwrap();
            if emitted_chars + 1 > budget {
                break;
            }
            out.push(ch);
            emitted_chars += 1;
            i += ch.len_utf8();
        }
    }

    for tag in open_tags.into_iter().rev() {
        out.push_str("</");
        out.push_str(&tag);
        out.push('>');
    }
    out.push_str(TRUNCATION_NOTICE);
    Cow::Owned(out)
}

pub struct TelegramClient {
    http: Client,
    api_base: String,
    token: String,
}

impl TelegramClient {
    pub fn new(api_base: String, token: String) -> Result<Arc<Self>> {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(8))
            .pool_max_idle_per_host(4)
            .user_agent("bsc-token-monitor/0.1")
            .build()
            .context("failed to construct Telegram HTTP client")?;

        Ok(Arc::new(Self {
            http,
            api_base: api_base.trim_end_matches('/').to_string(),
            token,
        }))
    }

    fn endpoint(&self, method: &str) -> String {
        format!("{}/bot{}/{method}", self.api_base, self.token)
    }

    pub async fn send_html(&self, chat_id: &str, html: &str) -> TelegramSendOutcome {
        self.send_html_with_markup(chat_id, html, None).await
    }

    pub async fn send_html_with_markup(
        &self,
        chat_id: &str,
        html: &str,
        reply_markup: Option<Value>,
    ) -> TelegramSendOutcome {
        let url = self.endpoint("sendMessage");
        let safe_html = truncate_telegram_html(html, TELEGRAM_MAX_HTML_CHARS);
        let mut payload = json!({
            "chat_id": chat_id,
            "text": safe_html.as_ref(),
            "parse_mode": "HTML",
            "disable_web_page_preview": true,
            "link_preview_options": { "is_disabled": true }
        });
        if let Some(markup) = reply_markup {
            payload["reply_markup"] = markup;
        }

        let resp = match self
            .http
            .post(&url)
            .timeout(SEND_TIMEOUT)
            .json(&payload)
            .send()
            .await
            .map_err(sanitize_tg_err)
        {
            Ok(r) => r,
            Err(e) => {
                if e.is_connect() {
                    return TelegramSendOutcome::RetryableError(format!("connect failed: {e}"));
                }
                if e.is_timeout() || e.is_request() || e.is_body() {
                    return TelegramSendOutcome::AmbiguousTransportError(format!(
                        "transport error/timeout after request dispatch: {e}"
                    ));
                }
                return TelegramSendOutcome::RetryableError(e.to_string());
            }
        };

        let status = resp.status();
        let retry_after_hdr = parse_retry_after_header(resp.headers());
        let body_text = match resp.text().await.map_err(sanitize_tg_err) {
            Ok(t) => t,
            Err(e) => {
                return TelegramSendOutcome::AmbiguousTransportError(format!(
                    "failed reading Telegram response body (status {status}): {e}"
                ));
            }
        };

        if let Ok(parsed) = serde_json::from_str::<TgResponse<TgSentMessage>>(&body_text) {
            if parsed.ok {
                return TelegramSendOutcome::Sent(parsed.result.map(|m| m.message_id));
            }
            let code = parsed.error_code.unwrap_or(status.as_u16() as i64);
            let desc = parsed
                .description
                .unwrap_or_else(|| format!("Telegram API error {code}"));

            if code == 429 {
                let retry_after = parsed
                    .parameters
                    .and_then(|p| p.retry_after)
                    .or(retry_after_hdr)
                    .unwrap_or(5)
                    .clamp(1, 300);
                return TelegramSendOutcome::RateLimited {
                    retry_after_secs: retry_after,
                    description: desc,
                };
            }
            if (400..500).contains(&code) && code != 408 && code != 429 {
                return TelegramSendOutcome::PermanentError(format!("HTTP {code}: {desc}"));
            }
            return TelegramSendOutcome::RetryableError(format!("HTTP {code}: {desc}"));
        }

        if status.as_u16() == 429 {
            return TelegramSendOutcome::RateLimited {
                retry_after_secs: retry_after_hdr.unwrap_or(5),
                description: format!(
                    "HTTP 429: {}",
                    body_text.chars().take(160).collect::<String>()
                ),
            };
        }
        if status.is_server_error() {
            return TelegramSendOutcome::RetryableError(format!(
                "HTTP {}: {}",
                status.as_u16(),
                body_text.chars().take(160).collect::<String>()
            ));
        }
        if status.is_client_error() {
            return TelegramSendOutcome::PermanentError(format!(
                "HTTP {}: {}",
                status.as_u16(),
                body_text.chars().take(160).collect::<String>()
            ));
        }
        TelegramSendOutcome::AmbiguousTransportError(format!(
            "unexpected HTTP {} response body",
            status.as_u16()
        ))
    }

    async fn check_ok_response(&self, method: &str, resp: reqwest::Response) -> Result<()> {
        let status = resp.status();
        let body_text = resp
            .text()
            .await
            .map_err(sanitize_tg_err)
            .with_context(|| format!("failed reading {method} response body (HTTP {status})"))?;
        if let Ok(parsed) = serde_json::from_str::<TgResponse<Value>>(&body_text) {
            if !parsed.ok {
                let desc = parsed
                    .description
                    .unwrap_or_else(|| format!("HTTP {status}"));
                anyhow::bail!("Telegram {method} returned ok=false: {desc}");
            }
            return Ok(());
        }
        if !status.is_success() {
            anyhow::bail!("{method} HTTP {status}");
        }
        Ok(())
    }

    pub async fn answer_callback_query(
        &self,
        callback_query_id: &str,
        text: Option<&str>,
        show_alert: bool,
    ) -> Result<()> {
        let url = self.endpoint("answerCallbackQuery");
        let mut payload = json!({
            "callback_query_id": callback_query_id,
            "show_alert": show_alert
        });
        if let Some(t) = text {
            payload["text"] = json!(t);
        }
        let resp = self
            .http
            .post(&url)
            .timeout(SEND_TIMEOUT)
            .json(&payload)
            .send()
            .await
            .map_err(sanitize_tg_err)
            .context("answerCallbackQuery failed")?;
        self.check_ok_response("answerCallbackQuery", resp).await
    }

    pub async fn get_me(&self) -> Result<TgBotInfo> {
        let url = self.endpoint("getMe");
        let resp = self
            .http
            .get(&url)
            .timeout(SEND_TIMEOUT)
            .send()
            .await
            .map_err(sanitize_tg_err)
            .context("Telegram getMe request failed")?;
        let status = resp.status();
        let body: TgResponse<TgBotInfo> = resp
            .json()
            .await
            .map_err(sanitize_tg_err)
            .with_context(|| format!("invalid getMe JSON (HTTP {status})"))?;
        if !body.ok {
            let desc = body.description.unwrap_or_else(|| format!("HTTP {status}"));
            anyhow::bail!("Telegram getMe failed: {desc}");
        }
        body.result
            .ok_or_else(|| anyhow::anyhow!("Telegram getMe returned empty result"))
    }

    pub async fn get_webhook_info(&self) -> Result<TgWebhookInfo> {
        let url = self.endpoint("getWebhookInfo");
        let resp = self
            .http
            .get(&url)
            .timeout(SEND_TIMEOUT)
            .send()
            .await
            .map_err(sanitize_tg_err)
            .context("Telegram getWebhookInfo request failed")?;
        let status = resp.status();
        let body: TgResponse<TgWebhookInfo> = resp
            .json()
            .await
            .map_err(sanitize_tg_err)
            .with_context(|| format!("invalid getWebhookInfo JSON (HTTP {status})"))?;
        if !body.ok {
            let desc = body.description.unwrap_or_else(|| format!("HTTP {status}"));
            anyhow::bail!("Telegram getWebhookInfo failed: {desc}");
        }
        body.result
            .ok_or_else(|| anyhow::anyhow!("Telegram getWebhookInfo returned empty result"))
    }

    /// Clear any stale webhook without dropping queued updates so long-polling getUpdates works cleanly.
    pub async fn delete_webhook(&self) -> Result<()> {
        let url = self.endpoint("deleteWebhook");
        let resp = self
            .http
            .post(&url)
            .timeout(SEND_TIMEOUT)
            .json(&json!({ "drop_pending_updates": false }))
            .send()
            .await
            .map_err(sanitize_tg_err)
            .context("Telegram deleteWebhook request failed")?;
        self.check_ok_response("deleteWebhook", resp).await
    }

    pub async fn get_updates(
        &self,
        offset: i64,
        poll_timeout_secs: u64,
    ) -> std::result::Result<Vec<TgUpdate>, GetUpdatesError> {
        let url = self.endpoint("getUpdates");
        let payload = json!({
            "offset": offset,
            "timeout": poll_timeout_secs,
            "allowed_updates": ["message", "callback_query"]
        });
        let resp = self
            .http
            .post(&url)
            .timeout(POLL_HTTP_TIMEOUT)
            .json(&payload)
            .send()
            .await
            .map_err(sanitize_tg_err)
            .context("Telegram getUpdates request failed")
            .map_err(GetUpdatesError::Other)?;

        let status = resp.status();
        let body_text = resp
            .text()
            .await
            .map_err(sanitize_tg_err)
            .with_context(|| format!("failed reading getUpdates response (HTTP {status})"))
            .map_err(GetUpdatesError::Other)?;

        if let Ok(body) = serde_json::from_str::<TgResponse<Vec<TgUpdate>>>(&body_text) {
            if body.ok {
                return Ok(body.result.unwrap_or_default());
            }
            let code = body.error_code.unwrap_or(status.as_u16() as i64);
            let desc = body.description.unwrap_or_else(|| format!("HTTP {status}"));
            if code == 409 || status.as_u16() == 409 {
                return Err(GetUpdatesError::Conflict(desc));
            }
            return Err(GetUpdatesError::Other(anyhow::anyhow!(
                "Telegram getUpdates returned ok=false (HTTP {code}): {desc}"
            )));
        }

        if status.as_u16() == 409 {
            return Err(GetUpdatesError::Conflict(
                body_text.chars().take(160).collect(),
            ));
        }
        Err(GetUpdatesError::Other(anyhow::anyhow!(
            "invalid getUpdates JSON (HTTP {status})"
        )))
    }

    /// Register slash commands for the Telegram Menu button across default, private, and group chats,
    /// and explicitly enable the native Telegram commands Menu button.
    pub async fn set_my_commands(&self) -> Result<()> {
        let url = self.endpoint("setMyCommands");
        let command_list = json!([
            { "command": "menu", "description": "打开快捷操作菜单面板" },
            { "command": "switch", "description": "🔄 一键无缝切换监控代币 (/switch 合约地址 [最低数量])" },
            { "command": "min", "description": "💰 设置过滤小额的最低代币数量 (/min 1000 或 5万)" },
            { "command": "stop", "description": "🛑 一键停止全部监控与推送（清空待发队列）" },
            { "command": "resume", "description": "▶️ 一键恢复监控与推送" },
            { "command": "check", "description": "实时检测全链路健康状态（不发测试消息）" },
            { "command": "test", "description": "全链路自检并向目标群发送测试提醒" },
            { "command": "status", "description": "查看运行状态与节点同步" },
            { "command": "stats", "description": "查看监控统计" },
            { "command": "summary", "description": "查看近1h/24h买卖资金汇总与Top5地址" },
            { "command": "recent", "description": "查看最近10笔转账" },
            { "command": "token", "description": "查看当前监控代币信息与阈值" },
            { "command": "list", "description": "查看所有监控代币（含历史）" },
            { "command": "add", "description": "➕ 追加监控代币 (/add 合约地址 [最低数量])" },
            { "command": "remove", "description": "🗑 停用监控代币 (/remove Symbol或合约地址)" },
            { "command": "pause", "description": "停止监控与推送（同 /stop）" },
            { "command": "whale", "description": "设置大额提醒阈值 (/whale 5000)" },
            { "command": "types", "description": "设置通知交易类型 (/types buy,sell 或 all)" },
            { "command": "labels", "description": "查看地址簿（标签/重点盯盘/屏蔽）" },
            { "command": "label", "description": "给地址打标签 (/label 0x地址 备注名)" },
            { "command": "watch", "description": "重点盯盘钱包 (/watch 0x地址 [备注])" },
            { "command": "ignore", "description": "屏蔽地址提醒 (/ignore 0x地址 [备注])" },
            { "command": "backfill", "description": "手动回溯历史区块 (/backfill 500)" },
            { "command": "report", "description": "设置定时简报时间 (/report 09,21 或 off)" },
            { "command": "chatid", "description": "查看当前会话 Chat ID（排查推送目标）" },
            { "command": "start", "description": "启动机器人并查看摘要" },
            { "command": "help", "description": "查看帮助信息" }
        ]);

        let scopes = [
            json!({ "type": "default" }),
            json!({ "type": "all_private_chats" }),
            json!({ "type": "all_group_chats" }),
        ];

        for scope in scopes {
            let payload = json!({
                "commands": command_list,
                "scope": scope
            });
            let resp = self
                .http
                .post(&url)
                .timeout(SEND_TIMEOUT)
                .json(&payload)
                .send()
                .await
                .map_err(sanitize_tg_err)
                .context("setMyCommands failed")?;
            self.check_ok_response("setMyCommands", resp).await?;
        }

        // Explicitly enable Telegram's native commands Menu button (☰ Menu)
        let menu_url = self.endpoint("setChatMenuButton");
        let menu_payload = json!({
            "menu_button": { "type": "commands" }
        });
        let menu_resp = self
            .http
            .post(&menu_url)
            .timeout(SEND_TIMEOUT)
            .json(&menu_payload)
            .send()
            .await
            .map_err(sanitize_tg_err)
            .context("setChatMenuButton failed")?;
        self.check_ok_response("setChatMenuButton", menu_resp).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_truncate_telegram_html_preserves_short_and_closes_open_tags() {
        let short = "<b>Hello</b> <code>0x1234</code>";
        assert!(matches!(
            truncate_telegram_html(short, 4000),
            Cow::Borrowed(_)
        ));

        let long = format!(
            "<b>Header</b>\n<a href=\"https://bscscan.com/tx/0x1\"><code>{}</code></a>",
            "x".repeat(500)
        );
        let truncated = truncate_telegram_html(&long, 200);
        assert!(truncated.chars().count() <= 200);
        assert!(truncated.contains("</code></a>"));
        assert!(truncated.ends_with(TRUNCATION_NOTICE));
    }

    #[tokio::test]
    async fn test_telegram_error_never_leaks_bot_token() {
        let secret_token = "999999:SUPER_SECRET_BOT_TOKEN_XYZ";
        // Unreachable local port so reqwest returns a connection error
        let client =
            TelegramClient::new("http://127.0.0.1:1".to_string(), secret_token.to_string())
                .unwrap();
        let outcome = client.send_html("12345", "<b>hi</b>").await;
        let err_msg = format!("{outcome:?}");
        assert!(
            !err_msg.contains(secret_token),
            "Telegram error leaked bot token: {err_msg}"
        );
        let get_me_err = client.get_me().await.unwrap_err().to_string();
        assert!(
            !get_me_err.contains(secret_token),
            "get_me error leaked bot token: {get_me_err}"
        );
    }
}
