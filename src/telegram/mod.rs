pub mod commands;
pub mod dispatcher;
pub mod formatter;

use anyhow::{Context, Result};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

const SEND_TIMEOUT: Duration = Duration::from_secs(15);
const POLL_HTTP_TIMEOUT: Duration = Duration::from_secs(40);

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
        let mut payload = json!({
            "chat_id": chat_id,
            "text": html,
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
        let body_text = match resp.text().await {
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
                    .unwrap_or(5)
                    .max(1);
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
                retry_after_secs: 5,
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
            .context("answerCallbackQuery failed")?;
        if !resp.status().is_success() {
            anyhow::bail!("answerCallbackQuery HTTP {}", resp.status());
        }
        Ok(())
    }

    pub async fn get_me(&self) -> Result<TgBotInfo> {
        let url = self.endpoint("getMe");
        let resp = self
            .http
            .get(&url)
            .timeout(SEND_TIMEOUT)
            .send()
            .await
            .context("Telegram getMe request failed")?;
        let status = resp.status();
        let body: TgResponse<TgBotInfo> = resp
            .json()
            .await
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
            .context("Telegram getWebhookInfo request failed")?;
        let status = resp.status();
        let body: TgResponse<TgWebhookInfo> = resp
            .json()
            .await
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
            .context("Telegram deleteWebhook request failed")?;
        if !resp.status().is_success() {
            anyhow::bail!("deleteWebhook HTTP {}", resp.status());
        }
        Ok(())
    }

    pub async fn get_updates(&self, offset: i64, poll_timeout_secs: u64) -> Result<Vec<TgUpdate>> {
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
            .context("Telegram getUpdates request failed")?;

        let status = resp.status();
        let body: TgResponse<Vec<TgUpdate>> = resp
            .json()
            .await
            .with_context(|| format!("invalid getUpdates JSON (HTTP {status})"))?;

        if !body.ok {
            let desc = body.description.unwrap_or_else(|| format!("HTTP {status}"));
            anyhow::bail!("Telegram getUpdates returned ok=false: {desc}");
        }
        Ok(body.result.unwrap_or_default())
    }

    /// Register slash commands for the Telegram Menu button across default, private, and group chats,
    /// and explicitly enable the native Telegram commands Menu button.
    pub async fn set_my_commands(&self) -> Result<()> {
        let url = self.endpoint("setMyCommands");
        let command_list = json!([
            { "command": "menu", "description": "打开快捷操作菜单面板" },
            { "command": "check", "description": "实时检测全链路健康状态（不发测试消息）" },
            { "command": "test", "description": "全链路自检并向目标群发送测试提醒" },
            { "command": "status", "description": "查看运行状态与节点同步" },
            { "command": "stats", "description": "查看监控统计" },
            { "command": "summary", "description": "查看近1h/24h买卖资金汇总与Top5地址" },
            { "command": "recent", "description": "查看最近10笔转账" },
            { "command": "token", "description": "查看当前监控代币信息" },
            { "command": "list", "description": "查看所有监控代币" },
            { "command": "pause", "description": "暂停转账通知" },
            { "command": "resume", "description": "恢复转账通知" },
            { "command": "min", "description": "设置最低提醒数量 (/min 1000 或 /min 0)" },
            { "command": "whale", "description": "设置大额提醒阈值 (/whale 5000)" },
            { "command": "types", "description": "设置通知交易类型 (/types buy,sell 或 all)" },
            { "command": "labels", "description": "查看地址簿（标签/重点盯盘/屏蔽）" },
            { "command": "label", "description": "给地址打标签 (/label 0x地址 备注名)" },
            { "command": "watch", "description": "重点盯盘钱包 (/watch 0x地址 [备注])" },
            { "command": "ignore", "description": "屏蔽地址提醒 (/ignore 0x地址 [备注])" },
            { "command": "backfill", "description": "手动回溯历史区块 (/backfill 500)" },
            { "command": "report", "description": "设置定时简报时间 (/report 09,21 或 off)" },
            { "command": "add", "description": "添加监控代币 (/add 合约地址)" },
            { "command": "remove", "description": "删除监控代币 (/remove 合约地址)" },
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
                .context("setMyCommands failed")?;
            if !resp.status().is_success() {
                anyhow::bail!("setMyCommands HTTP {}", resp.status());
            }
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
            .context("setChatMenuButton failed")?;
        if !menu_resp.status().is_success() {
            anyhow::bail!("setChatMenuButton HTTP {}", menu_resp.status());
        }

        Ok(())
    }
}
