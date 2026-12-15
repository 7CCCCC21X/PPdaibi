use crate::math::normalize_decimal_string;
use crate::types::parse_token_input_address;
use alloy_primitives::Address;
use anyhow::{bail, Context, Result};
use rust_decimal::Decimal;
use std::collections::HashSet;
use std::fmt;
use std::str::FromStr;
use url::Url;

pub const DEFAULT_TOKEN_ADDRESS: &str = "0x8888cef3923385c7f90ade66d09f41fb16668888";

#[derive(Clone)]
pub struct Config {
    pub telegram_bot_token: String,
    pub telegram_chat_id: String,
    pub telegram_admin_ids: HashSet<i64>,
    pub telegram_api_base_url: String,
    pub dexscreener_api_base_url: String,
    pub bsc_ws_rpc_urls: Vec<String>,
    pub bsc_http_rpc_urls: Vec<String>,
    pub database_url: String,
    pub initial_token_addresses: Vec<Address>,
    /// True when `TOKEN_ADDRESS` env var was explicitly provided (not falling back to default)
    pub token_address_from_env: bool,
    pub min_transfer_amount: String,
    pub ignore_zero_value_transfers: bool,
    pub tz: String,
    pub port: u16,
    pub whale_threshold_usd: Option<Decimal>,
    pub whale_threshold_amount: Option<String>,
    pub backfill_chunk_size: u64,
    pub max_catchup_blocks: u64,
    pub reconcile_interval_secs: u64,
    pub reorg_lookback_blocks: u64,
    pub notify_on_reorg: bool,
    pub enrichment_timeout_ms: u64,
    pub price_cache_ttl_secs: u64,
    pub alert_cooldown_secs: u64,
    pub ws_disconnect_alert_secs: u64,
    pub sync_lag_alert_blocks: u64,
    pub queue_backlog_alert_threshold: i64,
    pub telegram_min_interval_ms: u64,
    pub max_retry_attempts: i32,
    pub retry_on_ambiguous_send: bool,
    pub known_dex_pools: HashSet<Address>,
    /// Optional password/token protecting web dashboard control operations (`WEB_ADMIN_TOKEN`)
    pub web_admin_token: Option<String>,
    /// Optional dedicated Telegram chat/group ID for whale & watched-wallet alert routing (`WHALE_CHAT_ID`)
    pub whale_chat_id: Option<String>,
    /// Optional Beijing-time (UTC+8) hours (0-23) to send scheduled digest reports (`DAILY_REPORT_HOURS`, e.g. "09,21")
    pub daily_report_hours: Vec<u8>,
    /// Days to retain historical `transfer_events` & old dead-letter rows (`EVENT_RETENTION_DAYS`, default 90; 0 disables pruning)
    pub event_retention_days: u64,
}

/// Mask sensitive URL parts (userinfo, query string, long path tokens) for safe logging.
pub fn redact_url(raw: &str) -> String {
    match Url::parse(raw) {
        Ok(u) => {
            let host = u.host_str().unwrap_or("unknown");
            match u.port() {
                Some(p) => format!("{}://{}:{}", u.scheme(), host, p),
                None => format!("{}://{}", u.scheme(), host),
            }
        }
        Err(_) => "<redacted-url>".to_string(),
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("telegram_bot_token", &"<redacted>")
            .field("telegram_chat_id", &self.telegram_chat_id)
            .field("telegram_admin_ids", &self.telegram_admin_ids)
            .field(
                "bsc_ws_rpc_urls",
                &self
                    .bsc_ws_rpc_urls
                    .iter()
                    .map(|u| redact_url(u))
                    .collect::<Vec<_>>(),
            )
            .field(
                "bsc_http_rpc_urls",
                &self
                    .bsc_http_rpc_urls
                    .iter()
                    .map(|u| redact_url(u))
                    .collect::<Vec<_>>(),
            )
            .field("database_url", &redact_url(&self.database_url))
            .field("initial_token_addresses", &self.initial_token_addresses)
            .field("min_transfer_amount", &self.min_transfer_amount)
            .field("tz", &self.tz)
            .field("port", &self.port)
            .field("whale_threshold_usd", &self.whale_threshold_usd)
            .field("whale_threshold_amount", &self.whale_threshold_amount)
            .field(
                "web_admin_token",
                &self.web_admin_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let _ = dotenvy::dotenv();
        Self::from_getter(|key| std::env::var(key).ok())
    }

    pub fn from_getter<F>(get: F) -> Result<Self>
    where
        F: Fn(&str) -> Option<String>,
    {
        let telegram_bot_token = req_non_empty(&get, "TELEGRAM_BOT_TOKEN")?;
        let telegram_chat_id = req_non_empty(&get, "TELEGRAM_CHAT_ID")?;
        let admin_raw = req_non_empty(&get, "TELEGRAM_ADMIN_IDS")?;
        let telegram_admin_ids = parse_admin_ids(&admin_raw)?;
        if telegram_admin_ids.is_empty() {
            bail!("TELEGRAM_ADMIN_IDS must contain at least one valid Telegram numeric user ID");
        }

        let bsc_ws_rpc_urls = parse_url_list(
            get("BSC_WS_RPC_URLS").as_deref().unwrap_or(""),
            &["ws", "wss"],
            "BSC_WS_RPC_URLS",
        )?;
        let http_raw = req_non_empty(&get, "BSC_HTTP_RPC_URLS")?;
        let bsc_http_rpc_urls = parse_url_list(&http_raw, &["http", "https"], "BSC_HTTP_RPC_URLS")?;
        if bsc_http_rpc_urls.is_empty() {
            bail!("BSC_HTTP_RPC_URLS must contain at least one valid HTTP(S) RPC URL");
        }

        let database_url = req_non_empty(&get, "DATABASE_URL")?;
        validate_database_url(&database_url)?;

        let raw_env_token = get("TOKEN_ADDRESS").filter(|s| !s.trim().is_empty());
        let token_address_from_env = raw_env_token.is_some();
        let token_raw = raw_env_token.unwrap_or_else(|| DEFAULT_TOKEN_ADDRESS.to_string());
        let initial_token_addresses = parse_address_list(&token_raw)?;
        if initial_token_addresses.is_empty() {
            bail!("TOKEN_ADDRESS must contain at least one valid BSC contract address");
        }

        let min_raw = get("MIN_TRANSFER_AMOUNT")
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "0".to_string());
        let min_transfer_amount =
            normalize_decimal_string(&min_raw).context("invalid MIN_TRANSFER_AMOUNT")?;

        let ignore_zero_value_transfers = parse_bool(&get, "IGNORE_ZERO_VALUE_TRANSFERS", true)?;
        let tz = get("TZ")
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "Asia/Shanghai".to_string());
        let port = parse_u16(&get, "PORT", 8080)?;

        let telegram_api_base_url = get("TELEGRAM_API_BASE_URL")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "https://api.telegram.org".to_string())
            .trim_end_matches('/')
            .to_string();
        Url::parse(&telegram_api_base_url).context("invalid TELEGRAM_API_BASE_URL")?;

        let dexscreener_api_base_url = get("DEXSCREENER_API_BASE_URL")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "https://api.dexscreener.com".to_string())
            .trim_end_matches('/')
            .to_string();
        Url::parse(&dexscreener_api_base_url).context("invalid DEXSCREENER_API_BASE_URL")?;

        let whale_threshold_usd = match get("WHALE_THRESHOLD_USD") {
            Some(v) => {
                let cleaned: String = v
                    .trim()
                    .trim_start_matches('$')
                    .chars()
                    .filter(|&c| c != ',' && c != '_')
                    .collect();
                if cleaned.is_empty() || cleaned.eq_ignore_ascii_case("off") {
                    None
                } else {
                    let d = Decimal::from_str(&cleaned).context("invalid WHALE_THRESHOLD_USD")?;
                    if d.is_sign_negative() {
                        bail!("WHALE_THRESHOLD_USD must be non-negative");
                    }
                    if d.is_zero() {
                        None
                    } else {
                        Some(d)
                    }
                }
            }
            None => Some(Decimal::from(10_000u64)),
        };

        let whale_threshold_amount = match get("WHALE_THRESHOLD_AMOUNT") {
            Some(v) => {
                let t = v.trim();
                if t.is_empty() || t.eq_ignore_ascii_case("off") {
                    None
                } else {
                    let norm =
                        normalize_decimal_string(t).context("invalid WHALE_THRESHOLD_AMOUNT")?;
                    if norm == "0" {
                        None
                    } else {
                        Some(norm)
                    }
                }
            }
            None => None,
        };

        let backfill_chunk_size = parse_u64(&get, "BACKFILL_CHUNK_SIZE", 200)?.max(1);
        let max_catchup_blocks = parse_u64(&get, "MAX_CATCHUP_BLOCKS", 500_000)?.max(1);
        let reconcile_interval_secs = parse_u64(&get, "RECONCILE_INTERVAL_SECS", 5)?.max(1);
        let reorg_lookback_blocks = parse_u64(&get, "REORG_LOOKBACK_BLOCKS", 24)?;
        let notify_on_reorg = parse_bool(&get, "NOTIFY_ON_REORG", true)?;
        let enrichment_timeout_ms = parse_u64(&get, "ENRICHMENT_TIMEOUT_MS", 900)?.max(100);
        let price_cache_ttl_secs = parse_u64(&get, "PRICE_CACHE_TTL_SECS", 45)?.max(5);
        let alert_cooldown_secs = parse_u64(&get, "ALERT_COOLDOWN_SECS", 300)?.max(10);
        let ws_disconnect_alert_secs = parse_u64(&get, "WS_DISCONNECT_ALERT_SECS", 30)?.max(5);
        let sync_lag_alert_blocks = parse_u64(&get, "SYNC_LAG_ALERT_BLOCKS", 120)?.max(5);
        let queue_backlog_alert_threshold =
            parse_i64(&get, "QUEUE_BACKLOG_ALERT_THRESHOLD", 20)?.max(1);
        let telegram_min_interval_ms = parse_u64(&get, "TELEGRAM_MIN_INTERVAL_MS", 350)?;
        let max_retry_attempts = parse_i32(&get, "MAX_RETRY_ATTEMPTS", 10)?.max(1);
        let retry_on_ambiguous_send = parse_bool(&get, "RETRY_ON_AMBIGUOUS_SEND", true)?;

        let known_dex_pools = match get("KNOWN_DEX_POOLS") {
            Some(raw) if !raw.trim().is_empty() => parse_address_list(&raw)?.into_iter().collect(),
            _ => HashSet::new(),
        };

        let web_admin_token = get("WEB_ADMIN_TOKEN")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let whale_chat_id = get("WHALE_CHAT_ID")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let daily_report_hours = match get("DAILY_REPORT_HOURS") {
            Some(raw) if !raw.trim().is_empty() => crate::types::parse_daily_report_hours(&raw)
                .context("invalid DAILY_REPORT_HOURS")?,
            _ => Vec::new(),
        };

        let event_retention_days = parse_u64(&get, "EVENT_RETENTION_DAYS", 90)?;

        Ok(Self {
            telegram_bot_token,
            telegram_chat_id,
            telegram_admin_ids,
            telegram_api_base_url,
            dexscreener_api_base_url,
            bsc_ws_rpc_urls,
            bsc_http_rpc_urls,
            database_url,
            initial_token_addresses,
            token_address_from_env,
            min_transfer_amount,
            ignore_zero_value_transfers,
            tz,
            port,
            whale_threshold_usd,
            whale_threshold_amount,
            backfill_chunk_size,
            max_catchup_blocks,
            reconcile_interval_secs,
            reorg_lookback_blocks,
            notify_on_reorg,
            enrichment_timeout_ms,
            price_cache_ttl_secs,
            alert_cooldown_secs,
            ws_disconnect_alert_secs,
            sync_lag_alert_blocks,
            queue_backlog_alert_threshold,
            telegram_min_interval_ms,
            max_retry_attempts,
            retry_on_ambiguous_send,
            known_dex_pools,
            web_admin_token,
            whale_chat_id,
            daily_report_hours,
            event_retention_days,
        })
    }
}

fn req_non_empty<F: Fn(&str) -> Option<String>>(get: &F, key: &str) -> Result<String> {
    let v = get(key)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .with_context(|| format!("missing required environment variable {key}"))?;
    Ok(v)
}

fn parse_admin_ids(raw: &str) -> Result<HashSet<i64>> {
    let mut set = HashSet::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let id = trimmed.parse::<i64>().with_context(|| {
            format!("invalid Telegram user ID in TELEGRAM_ADMIN_IDS: {trimmed}")
        })?;
        set.insert(id);
    }
    Ok(set)
}

fn parse_url_list(raw: &str, allowed_schemes: &[&str], name: &str) -> Result<Vec<String>> {
    let mut urls = Vec::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed = Url::parse(trimmed).with_context(|| format!("invalid URL in {name}"))?;
        if !allowed_schemes.contains(&parsed.scheme()) {
            bail!(
                "unsupported URL scheme '{}' in {name}; expected one of {:?}",
                parsed.scheme(),
                allowed_schemes
            );
        }
        urls.push(trimmed.to_string());
    }
    Ok(urls)
}

fn parse_address_list(raw: &str) -> Result<Vec<Address>> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        let addr = parse_token_input_address(trimmed)?;
        if seen.insert(addr) {
            out.push(addr);
        }
    }
    Ok(out)
}

fn validate_database_url(url: &str) -> Result<()> {
    if url.starts_with("postgres://")
        || url.starts_with("postgresql://")
        || url.starts_with("sqlite:")
    {
        Ok(())
    } else {
        bail!("DATABASE_URL must start with postgres://, postgresql://, or sqlite:")
    }
}

fn parse_bool<F: Fn(&str) -> Option<String>>(get: &F, key: &str, default: bool) -> Result<bool> {
    match get(key).filter(|s| !s.trim().is_empty()) {
        None => Ok(default),
        Some(v) => match v.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => Ok(true),
            "false" | "0" | "no" | "off" => Ok(false),
            other => bail!("invalid boolean value for {key}: {other}"),
        },
    }
}

fn parse_u16<F: Fn(&str) -> Option<String>>(get: &F, key: &str, default: u16) -> Result<u16> {
    match get(key).filter(|s| !s.trim().is_empty()) {
        None => Ok(default),
        Some(v) => v.trim().parse().with_context(|| format!("invalid {key}")),
    }
}

fn parse_u64<F: Fn(&str) -> Option<String>>(get: &F, key: &str, default: u64) -> Result<u64> {
    match get(key).filter(|s| !s.trim().is_empty()) {
        None => Ok(default),
        Some(v) => v.trim().parse().with_context(|| format!("invalid {key}")),
    }
}

fn parse_i64<F: Fn(&str) -> Option<String>>(get: &F, key: &str, default: i64) -> Result<i64> {
    match get(key).filter(|s| !s.trim().is_empty()) {
        None => Ok(default),
        Some(v) => v.trim().parse().with_context(|| format!("invalid {key}")),
    }
}

fn parse_i32<F: Fn(&str) -> Option<String>>(get: &F, key: &str, default: i32) -> Result<i32> {
    match get(key).filter(|s| !s.trim().is_empty()) {
        None => Ok(default),
        Some(v) => v.trim().parse().with_context(|| format!("invalid {key}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn test_config_parsing_and_redaction() {
        let mut env = HashMap::new();
        env.insert("TELEGRAM_BOT_TOKEN", "123456:SUPER_SECRET_TOKEN");
        env.insert("TELEGRAM_CHAT_ID", "-1001234567890");
        env.insert("TELEGRAM_ADMIN_IDS", "111, 222");
        env.insert("BSC_WS_RPC_URLS", "wss://bsc-rpc.publicnode.com/secret-key");
        env.insert(
            "BSC_HTTP_RPC_URLS",
            "https://bsc-rpc.publicnode.com/api-key",
        );
        env.insert("DATABASE_URL", "postgres://user:secretpass@host:5432/db");

        let cfg = Config::from_getter(|k| env.get(k).map(|v| v.to_string())).unwrap();
        assert_eq!(cfg.initial_token_addresses.len(), 1);
        assert_eq!(cfg.min_transfer_amount, "0");
        assert!(cfg.telegram_admin_ids.contains(&111));
        assert!(cfg.telegram_admin_ids.contains(&222));

        let debug_str = format!("{cfg:?}");
        assert!(!debug_str.contains("SUPER_SECRET_TOKEN"));
        assert!(!debug_str.contains("secretpass"));
        assert!(!debug_str.contains("secret-key"));
        assert!(!debug_str.contains("api-key"));
    }

    #[test]
    fn test_config_rejects_missing_admins() {
        let mut env = HashMap::new();
        env.insert("TELEGRAM_BOT_TOKEN", "tok");
        env.insert("TELEGRAM_CHAT_ID", "123");
        env.insert("BSC_HTTP_RPC_URLS", "https://bsc-rpc.publicnode.com");
        env.insert("DATABASE_URL", "sqlite::memory:");
        assert!(Config::from_getter(|k| env.get(k).map(|v| v.to_string())).is_err());
    }
}
