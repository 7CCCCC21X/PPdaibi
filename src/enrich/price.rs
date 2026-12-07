use crate::types::{address_key, parse_address};
use alloy_primitives::Address;
use chrono::Utc;
use moka::future::Cache;
use reqwest::Client;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::{debug, warn};

#[derive(Debug, Clone, Default)]
pub struct TokenMarketData {
    pub price_usd: Option<Decimal>,
    pub dex_pools: HashSet<Address>,
    pub primary_pair_url: Option<String>,
    pub fetched_at: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DexScreenerTokenResponse {
    pairs: Option<Vec<DexPair>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DexToken {
    address: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DexPair {
    chain_id: Option<String>,
    pair_address: Option<String>,
    base_token: Option<DexToken>,
    url: Option<String>,
    price_usd: Option<String>,
    liquidity: Option<DexLiquidity>,
}

#[derive(Debug, Deserialize)]
struct DexLiquidity {
    usd: Option<f64>,
}

pub struct PriceService {
    client: Client,
    base_url: String,
    cache: Cache<Address, TokenMarketData>,
    /// Long-lived last-known-good fallback so transient DexScreener outages never wipe prices/pools
    stale_cache: Cache<Address, TokenMarketData>,
    /// Per-token singleflight locks preventing concurrent cache-miss stampedes
    in_flight: Mutex<HashMap<Address, Arc<tokio::sync::Mutex<()>>>>,
    static_dex_pools: HashSet<Address>,
}

impl PriceService {
    pub fn new(
        base_url: String,
        cache_ttl_secs: u64,
        static_dex_pools: HashSet<Address>,
    ) -> Arc<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(4))
            .connect_timeout(Duration::from_secs(3))
            .user_agent("bsc-token-monitor/0.1")
            .build()
            .expect("failed to build PriceService HTTP client");

        let cache = Cache::builder()
            .max_capacity(512)
            .time_to_live(Duration::from_secs(cache_ttl_secs))
            .build();

        let stale_cache = Cache::builder()
            .max_capacity(512)
            .time_to_live(Duration::from_secs(
                cache_ttl_secs.saturating_mul(20).max(900),
            ))
            .build();

        Arc::new(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            cache,
            stale_cache,
            in_flight: Mutex::new(HashMap::new()),
            static_dex_pools,
        })
    }

    pub fn static_dex_pools(&self) -> &HashSet<Address> {
        &self.static_dex_pools
    }

    fn token_lock(&self, token: Address) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.in_flight.lock().unwrap();
        // Periodically keep the lock map bounded
        if map.len() > 256 {
            map.retain(|_, lock| Arc::strong_count(lock) > 1);
        }
        Arc::clone(
            map.entry(token)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    fn default_market_data(&self) -> TokenMarketData {
        TokenMarketData {
            price_usd: None,
            dex_pools: self.static_dex_pools.clone(),
            primary_pair_url: None,
            fetched_at: None,
        }
    }

    /// Return cached market data immediately if present; otherwise try fetching within `max_wait`
    /// with per-token singleflight deduplication and last-known-good fallback.
    pub async fn get_market_data_bounded(
        self: &Arc<Self>,
        token: Address,
        max_wait: Duration,
    ) -> TokenMarketData {
        if let Some(cached) = self.cache.get(&token).await {
            return cached;
        }

        let this = Arc::clone(self);
        match tokio::time::timeout(max_wait, this.refresh_token(token)).await {
            Ok(data) => data,
            Err(_) => {
                // Only spawn background refresh if no refresh is already running for this token
                let lock = self.token_lock(token);
                if lock.try_lock().is_ok() {
                    let bg = Arc::clone(self);
                    tokio::spawn(async move {
                        let _ = bg.refresh_token(token).await;
                    });
                }
                self.stale_cache
                    .get(&token)
                    .await
                    .unwrap_or_else(|| self.default_market_data())
            }
        }
    }

    /// Warm or refresh market data cache for a token (singleflight-deduplicated).
    pub async fn refresh_token(&self, token: Address) -> TokenMarketData {
        let lock = self.token_lock(token);
        let _guard = lock.lock().await;

        // Re-check cache in case another caller just refreshed while we waited on the lock
        if let Some(cached) = self.cache.get(&token).await {
            return cached;
        }

        let target_hex = address_key(token);
        let pairs = match self.fetch_dexscreener_pairs(token).await {
            Ok(p) => p,
            Err(e) => {
                debug!(token = %target_hex, error = %e, "DexScreener price lookup unavailable");
                // Preserve stale last-known-good price/pools if available (never wipe on transient error!)
                if let Some(stale) = self.stale_cache.get(&token).await {
                    return stale;
                }
                return self.default_market_data();
            }
        };

        let mut data = self.default_market_data();
        let mut best_liquidity = -1.0f64;

        for pair in pairs {
            if pair.chain_id.as_deref() != Some("bsc") {
                continue;
            }
            if let Some(addr_str) = &pair.pair_address {
                if let Ok(addr) = parse_address(addr_str) {
                    data.dex_pools.insert(addr);
                }
            }

            // CRITICAL: DexScreener `priceUsd` is ALWAYS the price of `pair.baseToken`.
            // If our monitored token is the quoteToken (e.g. WBNB/USDT), we MUST NOT use
            // `priceUsd` as the monitored token's price!
            if let Some(base_addr) = pair.base_token.as_ref().and_then(|b| b.address.as_deref()) {
                if !base_addr.eq_ignore_ascii_case(&target_hex) {
                    continue;
                }
            } else {
                continue;
            }

            let liq = pair.liquidity.as_ref().and_then(|l| l.usd).unwrap_or(0.0);
            if !liq.is_finite() || liq < 0.0 {
                continue;
            }
            if let Some(price_str) = &pair.price_usd {
                let s = price_str.trim();
                let parsed = Decimal::from_str(s).or_else(|_| Decimal::from_scientific(s));
                if let Ok(price) = parsed {
                    if price > Decimal::ZERO && liq >= best_liquidity {
                        best_liquidity = liq;
                        data.price_usd = Some(price);
                        data.primary_pair_url = pair.url.clone();
                        data.fetched_at = Some(Utc::now().timestamp());
                    }
                }
            }
        }

        if data.price_usd.is_some() || data.dex_pools.len() > self.static_dex_pools.len() {
            self.stale_cache.insert(token, data.clone()).await;
        }
        self.cache.insert(token, data.clone()).await;
        data
    }

    async fn fetch_dexscreener_pairs(&self, token: Address) -> anyhow::Result<Vec<DexPair>> {
        let addr_hex = address_key(token);

        // Try v1 BSC-specific endpoint first (faster, cleaner response)
        let v1_url = format!("{}/token-pairs/v1/bsc/{addr_hex}", self.base_url);
        match self.client.get(&v1_url).send().await {
            Ok(resp) if resp.status().as_u16() == 429 => {
                anyhow::bail!("DexScreener v1 HTTP 429 rate limited");
            }
            Ok(resp) if resp.status().is_success() => {
                if let Ok(pairs) = resp.json::<Vec<DexPair>>().await {
                    return Ok(pairs);
                }
            }
            Ok(_) | Err(_) => {}
        }

        // Fallback to legacy `/latest/dex/tokens/{addr}` endpoint
        let legacy_url = format!("{}/latest/dex/tokens/{addr_hex}", self.base_url);
        let resp = self
            .client
            .get(&legacy_url)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("{}", e.without_url()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            warn!(status = %status, token = %addr_hex, "DexScreener returned non-200");
            anyhow::bail!("DexScreener HTTP {status}");
        }
        let parsed: DexScreenerTokenResponse = resp
            .json()
            .await
            .map_err(|e| anyhow::anyhow!("{}", e.without_url()))?;
        Ok(parsed.pairs.unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::address;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn test_price_service_verifies_base_token_and_scientific_notation() {
        let usdt = address!("55d398326f99059ff775485246999027b3197955");
        let wbnb = address!("bb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c");
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path(format!("/token-pairs/v1/bsc/{}", address_key(usdt))))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                {
                    "chainId": "bsc",
                    "pairAddress": "0x1111111111111111111111111111111111111111",
                    "baseToken": { "address": format!("{wbnb:#x}") },
                    "priceUsd": "600.00",
                    "liquidity": { "usd": 99999999.0 }
                },
                {
                    "chainId": "bsc",
                    "pairAddress": "0x2222222222222222222222222222222222222222",
                    "baseToken": { "address": format!("{usdt:#x}") },
                    "priceUsd": "1.25e-5",
                    "liquidity": { "usd": 50000.0 }
                }
            ])))
            .mount(&server)
            .await;

        let svc = PriceService::new(server.uri(), 45, HashSet::new());
        let data = svc.refresh_token(usdt).await;
        // Both pools discovered, but price MUST NOT take WBNB's $600!
        assert_eq!(data.dex_pools.len(), 2);
        assert_eq!(
            data.price_usd,
            Some(Decimal::from_str("0.0000125").unwrap())
        );
    }
}
