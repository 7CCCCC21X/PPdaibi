use crate::types::{address_key, parse_address};
use alloy_primitives::Address;
use chrono::Utc;
use moka::future::Cache;
use reqwest::Client;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;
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
struct DexPair {
    chain_id: Option<String>,
    pair_address: Option<String>,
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

        Arc::new(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            cache,
            static_dex_pools,
        })
    }

    pub fn static_dex_pools(&self) -> &HashSet<Address> {
        &self.static_dex_pools
    }

    /// Return cached market data immediately if present; otherwise try fetching within `max_wait`.
    /// Never fails or blocks beyond `max_wait`.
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
                // Spawn detached refresh so subsequent events hit the warm cache
                let bg = Arc::clone(self);
                tokio::spawn(async move {
                    let _ = bg.refresh_token(token).await;
                });
                TokenMarketData {
                    price_usd: None,
                    dex_pools: self.static_dex_pools.clone(),
                    primary_pair_url: None,
                    fetched_at: None,
                }
            }
        }
    }

    /// Warm or refresh market data cache for a token.
    pub async fn refresh_token(&self, token: Address) -> TokenMarketData {
        let mut data = TokenMarketData {
            price_usd: None,
            dex_pools: self.static_dex_pools.clone(),
            primary_pair_url: None,
            fetched_at: None,
        };

        let pairs = match self.fetch_dexscreener_pairs(token).await {
            Ok(p) => p,
            Err(e) => {
                debug!(token = %address_key(token), error = %e, "DexScreener price lookup unavailable");
                self.cache.insert(token, data.clone()).await;
                return data;
            }
        };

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
            let liq = pair.liquidity.as_ref().and_then(|l| l.usd).unwrap_or(0.0);
            if let Some(price_str) = &pair.price_usd {
                if let Ok(price) = Decimal::from_str(price_str.trim()) {
                    if price > Decimal::ZERO && liq >= best_liquidity {
                        best_liquidity = liq;
                        data.price_usd = Some(price);
                        data.primary_pair_url = pair.url.clone();
                        data.fetched_at = Some(Utc::now().timestamp());
                    }
                }
            }
        }

        self.cache.insert(token, data.clone()).await;
        data
    }

    async fn fetch_dexscreener_pairs(&self, token: Address) -> anyhow::Result<Vec<DexPair>> {
        let addr_hex = address_key(token);

        // Try v1 BSC-specific endpoint first (faster, cleaner response)
        let v1_url = format!("{}/token-pairs/v1/bsc/{addr_hex}", self.base_url);
        if let Ok(resp) = self.client.get(&v1_url).send().await {
            if resp.status().is_success() {
                if let Ok(pairs) = resp.json::<Vec<DexPair>>().await {
                    if !pairs.is_empty() {
                        return Ok(pairs);
                    }
                }
            }
        }

        // Fallback to legacy `/latest/dex/tokens/{addr}` endpoint
        let legacy_url = format!("{}/latest/dex/tokens/{addr_hex}", self.base_url);
        let resp = self.client.get(&legacy_url).send().await?;
        if !resp.status().is_success() {
            warn!(status = %resp.status(), token = %addr_hex, "DexScreener returned non-200");
            return Ok(Vec::new());
        }
        let parsed: DexScreenerTokenResponse = resp.json().await?;
        Ok(parsed.pairs.unwrap_or_default())
    }
}
