pub mod classifier;
pub mod price;

use crate::enrich::classifier::classify_transfer;
use crate::enrich::price::{PriceService, TokenMarketData};
use crate::math::{compute_usd_value, format_token_amount};
use crate::rpc::http::HttpRpcPool;
use crate::types::{
    decode_abi_u256, encode_balance_of, parse_hex_u64, MonitoredToken, ParsedTransferLog,
    RpcBlockHeader, RpcReceipt, TransferType, DEAD_ADDRESS, ZERO_ADDRESS,
};
use alloy_primitives::{Address, B256, U256};
use chrono::Utc;
use moka::future::Cache;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::debug;

#[derive(Debug, Clone)]
pub struct EnrichedTransfer {
    pub transfer_type: TransferType,
    pub block_timestamp: i64,
    pub usd_value: Option<Decimal>,
    pub from_balance_formatted: Option<String>,
    pub to_balance_formatted: Option<String>,
    pub price_usd: Option<Decimal>,
}

pub struct EnrichmentService {
    http_pool: Arc<HttpRpcPool>,
    price_service: Arc<PriceService>,
    timeout: Duration,
    receipt_cache: Cache<B256, RpcReceipt>,
}

impl EnrichmentService {
    pub fn new(
        http_pool: Arc<HttpRpcPool>,
        price_service: Arc<PriceService>,
        timeout_ms: u64,
    ) -> Arc<Self> {
        let receipt_cache = Cache::builder()
            .max_capacity(2_048)
            .time_to_live(Duration::from_secs(300))
            .build();
        Arc::new(Self {
            http_pool,
            price_service,
            timeout: Duration::from_millis(timeout_ms),
            receipt_cache,
        })
    }

    pub fn price_service(&self) -> &Arc<PriceService> {
        &self.price_service
    }

    /// Enrich a transfer event with balances, USD valuation, block timestamp, and transfer type.
    /// Strictly bounded by `self.timeout`; partial or total RPC/API failures degrade gracefully
    /// and never fail or block the core alert.
    pub async fn enrich(
        &self,
        log: &ParsedTransferLog,
        token: &MonitoredToken,
    ) -> EnrichedTransfer {
        let started = Instant::now();
        let fallback_ts = (log.detected_at_ms / 1000).max(Utc::now().timestamp() - 5);

        let is_mint = log.from == ZERO_ADDRESS;
        let is_burn = log.to == ZERO_ADDRESS || log.to == DEAD_ADDRESS;

        // Check caches first to minimize RPC requests
        let cached_block_ts = match log.block_timestamp {
            Some(ts) => Some(ts as i64),
            None => self
                .http_pool
                .get_cached_block(log.block_number)
                .await
                .and_then(|h| parse_hex_u64(&h.timestamp).ok())
                .map(|v| v as i64),
        };

        let cached_receipt = if is_mint || is_burn {
            None
        } else {
            self.receipt_cache.get(&log.tx_hash).await
        };

        // Run price lookup + single JSON-RPC batch call concurrently within strict timeout budget
        let price_fut = self
            .price_service
            .get_market_data_bounded(log.token_address, self.timeout / 2);

        let rpc_fut = self.fetch_onchain_batch(
            log,
            !is_mint,
            log.to != ZERO_ADDRESS,
            !is_mint && !is_burn && cached_receipt.is_none(),
            cached_block_ts.is_none(),
        );

        let (market_data, rpc_batch) = tokio::join!(price_fut, rpc_fut);

        let block_timestamp = cached_block_ts
            .or(rpc_batch.block_timestamp)
            .unwrap_or(fallback_ts);

        let receipt = cached_receipt.or(rpc_batch.receipt);

        // Determine if EOA check is needed for classification when receipt has no direct token call
        // and no Swap/LP/known-pool signal (skips 2 wasted eth_getCode RPCs on every DEX trade).
        let mut from_is_contract = None;
        let mut to_is_contract = None;
        if !is_mint && !is_burn {
            let preliminary = classify_transfer(
                log.token_address,
                log.from,
                log.to,
                receipt.as_ref(),
                &market_data.dex_pools,
                None,
                None,
            );
            let need_code_check = preliminary == TransferType::Unknown && receipt.is_some();
            if need_code_check {
                let remaining = self.timeout.saturating_sub(started.elapsed());
                if remaining >= Duration::from_millis(120) {
                    if let Ok((fc, tc)) = tokio::time::timeout(remaining, async {
                        tokio::join!(
                            self.http_pool.is_contract(log.from, Some(remaining)),
                            self.http_pool.is_contract(log.to, Some(remaining))
                        )
                    })
                    .await
                    {
                        from_is_contract = fc.ok();
                        to_is_contract = tc.ok();
                    }
                }
            }
        }

        let transfer_type = classify_transfer(
            log.token_address,
            log.from,
            log.to,
            receipt.as_ref(),
            &market_data.dex_pools,
            from_is_contract,
            to_is_contract,
        );

        let usd_value = market_data
            .price_usd
            .and_then(|p| compute_usd_value(log.amount, token.decimals, p));

        let from_balance_formatted = if is_mint {
            Some("0 (铸造源)".to_string())
        } else {
            rpc_batch
                .from_balance
                .map(|b| format_token_amount(b, token.decimals))
        };

        let to_balance_formatted = if log.to == ZERO_ADDRESS {
            Some("0 (销毁地址)".to_string())
        } else {
            rpc_batch
                .to_balance
                .map(|b| format_token_amount(b, token.decimals))
        };

        EnrichedTransfer {
            transfer_type,
            block_timestamp,
            usd_value,
            from_balance_formatted,
            to_balance_formatted,
            price_usd: market_data.price_usd,
        }
    }

    pub async fn get_market_data(&self, token: Address) -> TokenMarketData {
        self.price_service
            .get_market_data_bounded(token, Duration::from_millis(1500))
            .await
    }

    async fn fetch_onchain_batch(
        &self,
        log: &ParsedTransferLog,
        fetch_from_bal: bool,
        fetch_to_bal: bool,
        fetch_receipt: bool,
        fetch_block: bool,
    ) -> BatchEnrichResult {
        let mut calls: Vec<(&'static str, Value)> = Vec::with_capacity(4);
        let mut from_idx = None;
        let mut to_idx = None;
        let mut rcpt_idx = None;
        let mut block_idx = None;

        let token_hex = format!("{:#x}", log.token_address);

        if fetch_from_bal {
            from_idx = Some(calls.len());
            calls.push((
                "eth_call",
                json!([{ "to": token_hex, "data": encode_balance_of(log.from) }, "latest"]),
            ));
        }
        if fetch_to_bal {
            to_idx = Some(calls.len());
            calls.push((
                "eth_call",
                json!([{ "to": token_hex, "data": encode_balance_of(log.to) }, "latest"]),
            ));
        }
        if fetch_receipt {
            rcpt_idx = Some(calls.len());
            calls.push((
                "eth_getTransactionReceipt",
                json!([format!("{:#x}", log.tx_hash)]),
            ));
        }
        if fetch_block {
            block_idx = Some(calls.len());
            calls.push((
                "eth_getBlockByNumber",
                json!([format!("0x{:x}", log.block_number), false]),
            ));
        }

        if calls.is_empty() {
            return BatchEnrichResult::default();
        }

        let batch_res = match tokio::time::timeout(
            self.timeout,
            self.http_pool.batch_call(&calls, Some(self.timeout)),
        )
        .await
        {
            Ok(Ok(items)) => items,
            Ok(Err(e)) => {
                debug!(tx = %format!("{:#x}", log.tx_hash), error = %e, "Enrichment batch RPC failed; continuing without optional fields");
                return BatchEnrichResult::default();
            }
            Err(_) => {
                debug!(tx = %format!("{:#x}", log.tx_hash), "Enrichment batch RPC timed out; continuing without optional fields");
                return BatchEnrichResult::default();
            }
        };

        let mut out = BatchEnrichResult::default();

        if let Some(i) = from_idx {
            if let Some(Ok(val)) = batch_res.get(i) {
                out.from_balance = val.as_str().and_then(|s| decode_abi_u256(s).ok());
            }
        }
        if let Some(i) = to_idx {
            if let Some(Ok(val)) = batch_res.get(i) {
                out.to_balance = val.as_str().and_then(|s| decode_abi_u256(s).ok());
            }
        }
        if let Some(i) = rcpt_idx {
            if let Some(Ok(val)) = batch_res.get(i) {
                if !val.is_null() {
                    if let Ok(rcpt) = serde_json::from_value::<RpcReceipt>(val.clone()) {
                        self.receipt_cache.insert(log.tx_hash, rcpt.clone()).await;
                        out.receipt = Some(rcpt);
                    }
                }
            }
        }
        if let Some(i) = block_idx {
            if let Some(Ok(val)) = batch_res.get(i) {
                if !val.is_null() {
                    if let Ok(header) = serde_json::from_value::<RpcBlockHeader>(val.clone()) {
                        out.block_timestamp =
                            parse_hex_u64(&header.timestamp).ok().map(|v| v as i64);
                        self.http_pool.cache_block_header(header).await;
                    }
                }
            }
        }

        out
    }
}

#[derive(Default)]
struct BatchEnrichResult {
    from_balance: Option<U256>,
    to_balance: Option<U256>,
    receipt: Option<RpcReceipt>,
    block_timestamp: Option<i64>,
}
