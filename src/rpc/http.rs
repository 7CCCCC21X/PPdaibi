use crate::config::redact_url;
use crate::types::{
    address_checksum, address_key, decode_abi_string, decode_abi_u256, decode_abi_u8,
    encode_balance_of, parse_hex_u64, parse_transfer_log, EventSource, MonitoredToken,
    ParsedTransferLog, RpcBlockHeader, RpcLog, RpcReceipt, BSC_CHAIN_ID, ERC20_DECIMALS_SELECTOR,
    ERC20_NAME_SELECTOR, ERC20_SYMBOL_SELECTOR, TRANSFER_EVENT_TOPIC,
};
use alloy_primitives::{Address, B256, U256};
use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use moka::future::Cache;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tracing::{debug, warn};

const RPC_REQUEST_TIMEOUT: Duration = Duration::from_secs(12);
const NODE_BASE_COOLDOWN_SECS: u64 = 15;
const NODE_MAX_COOLDOWN_SECS: u64 = 180;
const LOGS_NODE_COOLDOWN_SECS: u64 = 60;
const BATCH_DISABLED_COOLDOWN_SECS: u64 = 300;

fn sanitize_reqwest_err(e: reqwest::Error) -> String {
    e.without_url().to_string()
}

#[derive(Debug, Clone)]
pub struct HttpNodeStatus {
    pub url_redacted: String,
    pub healthy: bool,
    pub consecutive_failures: u32,
    pub last_latency_ms: Option<u64>,
    pub last_error: Option<String>,
}

struct HttpEndpoint {
    url: String,
    url_redacted: String,
    state: RwLock<EndpointHealth>,
}

#[derive(Default)]
struct EndpointHealth {
    consecutive_failures: u32,
    cooldown_until: Option<Instant>,
    logs_cooldown_until: Option<Instant>,
    batch_disabled_until: Option<Instant>,
    last_latency_ms: Option<u64>,
    last_error: Option<String>,
}

impl HttpEndpoint {
    fn is_available(&self, for_logs: bool, for_batch: bool) -> bool {
        let now = Instant::now();
        let st = self.state.read().unwrap();
        if let Some(until) = st.cooldown_until {
            if now < until {
                return false;
            }
        }
        if for_logs {
            if let Some(until) = st.logs_cooldown_until {
                if now < until {
                    return false;
                }
            }
        }
        if for_batch {
            if let Some(until) = st.batch_disabled_until {
                if now < until {
                    return false;
                }
            }
        }
        true
    }

    fn record_success(&self, latency_ms: u64) {
        let mut st = self.state.write().unwrap();
        st.consecutive_failures = 0;
        st.cooldown_until = None;
        st.last_latency_ms = Some(latency_ms);
        st.last_error = None;
    }

    fn record_batch_unsupported(&self, err: &str) {
        let mut st = self.state.write().unwrap();
        st.batch_disabled_until =
            Some(Instant::now() + Duration::from_secs(BATCH_DISABLED_COOLDOWN_SECS));
        st.last_error = Some(err.chars().take(180).collect());
    }

    fn record_failure(&self, err: &str, logs_only: bool, min_cooldown_secs: Option<u64>) {
        let mut st = self.state.write().unwrap();
        st.last_error = Some(err.chars().take(180).collect());
        if logs_only {
            st.logs_cooldown_until =
                Some(Instant::now() + Duration::from_secs(LOGS_NODE_COOLDOWN_SECS));
        } else {
            st.consecutive_failures = st.consecutive_failures.saturating_add(1);
            if st.consecutive_failures >= 2 || min_cooldown_secs.is_some() {
                let shift = st.consecutive_failures.saturating_sub(2).min(4);
                let exp_secs =
                    (NODE_BASE_COOLDOWN_SECS * (1u64 << shift)).min(NODE_MAX_COOLDOWN_SECS);
                let secs = min_cooldown_secs
                    .map(|m| m.clamp(5, NODE_MAX_COOLDOWN_SECS).max(exp_secs))
                    .unwrap_or(exp_secs);
                st.cooldown_until = Some(Instant::now() + Duration::from_secs(secs));
            }
        }
    }

    fn status(&self) -> HttpNodeStatus {
        let st = self.state.read().unwrap();
        let now = Instant::now();
        let cooling = st.cooldown_until.map(|u| now < u).unwrap_or(false);
        HttpNodeStatus {
            url_redacted: self.url_redacted.clone(),
            healthy: !cooling && st.consecutive_failures < 2,
            consecutive_failures: st.consecutive_failures,
            last_latency_ms: st.last_latency_ms,
            last_error: st.last_error.clone(),
        }
    }
}

#[derive(Debug, Serialize)]
struct JsonRpcRequest<'a> {
    jsonrpc: &'static str,
    method: &'a str,
    params: Value,
    id: u64,
}

#[derive(Debug, Deserialize, Clone)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
}

#[derive(Debug, thiserror::Error)]
pub enum RpcCallError {
    #[error("RPC range/limit exceeded ({code}): {message}")]
    RangeLimitExceeded { code: i64, message: String },
    #[error("RPC rate limited: {message}")]
    RateLimited {
        retry_after_secs: Option<u64>,
        message: String,
    },
    #[error("RPC error ({code}): {message}")]
    JsonRpc { code: i64, message: String },
    #[error("HTTP/transport error: {0}")]
    Transport(String),
}

impl RpcCallError {
    pub fn is_range_or_limit_error(&self) -> bool {
        matches!(self, RpcCallError::RangeLimitExceeded { .. })
    }

    pub fn rate_limit_retry_secs(&self) -> Option<u64> {
        match self {
            RpcCallError::RateLimited {
                retry_after_secs, ..
            } => Some(retry_after_secs.unwrap_or(15)),
            _ => None,
        }
    }
}

fn classify_rpc_error(err: JsonRpcError) -> RpcCallError {
    let lower = err.message.to_ascii_lowercase();
    if lower.contains("too many requests")
        || lower.contains("rate limit")
        || lower.contains("credits")
        || lower.contains("compute units")
    {
        RpcCallError::RateLimited {
            retry_after_secs: Some(15),
            message: format!("({}) {}", err.code, err.message),
        }
    } else if err.code == -32005
        || lower.contains("limit exceeded")
        || lower.contains("block range")
        || lower.contains("too many results")
        || lower.contains("query returned more than")
        || lower.contains("response size exceeded")
        || lower.contains("range is too wide")
    {
        RpcCallError::RangeLimitExceeded {
            code: err.code,
            message: err.message,
        }
    } else {
        RpcCallError::JsonRpc {
            code: err.code,
            message: err.message,
        }
    }
}

fn parse_jsonrpc_object(
    val: Value,
    expected_id: Option<u64>,
) -> std::result::Result<(Option<u64>, std::result::Result<Value, RpcCallError>), RpcCallError> {
    let obj = val
        .as_object()
        .ok_or_else(|| RpcCallError::Transport("non-object JSON-RPC response".to_string()))?;

    let resp_id = obj.get("id").and_then(|v| v.as_u64());
    if let (Some(exp), Some(got)) = (expected_id, resp_id) {
        if exp != got {
            return Err(RpcCallError::Transport(format!(
                "JSON-RPC id mismatch (expected {exp}, got {got})"
            )));
        }
    }

    if let Some(err_val) = obj.get("error").filter(|v| !v.is_null()) {
        let err: JsonRpcError =
            serde_json::from_value(err_val.clone()).unwrap_or_else(|_| JsonRpcError {
                code: -32000,
                message: err_val.to_string(),
            });
        return Ok((resp_id, Err(classify_rpc_error(err))));
    }

    if let Some(result_val) = obj.get("result") {
        return Ok((resp_id, Ok(result_val.clone())));
    }

    Err(RpcCallError::Transport(
        "malformed JSON-RPC response missing both result and error".to_string(),
    ))
}

pub struct HttpRpcPool {
    client: Client,
    endpoints: Vec<HttpEndpoint>,
    next_index: AtomicUsize,
    req_id: AtomicU64,
    /// Bounded cache of block headers keyed by block number (avoids duplicate getBlockByNumber)
    block_cache: Cache<u64, RpcBlockHeader>,
    /// Bounded cache of whether an address has deployed bytecode (`true` = contract, `false` = EOA)
    contract_cache: Cache<Address, bool>,
}

impl HttpRpcPool {
    pub fn new(urls: Vec<String>) -> Result<Arc<Self>> {
        if urls.is_empty() {
            bail!("HttpRpcPool requires at least one HTTP RPC URL");
        }
        let client = Client::builder()
            .timeout(RPC_REQUEST_TIMEOUT)
            .connect_timeout(Duration::from_secs(6))
            .pool_max_idle_per_host(8)
            .user_agent("bsc-token-monitor/0.1")
            .build()
            .context("failed to build HTTP RPC client")?;

        let endpoints = urls
            .into_iter()
            .map(|url| {
                let url_redacted = redact_url(&url);
                HttpEndpoint {
                    url,
                    url_redacted,
                    state: RwLock::new(EndpointHealth::default()),
                }
            })
            .collect();

        let block_cache = Cache::builder()
            .max_capacity(4_096)
            .time_to_live(Duration::from_secs(600))
            .build();
        let contract_cache = Cache::builder()
            .max_capacity(20_000)
            .time_to_live(Duration::from_secs(3_600))
            .build();

        Ok(Arc::new(Self {
            client,
            endpoints,
            next_index: AtomicUsize::new(0),
            req_id: AtomicU64::new(1),
            block_cache,
            contract_cache,
        }))
    }

    pub fn node_statuses(&self) -> Vec<HttpNodeStatus> {
        self.endpoints.iter().map(|e| e.status()).collect()
    }

    /// Matches `status().healthy` so watchdog alerts never flap when cooldowns expire before a real probe succeeds.
    pub fn healthy_count(&self) -> usize {
        self.endpoints.iter().filter(|e| e.status().healthy).count()
    }

    pub fn total_count(&self) -> usize {
        self.endpoints.len()
    }

    /// Cache a block header received from WebSocket `newHeads` to eliminate redundant HTTP calls.
    pub async fn cache_block_header(&self, header: RpcBlockHeader) {
        if let Ok(num) = parse_hex_u64(&header.number) {
            self.block_cache.insert(num, header).await;
        }
    }

    pub async fn get_cached_block(&self, block_number: u64) -> Option<RpcBlockHeader> {
        self.block_cache.get(&block_number).await
    }

    fn candidate_indices(&self, for_logs: bool, for_batch: bool) -> Vec<usize> {
        let len = self.endpoints.len();
        let start = self.next_index.fetch_add(1, Ordering::Relaxed) % len;
        let mut available = Vec::with_capacity(len);
        let mut fallback = Vec::new();
        for offset in 0..len {
            let idx = (start + offset) % len;
            if self.endpoints[idx].is_available(for_logs, for_batch) {
                available.push(idx);
            } else {
                fallback.push(idx);
            }
        }
        // Always include cooling endpoints as last resort so total outage still tries to recover
        available.extend(fallback);
        available
    }

    async fn call_single_endpoint(
        &self,
        ep: &HttpEndpoint,
        method: &str,
        params: Value,
        timeout_override: Option<Duration>,
    ) -> std::result::Result<Value, RpcCallError> {
        let id = self.req_id.fetch_add(1, Ordering::Relaxed);
        let payload = JsonRpcRequest {
            jsonrpc: "2.0",
            method,
            params,
            id,
        };
        let started = Instant::now();
        let mut req = self.client.post(&ep.url).json(&payload);
        if let Some(t) = timeout_override {
            req = req.timeout(t);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| RpcCallError::Transport(sanitize_reqwest_err(e)))?;

        let status = resp.status();
        if status.as_u16() == 429 {
            let retry_after = resp
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok());
            return Err(RpcCallError::RateLimited {
                retry_after_secs: retry_after,
                message: "HTTP 429 Too Many Requests".to_string(),
            });
        }
        if !status.is_success() {
            return Err(RpcCallError::Transport(format!("HTTP {status}")));
        }

        let raw_val: Value = resp.json().await.map_err(|e| {
            RpcCallError::Transport(format!(
                "invalid JSON-RPC response: {}",
                sanitize_reqwest_err(e)
            ))
        })?;

        let elapsed = started.elapsed().as_millis() as u64;
        let (_, outcome) = parse_jsonrpc_object(raw_val, Some(id))?;
        match outcome {
            Ok(res) => {
                ep.record_success(elapsed);
                Ok(res)
            }
            Err(rpc_err) => Err(rpc_err),
        }
    }

    /// Call a JSON-RPC method with automatic multi-node failover.
    pub async fn call(&self, method: &str, params: Value) -> Result<Value> {
        self.call_with_options(method, params, method == "eth_getLogs", None)
            .await
            .map_err(|e| anyhow!("{e}"))
    }

    async fn call_with_options(
        &self,
        method: &str,
        params: Value,
        for_logs: bool,
        total_budget: Option<Duration>,
    ) -> std::result::Result<Value, RpcCallError> {
        let candidates = self.candidate_indices(for_logs, false);
        let mut last_err = RpcCallError::Transport("no RPC endpoints configured".to_string());
        let deadline = total_budget.map(|d| Instant::now() + d);

        for (pos, idx) in candidates.iter().copied().enumerate() {
            let ep = &self.endpoints[idx];
            let per_ep_timeout = if let Some(dl) = deadline {
                let rem = dl.saturating_duration_since(Instant::now());
                if rem < Duration::from_millis(60) {
                    break;
                }
                let remaining_nodes = (candidates.len() - pos).max(1) as u32;
                let share = rem / remaining_nodes;
                Some(share.max(Duration::from_millis(250)).min(rem))
            } else {
                None
            };

            match self
                .call_single_endpoint(ep, method, params.clone(), per_ep_timeout)
                .await
            {
                Ok(val) => return Ok(val),
                Err(e) => {
                    let logs_only = for_logs && e.is_range_or_limit_error();
                    let min_cd = e.rate_limit_retry_secs();
                    ep.record_failure(&e.to_string(), logs_only, min_cd);
                    warn!(
                        endpoint = %ep.url_redacted,
                        method,
                        error = %e,
                        "HTTP RPC call failed; failing over to next endpoint"
                    );
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }

    /// Execute a JSON-RPC batch request against a single healthy endpoint (with failover).
    /// Returns results aligned 1:1 with input calls.
    pub async fn batch_call(
        &self,
        calls: &[(&str, Value)],
        total_budget: Option<Duration>,
    ) -> Result<Vec<std::result::Result<Value, String>>> {
        if calls.is_empty() {
            return Ok(Vec::new());
        }
        let candidates = self.candidate_indices(false, true);
        let mut last_err = anyhow!("no RPC endpoints configured");
        let deadline = total_budget.map(|d| Instant::now() + d);

        for (pos, idx) in candidates.iter().copied().enumerate() {
            let ep = &self.endpoints[idx];
            let per_ep_timeout = if let Some(dl) = deadline {
                let rem = dl.saturating_duration_since(Instant::now());
                if rem < Duration::from_millis(80) {
                    break;
                }
                let remaining_nodes = (candidates.len() - pos).max(1) as u32;
                let share = rem / remaining_nodes;
                Some(share.max(Duration::from_millis(300)).min(rem))
            } else {
                None
            };

            let base_id = self.req_id.fetch_add(calls.len() as u64, Ordering::Relaxed);
            let payload: Vec<JsonRpcRequest<'_>> = calls
                .iter()
                .enumerate()
                .map(|(i, (m, p))| JsonRpcRequest {
                    jsonrpc: "2.0",
                    method: m,
                    params: p.clone(),
                    id: base_id + i as u64,
                })
                .collect();

            let started = Instant::now();
            let mut req = self.client.post(&ep.url).json(&payload);
            if let Some(t) = per_ep_timeout {
                req = req.timeout(t);
            }
            match req.send().await {
                Ok(resp) if resp.status().as_u16() == 429 => {
                    let retry_after = resp
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .unwrap_or(15);
                    let msg = "HTTP 429 Too Many Requests".to_string();
                    ep.record_failure(&msg, false, Some(retry_after));
                    last_err = anyhow!(msg);
                }
                Ok(resp) if resp.status().as_u16() == 400 => {
                    // Many public BSC gateways reject JSON-RPC batch arrays with HTTP 400;
                    // disable batching for this node without poisoning single-call health.
                    let msg = "HTTP 400 (batch RPC unsupported)".to_string();
                    ep.record_batch_unsupported(&msg);
                    last_err = anyhow!(msg);
                }
                Ok(resp) if resp.status().is_success() => match resp.json::<Value>().await {
                    Ok(Value::Array(items)) if !items.is_empty() => {
                        let elapsed = started.elapsed().as_millis() as u64;
                        let mut aligned: Vec<std::result::Result<Value, String>> = (0..calls.len())
                            .map(|_| Err("missing batch response item".to_string()))
                            .collect();
                        let mut any_ok = false;
                        let mut matched = 0usize;
                        for raw_item in items {
                            if let Ok((Some(id_val), outcome)) =
                                parse_jsonrpc_object(raw_item, None)
                            {
                                if id_val >= base_id && (id_val - base_id) < calls.len() as u64 {
                                    let slot = (id_val - base_id) as usize;
                                    matched += 1;
                                    aligned[slot] = match outcome {
                                        Ok(v) => {
                                            any_ok = true;
                                            Ok(v)
                                        }
                                        Err(err) => Err(err.to_string()),
                                    };
                                }
                            }
                        }
                        if matched == 0 || !any_ok {
                            let msg = aligned
                                .iter()
                                .find_map(|r| r.as_ref().err().cloned())
                                .unwrap_or_else(|| "all batch items failed".to_string());
                            ep.record_failure(&msg, false, None);
                            last_err = anyhow!(msg);
                            continue;
                        }
                        ep.record_success(elapsed);
                        return Ok(aligned);
                    }
                    Ok(_) => {
                        let msg = "endpoint returned non-array or empty batch response".to_string();
                        ep.record_batch_unsupported(&msg);
                        last_err = anyhow!(msg);
                    }
                    Err(e) => {
                        let msg = format!("batch JSON decode error: {}", sanitize_reqwest_err(e));
                        ep.record_failure(&msg, false, None);
                        last_err = anyhow!(msg);
                    }
                },
                Ok(resp) => {
                    let msg = format!("HTTP {}", resp.status());
                    ep.record_failure(&msg, false, None);
                    last_err = anyhow!(msg);
                }
                Err(e) => {
                    let msg = sanitize_reqwest_err(e);
                    ep.record_failure(&msg, false, None);
                    last_err = anyhow!(msg);
                }
            }
        }
        Err(last_err)
    }

    pub async fn verify_bsc_chain_id(&self) -> Result<u64> {
        let val = self.call("eth_chainId", json!([])).await?;
        let hex_str = val
            .as_str()
            .ok_or_else(|| anyhow!("eth_chainId returned non-string: {val}"))?;
        let chain_id = parse_hex_u64(hex_str)?;
        if chain_id != BSC_CHAIN_ID {
            bail!("RPC returned chain_id={chain_id}, expected BSC mainnet ({BSC_CHAIN_ID})");
        }
        Ok(chain_id)
    }

    pub async fn get_block_number(&self) -> Result<u64> {
        let val = self.call("eth_blockNumber", json!([])).await?;
        let hex_str = val
            .as_str()
            .ok_or_else(|| anyhow!("eth_blockNumber returned non-string"))?;
        parse_hex_u64(hex_str)
    }

    pub async fn get_block_header(&self, block_number: u64) -> Result<Option<RpcBlockHeader>> {
        if let Some(cached) = self.block_cache.get(&block_number).await {
            return Ok(Some(cached));
        }
        self.get_block_header_fresh(block_number).await
    }

    /// Always fetches block header directly from RPC (bypasses cache) for canonical reorg checks.
    pub async fn get_block_header_fresh(
        &self,
        block_number: u64,
    ) -> Result<Option<RpcBlockHeader>> {
        let val = self
            .call(
                "eth_getBlockByNumber",
                json!([format!("0x{block_number:x}"), false]),
            )
            .await?;
        if val.is_null() {
            return Ok(None);
        }
        let header: RpcBlockHeader =
            serde_json::from_value(val).context("failed to decode RpcBlockHeader")?;
        self.block_cache.insert(block_number, header.clone()).await;
        Ok(Some(header))
    }

    pub async fn get_transaction_receipt(
        &self,
        tx_hash: B256,
        timeout: Option<Duration>,
    ) -> Result<Option<RpcReceipt>> {
        let val = self
            .call_with_options(
                "eth_getTransactionReceipt",
                json!([format!("{tx_hash:#x}")]),
                false,
                timeout,
            )
            .await
            .map_err(|e| anyhow!("{e}"))?;
        if val.is_null() {
            return Ok(None);
        }
        let receipt: RpcReceipt =
            serde_json::from_value(val).context("failed to decode RpcReceipt")?;
        Ok(Some(receipt))
    }

    pub async fn is_contract(&self, address: Address, timeout: Option<Duration>) -> Result<bool> {
        if let Some(cached) = self.contract_cache.get(&address).await {
            return Ok(cached);
        }
        let val = self
            .call_with_options(
                "eth_getCode",
                json!([format!("{address:#x}"), "latest"]),
                false,
                timeout,
            )
            .await
            .map_err(|e| anyhow!("{e}"))?;
        let code = val
            .as_str()
            .ok_or_else(|| anyhow!("eth_getCode returned non-string"))?;
        let is_c = code.len() > 2 && code != "0x0";
        self.contract_cache.insert(address, is_c).await;
        Ok(is_c)
    }

    pub async fn get_token_balance(
        &self,
        token: Address,
        account: Address,
        timeout: Option<Duration>,
    ) -> Result<U256> {
        let calldata = encode_balance_of(account);
        let val = self
            .call_with_options(
                "eth_call",
                json!([{ "to": format!("{token:#x}"), "data": calldata }, "latest"]),
                false,
                timeout,
            )
            .await
            .map_err(|e| anyhow!("{e}"))?;
        let hex_str = val
            .as_str()
            .ok_or_else(|| anyhow!("balanceOf returned non-string"))?;
        decode_abi_u256(hex_str)
    }

    /// Fetch ERC-20 metadata (`name`, `symbol`, `decimals`) and verify contract bytecode exists.
    pub async fn fetch_token_metadata(
        &self,
        address: Address,
        added_by: Option<i64>,
    ) -> Result<MonitoredToken> {
        let addr_hex = format!("{address:#x}");
        let calls = vec![
            ("eth_getCode", json!([addr_hex, "latest"])),
            (
                "eth_call",
                json!([{ "to": addr_hex, "data": ERC20_NAME_SELECTOR }, "latest"]),
            ),
            (
                "eth_call",
                json!([{ "to": addr_hex, "data": ERC20_SYMBOL_SELECTOR }, "latest"]),
            ),
            (
                "eth_call",
                json!([{ "to": addr_hex, "data": ERC20_DECIMALS_SELECTOR }, "latest"]),
            ),
        ];

        let mut results = match self.batch_call(&calls, None).await {
            Ok(r) => r,
            Err(_) => {
                // Fallback to individual calls if an RPC disables JSON-RPC batching
                let mut out = Vec::with_capacity(4);
                for (m, p) in &calls {
                    out.push(self.call(m, p.clone()).await.map_err(|e| e.to_string()));
                }
                out
            }
        };

        // If eth_getCode failed inside the batch, retry via single-call failover before deciding bytecode absence
        if results.first().is_none_or(|r| r.is_err()) {
            let single = self
                .call(calls[0].0, calls[0].1.clone())
                .await
                .map_err(|e| e.to_string());
            if !results.is_empty() {
                results[0] = single;
            }
        }

        let code = results
            .first()
            .and_then(|r| r.as_ref().ok())
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                anyhow!(
                    "failed to query contract bytecode for {}",
                    address_checksum(address)
                )
            })?;
        if code == "0x" || code.len() <= 2 {
            bail!(
                "address {} has no contract bytecode on BSC",
                address_checksum(address)
            );
        }

        let name: String = results
            .get(1)
            .and_then(|r| r.as_ref().ok())
            .and_then(|v| v.as_str())
            .and_then(|s| decode_abi_string(s).ok())
            .unwrap_or_else(|| "Unknown Token".to_string())
            .chars()
            .take(64)
            .collect();

        let symbol: String = results
            .get(2)
            .and_then(|r| r.as_ref().ok())
            .and_then(|v| v.as_str())
            .and_then(|s| decode_abi_string(s).ok())
            .unwrap_or_else(|| "UNKNOWN".to_string())
            .chars()
            .take(24)
            .collect();

        let decimals = results
            .get(3)
            .and_then(|r| r.as_ref().ok())
            .and_then(|v| v.as_str())
            .and_then(|s| decode_abi_u8(s).ok())
            .ok_or_else(|| {
                anyhow!(
                    "failed to read ERC-20 decimals() from {}",
                    address_checksum(address)
                )
            })?;

        let now = Utc::now().timestamp();
        Ok(MonitoredToken {
            address: address_key(address),
            checksum_address: address_checksum(address),
            name,
            symbol,
            decimals,
            min_transfer_amount: None,
            enabled: true,
            added_by,
            created_at: now,
            updated_at: now,
        })
    }

    /// Query Transfer logs across `[from_block, to_block]` with adaptive chunk splitting when
    /// BSC RPC nodes reject wide ranges (`-32005 limit exceeded`, etc.).
    pub async fn get_transfer_logs_range(
        &self,
        tokens: &[Address],
        from_block: u64,
        to_block: u64,
        initial_chunk_size: u64,
    ) -> Result<Vec<ParsedTransferLog>> {
        if tokens.is_empty() || from_block > to_block {
            return Ok(Vec::new());
        }

        let addr_param: Value = if tokens.len() == 1 {
            json!(format!("{:#x}", tokens[0]))
        } else {
            json!(tokens.iter().map(|a| format!("{a:#x}")).collect::<Vec<_>>())
        };
        let topic0 = format!("{TRANSFER_EVENT_TOPIC:#x}");

        let mut all_logs = Vec::new();
        let mut cursor = from_block;
        let mut chunk_size = initial_chunk_size.max(1);

        while cursor <= to_block {
            let end = cursor.saturating_add(chunk_size - 1).min(to_block);
            let filter = json!([{
                "address": addr_param,
                "topics": [topic0],
                "fromBlock": format!("0x{cursor:x}"),
                "toBlock": format!("0x{end:x}")
            }]);

            match self
                .call_with_options("eth_getLogs", filter, true, None)
                .await
            {
                Ok(val) => {
                    let detected_ms = Utc::now().timestamp_millis();
                    let raw_logs: Vec<RpcLog> = serde_json::from_value(val)
                        .context("failed to decode eth_getLogs array")?;
                    for raw in &raw_logs {
                        if let Some(parsed) =
                            parse_transfer_log(raw, EventSource::HttpBackfill, detected_ms)
                        {
                            all_logs.push(parsed);
                        }
                    }
                    if end == u64::MAX {
                        break;
                    }
                    cursor = end.saturating_add(1);
                    // Slowly recover chunk size after successes
                    if chunk_size < initial_chunk_size {
                        chunk_size = chunk_size.saturating_mul(2).min(initial_chunk_size);
                    }
                }
                Err(e) if e.is_range_or_limit_error() && end > cursor => {
                    // Halve the ACTUAL queried block span so small spans shrink immediately on first split
                    let actual_span = end.saturating_sub(cursor).saturating_add(1);
                    let next_chunk = (actual_span / 2).max(1);
                    debug!(
                        cursor,
                        end,
                        actual_span,
                        old_chunk = chunk_size,
                        new_chunk = next_chunk,
                        error = %e,
                        "eth_getLogs hit range/limit cap; halving chunk size"
                    );
                    chunk_size = next_chunk;
                }
                Err(e) => {
                    return Err(anyhow!(
                        "eth_getLogs failed for blocks {cursor}..={end}: {e}"
                    ));
                }
            }
        }

        Ok(all_logs)
    }
}
