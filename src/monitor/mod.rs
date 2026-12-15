pub mod digest;
pub mod reconciler;

use crate::config::Config;
use crate::db::{Database, InsertTransferOutcome};
use crate::enrich::EnrichmentService;
use crate::math::{format_token_amount, parse_decimal_threshold_ceil_u256};
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::telegram::formatter::{format_reorg_alert, format_transfer_alert, TransferAlertView};
use crate::types::{
    address_checksum, address_key, parse_address, AddressRule, EventSource, MonitoredToken,
    NewTransferEvent, ParsedTransferLog, TransferType, ALL_TRANSFER_TYPES,
};
use alloy_primitives::{Address, B256, U256};
use anyhow::{bail, Context, Result};
use chrono::Utc;
use futures_util::stream::{self, StreamExt};
use moka::future::Cache;
use rust_decimal::Decimal;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch, Mutex, Notify, Semaphore};
use tracing::{debug, error, info, warn};

const PRIORITY_NORMAL_TRANSFER: i16 = 0;
const PRIORITY_WHALE_TRANSFER: i16 = 5;
const PRIORITY_WHALE_CHANNEL: i16 = 8;
const PRIORITY_REORG_ALERT: i16 = 10;
const MAX_CONCURRENT_EVENT_WORKERS: usize = 8;
pub const MAX_MANUAL_BACKFILL_BLOCKS: u64 = 10_000;
pub const BACKFILL_IN_PROGRESS_ERR: &str = "已有历史回补任务正在执行，请等待当前回补完成后再试";

/// Live runtime settings stored in `MonitorState` and backed by `system_state`.
#[derive(Debug, Clone)]
pub struct MonitorRuntimeConfig {
    pub paused: bool,
    pub min_transfer_amount: String,
    pub whale_threshold_usd: Option<Decimal>,
    pub whale_threshold_amount: Option<String>,
    pub notify_types: HashSet<String>,
    pub daily_report_hours: Vec<u8>,
}

impl MonitorRuntimeConfig {
    pub fn default_all_types() -> HashSet<String> {
        ALL_TRANSFER_TYPES
            .iter()
            .map(|t| t.as_str().to_string())
            .collect()
    }

    pub fn from_config(cfg: &Config, paused: bool, min_transfer_amount: String) -> Self {
        Self {
            paused,
            min_transfer_amount,
            whale_threshold_usd: cfg.whale_threshold_usd,
            whale_threshold_amount: cfg.whale_threshold_amount.clone(),
            notify_types: Self::default_all_types(),
            daily_report_hours: cfg.daily_report_hours.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct BackfillReport {
    pub from_block: u64,
    pub to_block: u64,
    pub block_count: u64,
    pub scanned_logs: usize,
    pub inserted_events: usize,
    pub notify: bool,
}

/// Shared dynamic configuration, address book & token registry updated live by Telegram & Web controls.
pub struct MonitorState {
    tokens: RwLock<HashMap<Address, MonitoredToken>>,
    tokens_watch_tx: watch::Sender<Vec<Address>>,
    paused: AtomicBool,
    min_transfer_amount: RwLock<String>,
    whale_threshold_usd: RwLock<Option<Decimal>>,
    whale_threshold_amount: RwLock<Option<String>>,
    notify_types: RwLock<HashSet<String>>,
    daily_report_hours: RwLock<Vec<u8>>,
    address_rules: RwLock<HashMap<Address, AddressRule>>,
}

impl MonitorState {
    pub fn new(
        initial_tokens: Vec<MonitoredToken>,
        paused: bool,
        min_transfer_amount: String,
    ) -> (Arc<Self>, watch::Receiver<Vec<Address>>) {
        let runtime = MonitorRuntimeConfig {
            paused,
            min_transfer_amount,
            whale_threshold_usd: Some(Decimal::from(10_000u64)),
            whale_threshold_amount: None,
            notify_types: MonitorRuntimeConfig::default_all_types(),
            daily_report_hours: Vec::new(),
        };
        Self::with_config(initial_tokens, Vec::new(), runtime)
    }

    pub fn with_config(
        initial_tokens: Vec<MonitoredToken>,
        initial_rules: Vec<AddressRule>,
        runtime: MonitorRuntimeConfig,
    ) -> (Arc<Self>, watch::Receiver<Vec<Address>>) {
        let mut map = HashMap::new();
        let mut addrs = Vec::new();
        for t in initial_tokens {
            if t.enabled {
                if let Ok(addr) = t.parsed_address() {
                    addrs.push(addr);
                    map.insert(addr, t);
                }
            }
        }
        let mut rules_map = HashMap::new();
        for r in initial_rules {
            if let Ok(addr) = parse_address(&r.address) {
                rules_map.insert(addr, r);
            }
        }
        addrs.sort();
        let initial_ws_addrs = if runtime.paused { Vec::new() } else { addrs };
        let (tx, rx) = watch::channel(initial_ws_addrs);
        let state = Arc::new(Self {
            tokens: RwLock::new(map),
            tokens_watch_tx: tx,
            paused: AtomicBool::new(runtime.paused),
            min_transfer_amount: RwLock::new(runtime.min_transfer_amount),
            whale_threshold_usd: RwLock::new(runtime.whale_threshold_usd),
            whale_threshold_amount: RwLock::new(runtime.whale_threshold_amount),
            notify_types: RwLock::new(runtime.notify_types),
            daily_report_hours: RwLock::new(runtime.daily_report_hours),
            address_rules: RwLock::new(rules_map),
        });
        (state, rx)
    }

    fn sync_ws_watch(&self, mut addrs: Vec<Address>) {
        addrs.sort();
        addrs.dedup();
        self.tokens_watch_tx.send_if_modified(|current| {
            if *current == addrs {
                false
            } else {
                *current = addrs;
                true
            }
        });
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::SeqCst);
        let ws_addrs = if paused {
            Vec::new()
        } else {
            self.tokens.read().unwrap().keys().copied().collect()
        };
        self.sync_ws_watch(ws_addrs);
    }

    pub fn min_transfer_amount(&self) -> String {
        self.min_transfer_amount.read().unwrap().clone()
    }

    /// Human-friendly summary of the currently effective minimum transfer threshold.
    /// In single-token mode with a per-token override, surfaces that token's effective threshold
    /// instead of a misleading global `0`.
    pub fn effective_min_display(&self) -> String {
        let global = self.min_transfer_amount();
        let active = self.active_tokens();
        if active.len() == 1 {
            let t = &active[0];
            if let Some(custom) = t.min_transfer_amount.as_deref() {
                return format!(
                    "≥ {} {}（单独过滤）",
                    crate::math::format_decimal_with_commas(custom),
                    t.symbol
                );
            }
            if global == "0" {
                return "0（全部非零）".to_string();
            }
            return format!(
                "≥ {} {}",
                crate::math::format_decimal_with_commas(&global),
                t.symbol
            );
        }
        let custom_cnt = active
            .iter()
            .filter(|t| t.min_transfer_amount.is_some())
            .count();
        let base = if global == "0" {
            "0（全部非零）".to_string()
        } else {
            format!("≥ {} 枚", crate::math::format_decimal_with_commas(&global))
        };
        if custom_cnt > 0 {
            format!("{base}（另有 {custom_cnt} 币设单独阈值）")
        } else {
            base
        }
    }

    pub fn set_min_transfer_amount(&self, amount: String) {
        *self.min_transfer_amount.write().unwrap() = amount;
    }

    pub fn whale_threshold_usd(&self) -> Option<Decimal> {
        *self.whale_threshold_usd.read().unwrap()
    }

    pub fn set_whale_threshold_usd(&self, threshold: Option<Decimal>) {
        *self.whale_threshold_usd.write().unwrap() = threshold;
    }

    pub fn whale_threshold_amount(&self) -> Option<String> {
        self.whale_threshold_amount.read().unwrap().clone()
    }

    pub fn set_whale_threshold_amount(&self, threshold: Option<String>) {
        *self.whale_threshold_amount.write().unwrap() = threshold;
    }

    pub fn notify_types(&self) -> HashSet<String> {
        self.notify_types.read().unwrap().clone()
    }

    pub fn set_notify_types(&self, types: HashSet<String>) {
        *self.notify_types.write().unwrap() = types;
    }

    pub fn is_type_enabled(&self, t: TransferType) -> bool {
        self.notify_types.read().unwrap().contains(t.as_str())
    }

    pub fn daily_report_hours(&self) -> Vec<u8> {
        self.daily_report_hours.read().unwrap().clone()
    }

    pub fn set_daily_report_hours(&self, hours: Vec<u8>) {
        *self.daily_report_hours.write().unwrap() = hours;
    }

    pub fn get_address_rule(&self, addr: &Address) -> Option<AddressRule> {
        self.address_rules.read().unwrap().get(addr).cloned()
    }

    pub fn upsert_address_rule(&self, rule: AddressRule) {
        if let Ok(addr) = parse_address(&rule.address) {
            self.address_rules.write().unwrap().insert(addr, rule);
        }
    }

    pub fn remove_address_rule(&self, addr: &Address) -> Option<AddressRule> {
        self.address_rules.write().unwrap().remove(addr)
    }

    pub fn all_address_rules(&self) -> Vec<AddressRule> {
        let mut list: Vec<AddressRule> = self
            .address_rules
            .read()
            .unwrap()
            .values()
            .cloned()
            .collect();
        list.sort_by(|a, b| {
            b.is_watched
                .cmp(&a.is_watched)
                .then_with(|| b.is_ignored.cmp(&a.is_ignored))
                .then_with(|| b.updated_at.cmp(&a.updated_at))
        });
        list
    }

    pub fn label_map_lowercase(&self) -> HashMap<String, String> {
        self.address_rules
            .read()
            .unwrap()
            .values()
            .filter_map(|r| {
                r.label
                    .as_deref()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(|l| (r.address.clone(), l.to_string()))
            })
            .collect()
    }

    pub fn get_token(&self, addr: &Address) -> Option<MonitoredToken> {
        self.tokens.read().unwrap().get(addr).cloned()
    }

    pub fn active_addresses(&self) -> Vec<Address> {
        self.tokens.read().unwrap().keys().copied().collect()
    }

    pub fn active_tokens(&self) -> Vec<MonitoredToken> {
        let mut list: Vec<MonitoredToken> = self.tokens.read().unwrap().values().cloned().collect();
        list.sort_by_key(|t| t.created_at);
        list
    }

    pub fn upsert_token(&self, token: MonitoredToken) {
        if let Ok(addr) = parse_address(&token.address) {
            let addrs = {
                let mut guard = self.tokens.write().unwrap();
                if token.enabled {
                    guard.insert(addr, token);
                } else {
                    guard.remove(&addr);
                }
                guard.keys().copied().collect::<Vec<_>>()
            };
            if !self.is_paused() {
                self.sync_ws_watch(addrs);
            }
        }
    }

    pub fn remove_token(&self, addr: Address) -> Option<MonitoredToken> {
        let (removed, addrs) = {
            let mut guard = self.tokens.write().unwrap();
            let r = guard.remove(&addr);
            let list = guard.keys().copied().collect::<Vec<_>>();
            (r, list)
        };
        if removed.is_some() && !self.is_paused() {
            self.sync_ws_watch(addrs);
        }
        removed
    }

    /// Atomically replace the entire active token set in memory and issue a single WebSocket
    /// resubscription notification (when not paused and address set changed), returning the
    /// previously active tokens.
    pub fn replace_all_tokens(&self, new_tokens: Vec<MonitoredToken>) -> Vec<MonitoredToken> {
        let (prev_tokens, new_addrs) = {
            let mut guard = self.tokens.write().unwrap();
            let prev: Vec<MonitoredToken> = guard.values().cloned().collect();
            guard.clear();
            for t in new_tokens {
                if t.enabled {
                    if let Ok(addr) = parse_address(&t.address) {
                        guard.insert(addr, t);
                    }
                }
            }
            let list: Vec<Address> = guard.keys().copied().collect();
            (prev, list)
        };
        if !self.is_paused() {
            self.sync_ws_watch(new_addrs);
        }
        prev_tokens
    }

    /// Clear all per-token `min_transfer_amount` overrides in memory so every active token follows
    /// the global `min_transfer_amount`.
    pub fn clear_all_token_min_overrides(&self) {
        let mut guard = self.tokens.write().unwrap();
        for tok in guard.values_mut() {
            tok.min_transfer_amount = None;
        }
    }
}

/// Smart startup synchronization between `TOKEN_ADDRESS` env var and persisted `monitored_tokens`:
/// - Fresh database: seeds `cfg.initial_token_addresses` (env or default).
/// - Normal restart with unchanged (or unset) `TOKEN_ADDRESS`: preserves all live switches/edits
///   made via Telegram (`/switch`, `/add`, `/remove`) or the Web Console.
/// - Redeploy after explicitly changing `TOKEN_ADDRESS` env var: seamlessly switches active tokens
///   to the new env list (disabling old ones and clearing stale pending notifications), returning
///   `Ok(true)` so startup advances `last_processed_block` to the latest chain tip.
pub async fn sync_startup_tokens(
    db: &Database,
    http_pool: &HttpRpcPool,
    cfg: &Config,
) -> Result<bool> {
    let env_csv = if cfg.token_address_from_env {
        let mut keys: Vec<String> = cfg
            .initial_token_addresses
            .iter()
            .map(|&a| address_key(a))
            .collect();
        keys.sort();
        keys.dedup();
        keys.join(",")
    } else {
        String::new()
    };

    let existing_tokens = db.list_all_tokens().await?;
    let last_env = db.get_last_env_tokens().await?;

    if existing_tokens.is_empty() {
        for &addr in &cfg.initial_token_addresses {
            info!(token = %addr.to_checksum(None), "Fetching initial ERC-20 metadata from BSC");
            let token = http_pool
                .fetch_token_metadata(addr, None)
                .await
                .with_context(|| {
                    format!(
                        "failed fetching ERC-20 metadata for initial token {}",
                        addr.to_checksum(None)
                    )
                })?;
            info!(
                symbol = %token.symbol,
                name = %token.name,
                decimals = token.decimals,
                address = %token.checksum_address,
                "Registered initial monitored token"
            );
            db.upsert_token(&token).await?;
        }
        db.set_last_env_tokens(&env_csv).await?;
        return Ok(false);
    }

    let env_changed = if cfg.token_address_from_env {
        match last_env.as_deref() {
            Some(prev) => prev != env_csv,
            None => {
                // First startup after upgrading from a version without `last_env_token_addresses`:
                // only treat as an explicit env switch if NONE of the configured env addresses
                // have ever been seen in `monitored_tokens` (avoids clobbering live DB edits).
                let existing_keys: HashSet<&str> =
                    existing_tokens.iter().map(|t| t.address.as_str()).collect();
                cfg.initial_token_addresses
                    .iter()
                    .all(|&a| !existing_keys.contains(address_key(a).as_str()))
            }
        }
    } else {
        false
    };

    if env_changed {
        info!(
            previous_env = ?last_env,
            new_env = %env_csv,
            "Detected TOKEN_ADDRESS env change; seamlessly syncing monitored tokens"
        );
        let mut fetched = Vec::with_capacity(cfg.initial_token_addresses.len());
        for &addr in &cfg.initial_token_addresses {
            let token = http_pool
                .fetch_token_metadata(addr, None)
                .await
                .with_context(|| {
                    format!(
                        "failed fetching ERC-20 metadata for updated TOKEN_ADDRESS {}",
                        addr.to_checksum(None)
                    )
                })?;
            fetched.push(token);
        }
        let target_keys: HashSet<String> = fetched.iter().map(|t| t.address.clone()).collect();
        for old in &existing_tokens {
            if old.enabled && !target_keys.contains(&old.address) {
                let _ = db.disable_token(&old.address).await;
            }
        }
        for token in &fetched {
            db.upsert_token(token).await?;
        }
        let _ = db.clear_pending_notifications().await;
    }

    if last_env.as_deref() != Some(env_csv.as_str()) {
        db.set_last_env_tokens(&env_csv).await?;
    }
    Ok(env_changed)
}

pub struct EventProcessor {
    cfg: Arc<Config>,
    db: Database,
    http_pool: Arc<HttpRpcPool>,
    enrichment: Arc<EnrichmentService>,
    monitor_state: Arc<MonitorState>,
    rpc_state: Arc<RpcRuntimeState>,
    wake_dispatcher: Arc<Notify>,
    reconcile_notify: Arc<Notify>,
    /// Bounded hot deduplication cache keyed by (tx_hash, log_index, block_hash)
    seen_cache: Cache<(B256, u32, B256), ()>,
    /// Prevents concurrent manual backfill jobs from overwhelming RPC nodes & SQLite
    backfill_lock: Mutex<()>,
}

impl EventProcessor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cfg: Arc<Config>,
        db: Database,
        http_pool: Arc<HttpRpcPool>,
        enrichment: Arc<EnrichmentService>,
        monitor_state: Arc<MonitorState>,
        rpc_state: Arc<RpcRuntimeState>,
        wake_dispatcher: Arc<Notify>,
        reconcile_notify: Arc<Notify>,
    ) -> Arc<Self> {
        let seen_cache = Cache::builder()
            .max_capacity(50_000)
            .time_to_live(Duration::from_secs(1800))
            .build();
        Arc::new(Self {
            cfg,
            db,
            http_pool,
            enrichment,
            monitor_state,
            rpc_state,
            wake_dispatcher,
            reconcile_notify,
            seen_cache,
            backfill_lock: Mutex::new(()),
        })
    }

    /// Consume real-time Transfer logs from the WebSocket channel with bounded parallelism.
    pub async fn run_ws_consumer(
        self: Arc<Self>,
        mut event_rx: mpsc::Receiver<ParsedTransferLog>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_EVENT_WORKERS));
        info!("Real-time WS transfer event processor started");

        loop {
            let log = tokio::select! {
                maybe_log = event_rx.recv() => {
                    match maybe_log {
                        Some(l) => l,
                        None => break,
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        info!("WS event consumer received shutdown signal");
                        break;
                    }
                    continue;
                }
            };

            let permit = match Arc::clone(&semaphore).acquire_owned().await {
                Ok(p) => p,
                Err(_) => break,
            };
            let proc = Arc::clone(&self);
            tokio::spawn(async move {
                let _permit = permit;
                proc.process_log(log).await;
            });
        }
    }

    /// Process a single Transfer log (from either WS or automatic HTTP reconciler).
    /// Returns `true` if a new event row was inserted into the database.
    pub async fn process_log(&self, log: ParsedTransferLog) -> bool {
        self.process_log_with_options(log, false).await
    }

    /// Process a single Transfer log with optional silent mode (`suppress_telegram = true` for
    /// on-demand historical backfills that should populate DB analytics without flooding Telegram).
    pub async fn process_log_with_options(
        &self,
        log: ParsedTransferLog,
        suppress_telegram: bool,
    ) -> bool {
        let tx_hash_hex = format!("{:#x}", log.tx_hash);
        let block_hash_hex = format!("{:#x}", log.block_hash);

        // 1. Handle WebSocket `removed: true` reorg signal immediately
        if log.removed {
            warn!(
                tx_hash = %tx_hash_hex,
                log_index = log.log_index,
                block_number = log.block_number,
                "Received removed=true Transfer log (chain reorg)"
            );
            self.seen_cache
                .invalidate(&(log.tx_hash, log.log_index, log.block_hash))
                .await;
            self.handle_removed_event(&tx_hash_hex, log.log_index as i32)
                .await;
            self.reconcile_notify.notify_one();
            return false;
        }

        // 2. Immediately short-circuit live transfers when monitoring is stopped/paused
        if !suppress_telegram && self.monitor_state.is_paused() {
            return false;
        }

        // 3. Skip zero-value transfers when configured (only actual token transfers)
        if self.cfg.ignore_zero_value_transfers && log.amount.is_zero() {
            debug!(
                tx_hash = %tx_hash_hex,
                log_index = log.log_index,
                "Ignoring zero-value Transfer log"
            );
            return false;
        }

        // 4. Ensure token is currently enabled in monitor state
        let Some(token) = self.monitor_state.get_token(&log.token_address) else {
            return false;
        };

        // 5. Fast in-memory dedup check (keyed with block_hash so reorg re-inclusions still hit DB)
        let cache_key = (log.tx_hash, log.log_index, log.block_hash);
        if self.seen_cache.get(&cache_key).await.is_some() {
            return false;
        }

        // 6. Evaluate address rules (labels / watchlist / ignore-list), paused & min_transfer_amount
        let from_rule = self.monitor_state.get_address_rule(&log.from);
        let to_rule = self.monitor_state.get_address_rule(&log.to);
        let from_label = from_rule
            .as_ref()
            .and_then(|r| r.label.clone())
            .filter(|s| !s.trim().is_empty());
        let to_label = to_rule
            .as_ref()
            .and_then(|r| r.label.clone())
            .filter(|s| !s.trim().is_empty());
        let is_watched = from_rule.as_ref().is_some_and(|r| r.is_watched)
            || to_rule.as_ref().is_some_and(|r| r.is_watched);
        // Watched wallet always takes precedence over an ignored counterparty
        let is_ignored = !is_watched
            && (from_rule.as_ref().is_some_and(|r| r.is_ignored)
                || to_rule.as_ref().is_some_and(|r| r.is_ignored));

        let paused = self.monitor_state.is_paused();
        let effective_min_str = token
            .min_transfer_amount
            .clone()
            .unwrap_or_else(|| self.monitor_state.min_transfer_amount());
        let below_min = match parse_decimal_threshold_ceil_u256(&effective_min_str, token.decimals)
        {
            Ok(min_raw) => log.amount < min_raw,
            Err(e) => {
                // If a valid numeric threshold overflows U256 (i.e. > U256::MAX), every on-chain
                // U256 amount is strictly below it — fail CLOSED instead of leaking all transfers.
                let msg = e.to_string();
                msg.contains("overflow") || msg.contains("exceeds U256")
            }
        };
        let pre_eligible = !is_ignored && (is_watched || !below_min);
        let should_enrich = pre_eligible && (!paused || suppress_telegram);

        let amount_formatted = format_token_amount(log.amount, token.decimals);
        let from_checksum = address_checksum(log.from);
        let to_checksum = address_checksum(log.to);

        // 7. Enrich (skip heavy RPC enrichment when ignored/below-min/paused to conserve RPC quota)
        let (
            transfer_type,
            block_timestamp,
            usd_value,
            from_balance,
            to_balance,
            detect_latency_ms,
        ) = if should_enrich {
            let enriched = self.enrichment.enrich(&log, &token).await;
            let latency = (log.detected_at_ms - enriched.block_timestamp * 1000).max(0);
            (
                enriched.transfer_type,
                enriched.block_timestamp,
                enriched.usd_value,
                enriched.from_balance_formatted,
                enriched.to_balance_formatted,
                latency,
            )
        } else {
            let ts = match log.block_timestamp {
                Some(t) => t as i64,
                None => self
                    .http_pool
                    .get_cached_block(log.block_number)
                    .await
                    .and_then(|h| crate::types::parse_hex_u64(&h.timestamp).ok())
                    .map(|v| v as i64)
                    .unwrap_or_else(|| log.detected_at_ms / 1000),
            };
            let quick_type = if log.from == crate::types::ZERO_ADDRESS {
                TransferType::Mint
            } else if log.to == crate::types::ZERO_ADDRESS || log.to == crate::types::DEAD_ADDRESS {
                TransferType::Burn
            } else {
                TransferType::Unknown
            };
            let latency = (log.detected_at_ms - ts * 1000).max(0);
            (quick_type, ts, None, None, None, latency)
        };

        // Re-check live stop/pause and token enabled status AFTER async enrichment so in-flight
        // events can never leak a Telegram notification after /stop or /remove has been executed.
        let paused_now = self.monitor_state.is_paused();
        let token_still_active = self.monitor_state.get_token(&log.token_address).is_some();
        if !suppress_telegram && (paused_now || !token_still_active) {
            debug!(
                tx = %tx_hash_hex,
                log_index = log.log_index,
                paused_now,
                token_still_active,
                "Discarding in-flight transfer event after stop/remove"
            );
            return false;
        }

        // 8. Apply transfer-type notification filter (watched wallets bypass type filter too)
        let type_allowed = is_watched || self.monitor_state.is_type_enabled(transfer_type);
        let should_notify = !suppress_telegram && !paused_now && pre_eligible && type_allowed;
        let filtered_out = !pre_eligible || !type_allowed || (paused_now && !suppress_telegram);

        // 9. Determine whale / large-transfer badge using live dynamic thresholds
        let whale_usd_thresh = self.monitor_state.whale_threshold_usd();
        let whale_amt_thresh = self.monitor_state.whale_threshold_amount();
        let is_whale_usd = match (usd_value, whale_usd_thresh) {
            (Some(usd), Some(thresh)) if thresh > Decimal::ZERO => usd >= thresh,
            _ => false,
        };
        let is_whale_amount = whale_amt_thresh
            .as_deref()
            .and_then(|s| parse_decimal_threshold_ceil_u256(s, token.decimals).ok())
            .filter(|thresh| *thresh > U256::ZERO)
            .map(|thresh| log.amount >= thresh)
            .unwrap_or(false);
        let is_whale = is_whale_usd || is_whale_amount;

        let now_secs = Utc::now().timestamp();
        let new_event = NewTransferEvent {
            tx_hash: tx_hash_hex.clone(),
            log_index: log.log_index as i32,
            block_number: log.block_number as i64,
            block_hash: block_hash_hex.clone(),
            block_timestamp,
            token_address: address_key(log.token_address),
            token_symbol: token.symbol.clone(),
            token_decimals: i16::from(token.decimals),
            from_address: from_checksum.clone(),
            to_address: to_checksum.clone(),
            amount_raw: log.amount.to_string(),
            amount_formatted: amount_formatted.clone(),
            usd_value: usd_value.map(|d| d.normalize().to_string()),
            transfer_type: transfer_type.as_str().to_string(),
            is_whale,
            from_balance: from_balance.clone(),
            to_balance: to_balance.clone(),
            detect_latency_ms,
            source: log.source.as_str().to_string(),
            notified: should_notify,
            filtered_out,
            created_at: now_secs,
        };

        let notif_payload = if should_notify {
            let html = format_transfer_alert(&TransferAlertView {
                token_symbol: &token.symbol,
                token_name: &token.name,
                token_checksum_address: &token.checksum_address,
                transfer_type,
                amount_formatted: &amount_formatted,
                usd_value,
                is_whale,
                is_watched,
                from_checksum: &from_checksum,
                to_checksum: &to_checksum,
                from_label: from_label.as_deref(),
                to_label: to_label.as_deref(),
                from_balance: from_balance.as_deref(),
                to_balance: to_balance.as_deref(),
                block_number: log.block_number,
                block_timestamp,
                detect_latency_ms,
                tx_hash: &tx_hash_hex,
                is_backfill: log.source == EventSource::HttpBackfill,
            });
            let dedupe_key = format!("transfer:{tx_hash_hex}:{}", log.log_index);
            let priority = if is_whale || is_watched {
                PRIORITY_WHALE_TRANSFER
            } else {
                PRIORITY_NORMAL_TRANSFER
            };
            Some((dedupe_key, html, priority))
        } else {
            None
        };

        let notif_ref = notif_payload.as_ref().map(|(k, h, p)| {
            (
                k.as_str(),
                self.cfg.telegram_chat_id.as_str(),
                h.as_str(),
                *p,
            )
        });

        match self
            .db
            .record_transfer_and_enqueue(&new_event, notif_ref)
            .await
        {
            Ok(InsertTransferOutcome::Inserted(id)) => {
                self.seen_cache.insert(cache_key, ()).await;
                self.rpc_state.update_latest_chain_block(log.block_number);

                // Record the observed block hash in recent_blocks so HTTP canonical reorg
                // verification catches orphans even when a WS provider omits `removed: true`.
                let _ = self
                    .db
                    .upsert_recent_block(&crate::types::RecentBlockRecord {
                        block_number: log.block_number as i64,
                        block_hash: block_hash_hex.clone(),
                        parent_hash: String::new(),
                        block_timestamp,
                        processed_at: now_secs,
                    })
                    .await;

                // Dual-channel routing: mirror whale / watched-wallet alerts to dedicated WHALE_CHAT_ID
                let still_active_now = !self.monitor_state.is_paused()
                    && self.monitor_state.get_token(&log.token_address).is_some();
                if let (true, true, Some((_, html, _)), Some(whale_chat)) = (
                    still_active_now,
                    is_whale || is_watched,
                    notif_payload.as_ref(),
                    self.cfg.whale_chat_id.as_deref(),
                ) {
                    if whale_chat != self.cfg.telegram_chat_id {
                        let whale_key = format!("whale:{tx_hash_hex}:{}", log.log_index);
                        let _ = self
                            .db
                            .enqueue_notification(
                                &whale_key,
                                whale_chat,
                                html,
                                PRIORITY_WHALE_CHANNEL,
                            )
                            .await;
                    }
                }

                if should_notify {
                    let post_active = !self.monitor_state.is_paused()
                        && self.monitor_state.get_token(&log.token_address).is_some();
                    if !post_active {
                        // Edge case: /stop or /switch or /remove arrived mid-insert
                        if self.monitor_state.is_paused()
                            || self.monitor_state.active_addresses().is_empty()
                        {
                            let _ = self.db.clear_pending_notifications().await;
                        }
                    } else {
                        self.wake_dispatcher.notify_one();
                    }
                }

                let _ = self.db.increment_stat("events_detected", 1).await;
                if log.source == EventSource::HttpBackfill {
                    let _ = self.db.increment_stat("http_backfill_events", 1).await;
                }
                if is_ignored {
                    let _ = self.db.increment_stat("events_filtered_ignored", 1).await;
                } else if below_min && !is_watched {
                    let _ = self.db.increment_stat("events_filtered_min", 1).await;
                } else if !type_allowed {
                    let _ = self.db.increment_stat("events_filtered_type", 1).await;
                } else if paused_now && !suppress_telegram {
                    let _ = self.db.increment_stat("events_filtered_paused", 1).await;
                } else if should_notify {
                    let _ = self.db.increment_stat("events_notified", 1).await;
                }

                info!(
                    event_id = id,
                    token = %token.symbol,
                    amount = %amount_formatted,
                    transfer_type = %transfer_type.as_str(),
                    block = log.block_number,
                    tx = %tx_hash_hex,
                    log_index = log.log_index,
                    latency_ms = detect_latency_ms,
                    source = %log.source.as_str(),
                    watched = is_watched,
                    whale = is_whale,
                    notified = should_notify,
                    "Recorded BSC token transfer event"
                );
                true
            }
            Ok(InsertTransferOutcome::Duplicate) => {
                self.seen_cache.insert(cache_key, ()).await;
                debug!(
                    tx = %tx_hash_hex,
                    log_index = log.log_index,
                    "Skipped duplicate transfer event"
                );
                false
            }
            Ok(InsertTransferOutcome::ReinstatedAfterReorg) => {
                self.seen_cache.insert(cache_key, ()).await;
                info!(
                    tx = %tx_hash_hex,
                    log_index = log.log_index,
                    new_block = log.block_number,
                    "Transfer reinstated on canonical chain after reorg (suppressed duplicate alert)"
                );
                false
            }
            Err(e) => {
                error!(
                    tx = %tx_hash_hex,
                    log_index = log.log_index,
                    error = %e,
                    "Failed persisting transfer event to DB"
                );
                false
            }
        }
    }

    /// Manually scan the last `block_count` BSC blocks (clamped to 1..=10,000) for the specified
    /// tokens (or all active tokens if empty). Defaults to silent DB capture (`notify = false`)
    /// so backfilling newly added tokens does not flood Telegram unless requested.
    pub async fn backfill_blocks(
        &self,
        tokens: &[Address],
        block_count: u64,
        notify: bool,
    ) -> Result<BackfillReport> {
        let _backfill_guard = self
            .backfill_lock
            .try_lock()
            .map_err(|_| anyhow::anyhow!(BACKFILL_IN_PROGRESS_ERR))?;

        let clamped = block_count.clamp(1, MAX_MANUAL_BACKFILL_BLOCKS);
        let targets = if tokens.is_empty() {
            self.monitor_state.active_addresses()
        } else {
            tokens.to_vec()
        };
        if targets.is_empty() {
            bail!("当前没有启用的监控代币，请先使用 /add 添加");
        }

        let to_block = self.http_pool.get_block_number().await?;
        self.rpc_state.update_latest_chain_block(to_block);
        let from_block = if to_block == 0 {
            0
        } else {
            to_block.saturating_sub(clamped - 1).max(1)
        };

        let window_size = self.cfg.backfill_chunk_size.saturating_mul(5).max(50);
        let mut cursor = from_block;
        let mut scanned_logs = 0usize;
        let mut inserted_events = 0usize;

        while cursor <= to_block {
            let window_end = cursor
                .saturating_add(window_size.saturating_sub(1))
                .min(to_block);
            let logs = self
                .http_pool
                .get_transfer_logs_range(&targets, cursor, window_end, self.cfg.backfill_chunk_size)
                .await?;
            scanned_logs += logs.len();
            let inserted_in_window = stream::iter(logs)
                .map(|log| self.process_log_with_options(log, !notify))
                .buffer_unordered(MAX_CONCURRENT_EVENT_WORKERS)
                .filter(|inserted| std::future::ready(*inserted))
                .count()
                .await;
            inserted_events += inserted_in_window;
            if window_end == u64::MAX {
                break;
            }
            cursor = window_end + 1;
        }

        let _ = self.db.increment_stat("http_backfill_runs", 1).await;
        info!(
            from_block,
            to_block,
            scanned_logs,
            inserted_events,
            notify,
            "Completed manual historical block backfill"
        );
        Ok(BackfillReport {
            from_block,
            to_block,
            block_count: to_block.saturating_sub(from_block) + 1,
            scanned_logs,
            inserted_events,
            notify,
        })
    }

    pub async fn handle_removed_event(&self, tx_hash: &str, log_index: i32) {
        match self.db.mark_event_reorged(tx_hash, log_index).await {
            Ok(Some(ev)) => {
                let _ = self.db.increment_stat("events_reorged", 1).await;
                let token_active = parse_address(&ev.token_address)
                    .ok()
                    .and_then(|a| self.monitor_state.get_token(&a))
                    .is_some();
                if ev.notified
                    && self.cfg.notify_on_reorg
                    && !self.monitor_state.is_paused()
                    && token_active
                {
                    let html = format_reorg_alert(&ev);
                    let key = format!("reorg:{}:{}", ev.tx_hash, ev.log_index);
                    if let Ok(true) = self
                        .db
                        .enqueue_notification(
                            &key,
                            &self.cfg.telegram_chat_id,
                            &html,
                            PRIORITY_REORG_ALERT,
                        )
                        .await
                    {
                        self.wake_dispatcher.notify_one();
                    }
                }
            }
            Ok(None) => {}
            Err(e) => {
                error!(tx_hash, log_index, error = %e, "Failed marking reorged event in DB");
            }
        }
    }

    pub async fn handle_orphaned_block_hash(&self, orphaned_block_hash: &str) {
        match self.db.mark_block_hash_reorged(orphaned_block_hash).await {
            Ok(events) if !events.is_empty() => {
                let _ = self
                    .db
                    .increment_stat("events_reorged", events.len() as i64)
                    .await;
                let paused = self.monitor_state.is_paused();
                for ev in events {
                    if let (Ok(tx_b), Ok(bh_b)) =
                        (ev.tx_hash.parse::<B256>(), ev.block_hash.parse::<B256>())
                    {
                        self.seen_cache
                            .invalidate(&(tx_b, ev.log_index as u32, bh_b))
                            .await;
                    }
                    let token_active = parse_address(&ev.token_address)
                        .ok()
                        .and_then(|a| self.monitor_state.get_token(&a))
                        .is_some();
                    if ev.notified && self.cfg.notify_on_reorg && !paused && token_active {
                        let html = format_reorg_alert(&ev);
                        let key = format!("reorg:{}:{}", ev.tx_hash, ev.log_index);
                        if let Ok(true) = self
                            .db
                            .enqueue_notification(
                                &key,
                                &self.cfg.telegram_chat_id,
                                &html,
                                PRIORITY_REORG_ALERT,
                            )
                            .await
                        {
                            self.wake_dispatcher.notify_one();
                        }
                    }
                }
            }
            Ok(_) => {}
            Err(e) => {
                error!(orphaned_block_hash, error = %e, "Failed marking orphaned block events as reorged");
            }
        }
    }
}
