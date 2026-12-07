pub mod reconciler;

use crate::config::Config;
use crate::db::{Database, InsertTransferOutcome};
use crate::enrich::EnrichmentService;
use crate::math::{format_token_amount, parse_decimal_to_u256};
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::telegram::formatter::{format_reorg_alert, format_transfer_alert, TransferAlertView};
use crate::types::{
    address_checksum, address_key, parse_address, EventSource, MonitoredToken, NewTransferEvent,
    ParsedTransferLog, TransferType,
};
use alloy_primitives::{Address, B256};
use chrono::Utc;
use moka::future::Cache;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch, Notify, Semaphore};
use tracing::{debug, error, info, warn};

const PRIORITY_NORMAL_TRANSFER: i16 = 0;
const PRIORITY_WHALE_TRANSFER: i16 = 5;
const PRIORITY_REORG_ALERT: i16 = 10;
const MAX_CONCURRENT_EVENT_WORKERS: usize = 8;

/// Shared dynamic configuration & token registry updated live by Telegram admin commands.
pub struct MonitorState {
    tokens: RwLock<HashMap<Address, MonitoredToken>>,
    tokens_watch_tx: watch::Sender<Vec<Address>>,
    paused: AtomicBool,
    min_transfer_amount: RwLock<String>,
}

impl MonitorState {
    pub fn new(
        initial_tokens: Vec<MonitoredToken>,
        paused: bool,
        min_transfer_amount: String,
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
        let (tx, rx) = watch::channel(addrs);
        let state = Arc::new(Self {
            tokens: RwLock::new(map),
            tokens_watch_tx: tx,
            paused: AtomicBool::new(paused),
            min_transfer_amount: RwLock::new(min_transfer_amount),
        });
        (state, rx)
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::Relaxed);
    }

    pub fn min_transfer_amount(&self) -> String {
        self.min_transfer_amount.read().unwrap().clone()
    }

    pub fn set_min_transfer_amount(&self, amount: String) {
        *self.min_transfer_amount.write().unwrap() = amount;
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
            let _ = self.tokens_watch_tx.send(addrs);
        }
    }

    pub fn remove_token(&self, addr: Address) -> Option<MonitoredToken> {
        let (removed, addrs) = {
            let mut guard = self.tokens.write().unwrap();
            let r = guard.remove(&addr);
            let list = guard.keys().copied().collect::<Vec<_>>();
            (r, list)
        };
        if removed.is_some() {
            let _ = self.tokens_watch_tx.send(addrs);
        }
        removed
    }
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

    /// Process a single Transfer log (from either WS or HTTP backfill).
    /// Returns `true` if a new event row was inserted into the database.
    pub async fn process_log(&self, log: ParsedTransferLog) -> bool {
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

        // 2. Skip zero-value transfers when configured (only actual token transfers)
        if self.cfg.ignore_zero_value_transfers && log.amount.is_zero() {
            debug!(
                tx_hash = %tx_hash_hex,
                log_index = log.log_index,
                "Ignoring zero-value Transfer log"
            );
            return false;
        }

        // 3. Ensure token is currently enabled in monitor state
        let Some(token) = self.monitor_state.get_token(&log.token_address) else {
            return false;
        };

        // 4. Fast in-memory dedup check (keyed with block_hash so reorg re-inclusions still hit DB)
        let cache_key = (log.tx_hash, log.log_index, log.block_hash);
        if self.seen_cache.get(&cache_key).await.is_some() {
            return false;
        }

        // 5. Evaluate paused & min_transfer_amount using pure U256 integer math
        let paused = self.monitor_state.is_paused();
        let effective_min_str = token
            .min_transfer_amount
            .clone()
            .unwrap_or_else(|| self.monitor_state.min_transfer_amount());
        let below_min = match parse_decimal_to_u256(&effective_min_str, token.decimals) {
            Ok(min_raw) => log.amount < min_raw,
            Err(_) => false,
        };
        let should_notify = !paused && !below_min;

        let amount_formatted = format_token_amount(log.amount, token.decimals);
        let from_checksum = address_checksum(log.from);
        let to_checksum = address_checksum(log.to);

        // 6. Enrich (skip heavy RPC enrichment when filtered out to conserve RPC quota)
        let (
            transfer_type,
            block_timestamp,
            usd_value,
            from_balance,
            to_balance,
            detect_latency_ms,
        ) = if should_notify {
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

        // 7. Determine whale / large-transfer badge
        let is_whale_usd = match (usd_value, self.cfg.whale_threshold_usd) {
            (Some(usd), Some(thresh)) => usd >= thresh,
            _ => false,
        };
        let is_whale_amount = self
            .cfg
            .whale_threshold_amount
            .as_deref()
            .and_then(|s| parse_decimal_to_u256(s, token.decimals).ok())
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
            filtered_out: !should_notify,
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
                from_checksum: &from_checksum,
                to_checksum: &to_checksum,
                from_balance: from_balance.as_deref(),
                to_balance: to_balance.as_deref(),
                block_number: log.block_number,
                block_timestamp,
                detect_latency_ms,
                tx_hash: &tx_hash_hex,
                is_backfill: log.source == EventSource::HttpBackfill,
            });
            let dedupe_key = format!("transfer:{tx_hash_hex}:{}", log.log_index);
            let priority = if is_whale {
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

                if should_notify {
                    self.wake_dispatcher.notify_one();
                }

                let _ = self.db.increment_stat("events_detected", 1).await;
                if log.source == EventSource::HttpBackfill {
                    let _ = self.db.increment_stat("http_backfill_events", 1).await;
                }
                if below_min {
                    let _ = self.db.increment_stat("events_filtered_min", 1).await;
                } else if paused {
                    let _ = self.db.increment_stat("events_filtered_paused", 1).await;
                } else {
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

    pub async fn handle_removed_event(&self, tx_hash: &str, log_index: i32) {
        match self.db.mark_event_reorged(tx_hash, log_index).await {
            Ok(Some(ev)) => {
                let _ = self.db.increment_stat("events_reorged", 1).await;
                if ev.notified && self.cfg.notify_on_reorg {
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
                for ev in events {
                    if let (Ok(tx_b), Ok(bh_b)) =
                        (ev.tx_hash.parse::<B256>(), ev.block_hash.parse::<B256>())
                    {
                        self.seen_cache
                            .invalidate(&(tx_b, ev.log_index as u32, bh_b))
                            .await;
                    }
                    if ev.notified && self.cfg.notify_on_reorg {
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
