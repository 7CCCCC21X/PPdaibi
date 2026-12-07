use crate::config::Config;
use crate::db::Database;
use crate::monitor::{EventProcessor, MonitorState};
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::types::{parse_hex_u64, RecentBlockRecord};
use chrono::Utc;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Notify};
use tracing::{debug, error, info, warn};

const RECENT_BLOCKS_RETENTION: u64 = 2_000;

pub struct BlockReconciler {
    cfg: Arc<Config>,
    db: Database,
    http_pool: Arc<HttpRpcPool>,
    processor: Arc<EventProcessor>,
    monitor_state: Arc<MonitorState>,
    rpc_state: Arc<RpcRuntimeState>,
    reconcile_notify: Arc<Notify>,
    shutdown_rx: watch::Receiver<bool>,
}

impl BlockReconciler {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cfg: Arc<Config>,
        db: Database,
        http_pool: Arc<HttpRpcPool>,
        processor: Arc<EventProcessor>,
        monitor_state: Arc<MonitorState>,
        rpc_state: Arc<RpcRuntimeState>,
        reconcile_notify: Arc<Notify>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            cfg,
            db,
            http_pool,
            processor,
            monitor_state,
            rpc_state,
            reconcile_notify,
            shutdown_rx,
        }
    }

    pub async fn run(mut self) {
        info!(
            interval_secs = self.cfg.reconcile_interval_secs,
            chunk_size = self.cfg.backfill_chunk_size,
            reorg_lookback = self.cfg.reorg_lookback_blocks,
            "HTTP block reconciler & reorg verifier started"
        );

        // Run an immediate catch-up tick on startup to cover downtime/redeploy gaps
        self.reconcile_once(true).await;

        let mut interval =
            tokio::time::interval(Duration::from_secs(self.cfg.reconcile_interval_secs));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            let triggered_by_notify = tokio::select! {
                _ = interval.tick() => false,
                _ = self.reconcile_notify.notified() => true,
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        info!("Block reconciler shutting down");
                        break;
                    }
                    continue;
                }
            };

            self.reconcile_once(triggered_by_notify).await;
        }
    }

    /// Execute one reconciliation + reorg verification pass.
    pub async fn reconcile_once(&self, force_overlap: bool) {
        let latest_block = match self.http_pool.get_block_number().await {
            Ok(b) => {
                self.rpc_state.update_latest_chain_block(b);
                b
            }
            Err(e) => {
                warn!(error = %e, "Reconciler failed to query eth_blockNumber");
                let _ = self.db.increment_stat("rpc_errors", 1).await;
                return;
            }
        };

        let last_processed = match self.db.get_last_processed_block().await {
            Ok(Some(b)) => b,
            Ok(None) => {
                let _ = self.db.set_last_processed_block(latest_block).await;
                self.rpc_state.set_last_processed_block(latest_block);
                return;
            }
            Err(e) => {
                error!(error = %e, "Reconciler failed reading last_processed_block from DB");
                return;
            }
        };

        // 1. Canonical block hash reorg check
        let reorg_rescan_from = if self.cfg.reorg_lookback_blocks > 0 {
            self.detect_and_handle_reorg(last_processed).await
        } else {
            None
        };

        // 2. Determine block range to backfill / verify
        let active_tokens = self.monitor_state.active_addresses();
        let scan_start = if let Some(reorg_from) = reorg_rescan_from {
            Some(reorg_from)
        } else if latest_block > last_processed {
            let mut from = last_processed.saturating_add(1);
            let min_allowed = latest_block.saturating_sub(self.cfg.max_catchup_blocks);
            if from < min_allowed {
                warn!(
                    last_processed,
                    latest_block,
                    clamped_from = min_allowed,
                    max_catchup = self.cfg.max_catchup_blocks,
                    "Gap exceeds MAX_CATCHUP_BLOCKS; clamping backfill start"
                );
                from = min_allowed;
            }
            if force_overlap {
                from = from.saturating_sub(2).max(1);
            }
            Some(from)
        } else {
            None
        };

        let Some(from_block) = scan_start else {
            return;
        };

        if from_block > latest_block {
            return;
        }

        // If no tokens are currently enabled, simply advance the cursor cleanly
        if active_tokens.is_empty() {
            if let Err(e) = self.record_canonical_tip(latest_block).await {
                debug!(error = %e, "Failed recording canonical tip header");
            }
            if self.db.set_last_processed_block(latest_block).await.is_ok() {
                self.rpc_state.set_last_processed_block(latest_block);
            }
            return;
        }

        // Process in checkpointed windows so long catch-ups persist progress continuously
        let window_size = self.cfg.backfill_chunk_size.saturating_mul(5).max(50);
        let mut cursor = from_block;
        let mut total_new_events = 0usize;

        while cursor <= latest_block {
            if *self.shutdown_rx.borrow() {
                break;
            }
            let window_end = (cursor + window_size - 1).min(latest_block);

            match self
                .http_pool
                .get_transfer_logs_range(
                    &active_tokens,
                    cursor,
                    window_end,
                    self.cfg.backfill_chunk_size,
                )
                .await
            {
                Ok(logs) => {
                    for log in logs {
                        if self.processor.process_log(log).await {
                            total_new_events += 1;
                        }
                    }

                    // Persist canonical tip header & advance cursor ONLY after processing all logs
                    let _ = self.record_canonical_tip(window_end).await;
                    if let Err(e) = self.db.set_last_processed_block(window_end).await {
                        error!(window_end, error = %e, "Failed advancing last_processed_block");
                        break;
                    }
                    self.rpc_state.set_last_processed_block(window_end);
                    cursor = window_end + 1;
                }
                Err(e) => {
                    warn!(
                        from = cursor,
                        to = window_end,
                        error = %e,
                        "HTTP backfill eth_getLogs failed; will retry on next reconcile cycle"
                    );
                    let _ = self.db.increment_stat("rpc_errors", 1).await;
                    break;
                }
            }
        }

        let _ = self.db.increment_stat("http_backfill_runs", 1).await;
        if total_new_events > 0 {
            info!(
                from_block,
                latest_block,
                new_events = total_new_events,
                "HTTP reconciler captured missed/reorged Transfer events"
            );
        }

        // Periodically prune old recent_blocks history to keep table bounded
        let prune_below = latest_block.saturating_sub(RECENT_BLOCKS_RETENTION);
        if prune_below > 0 {
            let _ = self.db.prune_recent_blocks_below(prune_below).await;
        }
    }

    async fn detect_and_handle_reorg(&self, last_processed: u64) -> Option<u64> {
        let lookback_start = last_processed.saturating_sub(self.cfg.reorg_lookback_blocks);
        let stored_blocks = match self.db.get_recent_blocks_from(lookback_start).await {
            Ok(b) => b,
            Err(e) => {
                debug!(error = %e, "Failed reading recent_blocks for reorg verification");
                return None;
            }
        };

        if stored_blocks.is_empty() {
            return None;
        }

        // Verify the latest checkpoint AND any WS-recorded block whose parent_hash is not yet verified.
        let last_idx = stored_blocks.len() - 1;
        let mut mismatch_found = false;
        let mut earliest_diverged = u64::MAX;

        for (idx, rec) in stored_blocks.iter().enumerate().rev() {
            let needs_check = idx == last_idx || rec.parent_hash.is_empty() || mismatch_found;
            if !needs_check {
                continue;
            }
            let bnum = rec.block_number as u64;
            match self.http_pool.get_block_header_fresh(bnum).await {
                Ok(Some(canonical)) => {
                    if canonical.hash.eq_ignore_ascii_case(&rec.block_hash) {
                        if rec.parent_hash.is_empty() {
                            let ts = parse_hex_u64(&canonical.timestamp).unwrap_or(0) as i64;
                            let _ = self
                                .db
                                .upsert_recent_block(&RecentBlockRecord {
                                    block_number: bnum as i64,
                                    block_hash: canonical.hash.to_ascii_lowercase(),
                                    parent_hash: canonical.parent_hash.to_ascii_lowercase(),
                                    block_timestamp: ts,
                                    processed_at: Utc::now().timestamp(),
                                })
                                .await;
                        }
                        if mismatch_found {
                            // Reached verified common ancestor
                            break;
                        }
                    } else {
                        if !mismatch_found {
                            warn!(
                                block_number = bnum,
                                old_hash = %rec.block_hash,
                                new_hash = %canonical.hash,
                                "Canonical block hash mismatch detected (BSC chain reorganization)"
                            );
                        }
                        mismatch_found = true;
                        earliest_diverged = earliest_diverged.min(bnum);
                        self.processor
                            .handle_orphaned_block_hash(&rec.block_hash)
                            .await;
                        let ts = parse_hex_u64(&canonical.timestamp).unwrap_or(0) as i64;
                        let _ = self
                            .db
                            .upsert_recent_block(&RecentBlockRecord {
                                block_number: bnum as i64,
                                block_hash: canonical.hash.to_ascii_lowercase(),
                                parent_hash: canonical.parent_hash.to_ascii_lowercase(),
                                block_timestamp: ts,
                                processed_at: Utc::now().timestamp(),
                            })
                            .await;
                    }
                }
                Ok(None) => {
                    mismatch_found = true;
                    earliest_diverged = earliest_diverged.min(bnum);
                    self.processor
                        .handle_orphaned_block_hash(&rec.block_hash)
                        .await;
                }
                Err(_) => break,
            }
        }

        if !mismatch_found {
            return None;
        }

        let rescan_from = earliest_diverged.saturating_sub(4).max(lookback_start);
        Some(rescan_from)
    }

    async fn record_canonical_tip(&self, block_number: u64) -> anyhow::Result<()> {
        if let Some(header) = self.http_pool.get_block_header_fresh(block_number).await? {
            let ts = parse_hex_u64(&header.timestamp).unwrap_or(0) as i64;
            self.db
                .upsert_recent_block(&RecentBlockRecord {
                    block_number: block_number as i64,
                    block_hash: header.hash.to_ascii_lowercase(),
                    parent_hash: header.parent_hash.to_ascii_lowercase(),
                    block_timestamp: ts,
                    processed_at: Utc::now().timestamp(),
                })
                .await?;
        }
        Ok(())
    }
}
