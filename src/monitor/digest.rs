use crate::config::Config;
use crate::db::Database;
use crate::monitor::MonitorState;
use crate::telegram::formatter::{beijing_offset, format_period_summary};
use anyhow::Result;
use chrono::{Timelike, Utc};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{watch, Notify};
use tracing::{info, warn};

const DIGEST_PRIORITY: i16 = 6;
const DIGEST_CHECK_INTERVAL_SECS: u64 = 30;
const DIGEST_TRIGGER_WINDOW_MINUTES: u32 = 5;

/// Background scheduler that enqueues idempotent 24h flow summary digests at configured
/// Beijing-time (UTC+8) hours (e.g. 09:00 and 21:00).
pub struct DigestScheduler {
    cfg: Arc<Config>,
    db: Database,
    monitor_state: Arc<MonitorState>,
    wake_dispatcher: Arc<Notify>,
    shutdown_rx: watch::Receiver<bool>,
    last_enqueued_slot: Mutex<Option<(String, u8)>>,
}

impl DigestScheduler {
    pub fn new(
        cfg: Arc<Config>,
        db: Database,
        monitor_state: Arc<MonitorState>,
        wake_dispatcher: Arc<Notify>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            cfg,
            db,
            monitor_state,
            wake_dispatcher,
            shutdown_rx,
            last_enqueued_slot: Mutex::new(None),
        }
    }

    pub async fn run(mut self) {
        info!("Scheduled Beijing-time daily digest task started");
        let mut interval = tokio::time::interval(Duration::from_secs(DIGEST_CHECK_INTERVAL_SECS));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = interval.tick() => {}
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        info!("Daily digest scheduler shutting down");
                        break;
                    }
                    continue;
                }
            }

            self.maybe_enqueue_digest_now().await;
        }
    }

    pub async fn maybe_enqueue_digest_now(&self) -> bool {
        if self.monitor_state.is_paused() {
            return false;
        }
        let hours = self.monitor_state.daily_report_hours();
        if hours.is_empty() {
            return false;
        }

        let now_bj = Utc::now().with_timezone(&beijing_offset());
        let hour = now_bj.hour() as u8;
        let minute = now_bj.minute();
        if minute >= DIGEST_TRIGGER_WINDOW_MINUTES || !hours.contains(&hour) {
            return false;
        }

        let date_str = now_bj.format("%Y-%m-%d").to_string();
        if self
            .last_enqueued_slot
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|(d, h)| d == &date_str && *h == hour)
        {
            return false;
        }

        match self.enqueue_digest_for_slot(&date_str, hour).await {
            Ok(enqueued) => {
                *self.last_enqueued_slot.lock().unwrap() = Some((date_str, hour));
                enqueued
            }
            Err(e) => {
                warn!(date = %date_str, hour, error = %e, "Failed generating scheduled digest report");
                false
            }
        }
    }

    /// Generate and enqueue an idempotent 24h digest for a specific `(YYYY-MM-DD, HH)` Beijing slot.
    pub async fn enqueue_digest_for_slot(&self, date_str: &str, hour: u8) -> Result<bool> {
        if self.monitor_state.is_paused() {
            return Ok(false);
        }
        let labels = self.monitor_state.label_map_lowercase();
        let summary = self.db.get_period_summary(24, &labels).await?;
        if self.monitor_state.is_paused() {
            return Ok(false);
        }
        let html = format_period_summary(&summary, true);
        let dedupe_key = format!("digest:{date_str}:{hour:02}");

        let inserted = self
            .db
            .enqueue_notification(
                &dedupe_key,
                &self.cfg.telegram_chat_id,
                &html,
                DIGEST_PRIORITY,
            )
            .await?;
        if inserted {
            if self.monitor_state.is_paused() {
                let _ = self.db.clear_pending_notifications().await;
                return Ok(false);
            }
            self.wake_dispatcher.notify_one();
            info!(
                dedupe_key = %dedupe_key,
                total_events = summary.total_events,
                "Enqueued scheduled 24h BSC flow digest"
            );
        }
        Ok(inserted)
    }
}
