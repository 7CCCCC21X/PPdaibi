use crate::db::Database;
use crate::monitor::MonitorState;
use crate::telegram::{TelegramClient, TelegramSendOutcome};
use chrono::Utc;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{watch, Notify};
use tracing::{debug, error, info, warn};

const LEASE_DURATION_SECS: i64 = 45;
const LEASE_RECOVERY_INTERVAL: Duration = Duration::from_secs(15);
const SENT_PRUNE_INTERVAL: Duration = Duration::from_secs(3600);
const SENT_RETENTION_SECS: i64 = 30 * 86_400;
const MAX_CHAT_BACKOFF_SECS: u64 = 300;

pub struct NotificationDispatcher {
    db: Database,
    tg: Arc<TelegramClient>,
    monitor_state: Arc<MonitorState>,
    wake_notify: Arc<Notify>,
    min_interval: Duration,
    max_retry_attempts: i32,
    retry_on_ambiguous: bool,
    shutdown_rx: watch::Receiver<bool>,
}

impl NotificationDispatcher {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        db: Database,
        tg: Arc<TelegramClient>,
        monitor_state: Arc<MonitorState>,
        wake_notify: Arc<Notify>,
        min_interval_ms: u64,
        max_retry_attempts: i32,
        retry_on_ambiguous: bool,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            db,
            tg,
            monitor_state,
            wake_notify,
            min_interval: Duration::from_millis(min_interval_ms),
            max_retry_attempts,
            retry_on_ambiguous,
            shutdown_rx,
        }
    }

    pub async fn run(mut self) {
        info!(
            min_interval_ms = self.min_interval.as_millis() as u64,
            max_retry_attempts = self.max_retry_attempts,
            retry_on_ambiguous = self.retry_on_ambiguous,
            "Notification outbox dispatcher started"
        );

        // Immediately recover (or drop when stopped) any leases left in 'sending' from a previous crash/redeploy
        self.recover_leases().await;

        let mut last_sent_at: Option<Instant> = None;
        let mut chat_backoff_until: HashMap<String, Instant> = HashMap::new();
        let mut last_lease_recovery = Instant::now();
        let mut last_prune = Instant::now();

        loop {
            if *self.shutdown_rx.borrow() {
                info!("Notification dispatcher received shutdown signal");
                break;
            }

            if last_lease_recovery.elapsed() >= LEASE_RECOVERY_INTERVAL {
                self.recover_leases().await;
                last_lease_recovery = Instant::now();
            }

            if last_prune.elapsed() >= SENT_PRUNE_INTERVAL {
                let cutoff = Utc::now().timestamp() - SENT_RETENTION_SECS;
                match self.db.prune_old_sent_notifications(cutoff).await {
                    Ok(pruned) if pruned > 0 => {
                        debug!(pruned, "Pruned old sent notifications from outbox");
                    }
                    Ok(_) => {}
                    Err(e) => {
                        warn!(error = %e, "Failed pruning old sent notifications");
                    }
                }
                last_prune = Instant::now();
            }

            // Hard gate: never claim or send queued notifications while monitoring is stopped/paused
            if self.monitor_state.is_paused() {
                tokio::select! {
                    _ = self.wake_notify.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    _ = self.shutdown_rx.changed() => {
                        if *self.shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
                continue;
            }

            // Drop expired per-chat 429 cooldowns
            let now_inst = Instant::now();
            chat_backoff_until.retain(|_, until| *until > now_inst);

            // Enforce minimum pacing interval between sends
            if let Some(last) = last_sent_at {
                let elapsed = last.elapsed();
                if elapsed < self.min_interval
                    && self.sleep_or_shutdown(self.min_interval - elapsed).await
                {
                    break;
                }
            }

            if self.monitor_state.is_paused() {
                continue;
            }

            let now_secs = Utc::now().timestamp();
            let item = match self
                .db
                .claim_next_notification(now_secs, LEASE_DURATION_SECS)
                .await
            {
                Ok(Some(item)) => item,
                Ok(None) => {
                    // Wait for instant wakeup or periodic 1s poll for scheduled retries
                    tokio::select! {
                        _ = self.wake_notify.notified() => {}
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        _ = self.shutdown_rx.changed() => {
                            if *self.shutdown_rx.borrow() {
                                break;
                            }
                        }
                    }
                    continue;
                }
                Err(e) => {
                    error!(error = %e, "Failed to claim notification from DB queue");
                    if self.sleep_or_shutdown(Duration::from_secs(2)).await {
                        break;
                    }
                    continue;
                }
            };

            // Double-check pause state right after claiming so /stop takes effect immediately
            if self.monitor_state.is_paused() {
                let _ = self.db.cancel_sending_notification(item.id).await;
                debug!(
                    id = item.id,
                    dedupe_key = %item.dedupe_key,
                    "Cancelled claimed notification because monitoring is stopped"
                );
                continue;
            }

            // Respect per-chat 429 Retry-After without blocking notifications to other chat_ids
            if let Some(&until) = chat_backoff_until.get(&item.chat_id) {
                let now_check = Instant::now();
                if now_check < until {
                    if self.monitor_state.is_paused() {
                        let _ = self.db.cancel_sending_notification(item.id).await;
                        continue;
                    }
                    let remaining_secs = (until - now_check).as_secs().max(1);
                    let next_at = Utc::now().timestamp() + remaining_secs as i64;
                    if let Err(e) = self
                        .db
                        .reschedule_notification(
                            item.id,
                            next_at,
                            &format!("deferred during per-chat 429 cooldown ({remaining_secs}s)"),
                            false,
                            false,
                        )
                        .await
                    {
                        error!(id = item.id, error = %e, "Failed deferring notification during per-chat 429 cooldown");
                    }
                    continue;
                }
                chat_backoff_until.remove(&item.chat_id);
            }

            let outcome = self.tg.send_html(&item.chat_id, &item.message_html).await;
            last_sent_at = Some(Instant::now());

            match outcome {
                TelegramSendOutcome::Sent(msg_id) => {
                    if let Err(e) = self.db.mark_notification_sent(item.id, msg_id).await {
                        error!(id = item.id, error = %e, "Failed marking notification sent in DB");
                    }
                    let _ = self.db.increment_stat("notifications_sent", 1).await;
                    debug!(id = item.id, dedupe_key = %item.dedupe_key, msg_id, "Telegram message delivered");
                }
                TelegramSendOutcome::RateLimited {
                    retry_after_secs,
                    description,
                } => {
                    if self.monitor_state.is_paused() {
                        let _ = self.db.cancel_sending_notification(item.id).await;
                        continue;
                    }
                    let wait_secs = retry_after_secs
                        .clamp(1, MAX_CHAT_BACKOFF_SECS)
                        .saturating_add(1);
                    warn!(
                        id = item.id,
                        chat_id = %item.chat_id,
                        dedupe_key = %item.dedupe_key,
                        retry_after_secs,
                        wait_secs,
                        description = %description,
                        "Telegram API 429 rate limited; backing off chat and re-queuing without losing message"
                    );
                    chat_backoff_until.insert(
                        item.chat_id.clone(),
                        Instant::now() + Duration::from_secs(wait_secs),
                    );
                    let next_at = Utc::now().timestamp() + wait_secs as i64;
                    if let Err(e) = self
                        .db
                        .reschedule_notification(
                            item.id,
                            next_at,
                            &format!("429 Retry-After {retry_after_secs}s: {description}"),
                            false,
                            false,
                        )
                        .await
                    {
                        error!(id = item.id, error = %e, "Failed rescheduling rate-limited notification");
                    }
                }
                TelegramSendOutcome::PermanentError(err) => {
                    error!(
                        id = item.id,
                        dedupe_key = %item.dedupe_key,
                        error = %err,
                        "Permanent Telegram error; moving notification to dead_letter"
                    );
                    if let Err(e) = self.db.mark_notification_dead_letter(item.id, &err).await {
                        error!(id = item.id, error = %e, "Failed marking notification dead_letter in DB");
                    }
                    let _ = self.db.increment_stat("notifications_failed", 1).await;
                    let _ = self.db.increment_stat("notifications_dead_letter", 1).await;
                }
                TelegramSendOutcome::RetryableError(err) => {
                    if self.monitor_state.is_paused() {
                        let _ = self.db.cancel_sending_notification(item.id).await;
                        continue;
                    }
                    let _ = self.db.increment_stat("notifications_failed", 1).await;
                    if item.attempt_count >= self.max_retry_attempts {
                        error!(
                            id = item.id,
                            dedupe_key = %item.dedupe_key,
                            attempts = item.attempt_count,
                            error = %err,
                            "Notification exhausted max retries; moving to dead_letter"
                        );
                        if let Err(e) = self.db.mark_notification_dead_letter(item.id, &err).await {
                            error!(id = item.id, error = %e, "Failed marking notification dead_letter in DB");
                        }
                        let _ = self.db.increment_stat("notifications_dead_letter", 1).await;
                    } else {
                        let backoff_secs = compute_backoff_secs(item.attempt_count);
                        warn!(
                            id = item.id,
                            dedupe_key = %item.dedupe_key,
                            attempt = item.attempt_count,
                            backoff_secs,
                            error = %err,
                            "Retryable Telegram send failure; rescheduling"
                        );
                        let next_at = Utc::now().timestamp() + backoff_secs;
                        if let Err(e) = self
                            .db
                            .reschedule_notification(item.id, next_at, &err, true, false)
                            .await
                        {
                            error!(id = item.id, error = %e, "Failed rescheduling retryable notification");
                        }
                    }
                }
                TelegramSendOutcome::AmbiguousTransportError(err) => {
                    if self.monitor_state.is_paused() {
                        let _ = self.db.cancel_sending_notification(item.id).await;
                        continue;
                    }
                    let _ = self.db.increment_stat("notifications_failed", 1).await;
                    if self.retry_on_ambiguous && item.attempt_count < self.max_retry_attempts {
                        let backoff_secs = compute_backoff_secs(item.attempt_count).max(5);
                        warn!(
                            id = item.id,
                            dedupe_key = %item.dedupe_key,
                            attempt = item.attempt_count,
                            backoff_secs,
                            error = %err,
                            "Ambiguous Telegram send outcome (timeout/reset); rescheduling under at-least-once policy"
                        );
                        let next_at = Utc::now().timestamp() + backoff_secs;
                        if let Err(e) = self
                            .db
                            .reschedule_notification(item.id, next_at, &err, true, true)
                            .await
                        {
                            error!(id = item.id, error = %e, "Failed rescheduling ambiguous notification");
                        }
                    } else {
                        error!(
                            id = item.id,
                            dedupe_key = %item.dedupe_key,
                            attempts = item.attempt_count,
                            error = %err,
                            "Ambiguous Telegram send moved to dead_letter per retry policy"
                        );
                        if let Err(e) = self.db.mark_notification_dead_letter(item.id, &err).await {
                            error!(id = item.id, error = %e, "Failed marking ambiguous notification dead_letter in DB");
                        }
                        let _ = self.db.increment_stat("notifications_dead_letter", 1).await;
                    }
                }
            }
        }
    }

    async fn recover_leases(&self) {
        let now = Utc::now().timestamp();
        if self.monitor_state.is_paused() {
            match self.db.clear_expired_sending_leases(now).await {
                Ok(n) if n > 0 => {
                    info!(
                        cleared = n,
                        "Dropped expired sending notification leases while monitoring is stopped"
                    );
                }
                Ok(_) => {}
                Err(e) => {
                    error!(error = %e, "Error clearing expired sending leases while stopped");
                }
            }
            return;
        }
        match self
            .db
            .recover_expired_leases(now, self.max_retry_attempts, self.retry_on_ambiguous)
            .await
        {
            Ok(n) if n > 0 => {
                warn!(
                    recovered = n,
                    "Recovered expired in-flight Telegram notification leases"
                );
                self.wake_notify.notify_one();
            }
            Ok(_) => {}
            Err(e) => {
                error!(error = %e, "Error recovering expired notification leases");
            }
        }
    }

    async fn sleep_or_shutdown(&mut self, dur: Duration) -> bool {
        tokio::select! {
            _ = tokio::time::sleep(dur) => false,
            _ = self.shutdown_rx.changed() => *self.shutdown_rx.borrow(),
        }
    }
}

fn compute_backoff_secs(attempt: i32) -> i64 {
    let shift = (attempt.saturating_sub(1)).clamp(0, 8) as u32;
    (2i64 << shift).min(300)
}
