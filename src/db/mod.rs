mod postgres;
mod sqlite;

use crate::math::format_usd;
use crate::types::{
    AddressRule, MonitoredToken, NewTransferEvent, NotificationRecord, PeriodSummary, QueueCounts,
    RecentBlockRecord, StatsSummary, TopAddressStat, TransferEventRecord, TransferQueryFilter,
};
use anyhow::{bail, Context, Result};
use chrono::Utc;
use rust_decimal::Decimal;
use sqlx::postgres::PgPoolOptions;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{PgPool, SqlitePool};
use std::collections::HashMap;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

const STATE_LAST_PROCESSED_BLOCK: &str = "last_processed_block";
const STATE_PAUSED: &str = "paused";
const STATE_MIN_TRANSFER_AMOUNT: &str = "min_transfer_amount";
const STATE_TELEGRAM_UPDATE_OFFSET: &str = "telegram_update_offset";
const STATE_WHALE_THRESHOLD_USD: &str = "whale_threshold_usd";
const STATE_WHALE_THRESHOLD_AMOUNT: &str = "whale_threshold_amount";
const STATE_NOTIFY_TYPES: &str = "notify_types";
const STATE_DAILY_REPORT_HOURS: &str = "daily_report_hours";
const STATE_LAST_ENV_TOKENS: &str = "last_env_token_addresses";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertTransferOutcome {
    Inserted(i64),
    Duplicate,
    ReinstatedAfterReorg,
}

#[derive(Clone)]
pub struct Database {
    backend: DbBackend,
}

#[derive(Clone)]
enum DbBackend {
    Postgres(PgPool),
    Sqlite(SqlitePool),
}

impl Database {
    pub async fn connect(database_url: &str) -> Result<Self> {
        if database_url.starts_with("postgres://") || database_url.starts_with("postgresql://") {
            let pool = PgPoolOptions::new()
                .max_connections(15)
                .min_connections(1)
                .acquire_timeout(Duration::from_secs(10))
                .idle_timeout(Duration::from_secs(300))
                .connect(database_url)
                .await
                .context("failed to connect to PostgreSQL database")?;
            postgres::run_migrations(&pool).await?;
            Ok(Self {
                backend: DbBackend::Postgres(pool),
            })
        } else if database_url.starts_with("sqlite:") {
            let resolved_path = ensure_sqlite_parent_dir(database_url)?;
            let opts = SqliteConnectOptions::from_str(database_url)
                .context("invalid SQLite DATABASE_URL")?
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Wal)
                .synchronous(SqliteSynchronous::Normal)
                .busy_timeout(Duration::from_secs(5))
                .foreign_keys(true);
            let max_conns = if database_url.contains(":memory:") {
                1
            } else {
                8
            };
            let pool = SqlitePoolOptions::new()
                .max_connections(max_conns)
                .acquire_timeout(Duration::from_secs(10))
                .connect_with(opts)
                .await
                .with_context(|| {
                    let target = resolved_path.as_deref().unwrap_or(":memory:");
                    format!(
                        "failed to connect to SQLite database at '{target}' (verify parent directory is writable, path is a file not a directory, and absolute paths use three slashes like sqlite:///data/bsc_monitor.db?mode=rwc)"
                    )
                })?;
            sqlite::run_migrations(&pool).await?;
            Ok(Self {
                backend: DbBackend::Sqlite(pool),
            })
        } else {
            bail!(
                "unsupported DATABASE_URL scheme; expected postgres://, postgresql://, or sqlite:"
            );
        }
    }

    pub fn backend_name(&self) -> &'static str {
        match self.backend {
            DbBackend::Postgres(_) => "postgres",
            DbBackend::Sqlite(_) => "sqlite",
        }
    }

    pub async fn ping(&self) -> Result<()> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::ping(p).await,
            DbBackend::Sqlite(p) => sqlite::ping(p).await,
        }
    }

    pub async fn get_state(&self, key: &str) -> Result<Option<String>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::get_state(p, key).await,
            DbBackend::Sqlite(p) => sqlite::get_state(p, key).await,
        }
    }

    pub async fn set_state(&self, key: &str, value: &str) -> Result<()> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => postgres::set_state(p, key, value, now).await,
            DbBackend::Sqlite(p) => sqlite::set_state(p, key, value, now).await,
        }
    }

    pub async fn get_last_processed_block(&self) -> Result<Option<u64>> {
        match self.get_state(STATE_LAST_PROCESSED_BLOCK).await? {
            Some(v) => Ok(Some(
                v.parse::<u64>()
                    .context("invalid last_processed_block in DB")?,
            )),
            None => Ok(None),
        }
    }

    pub async fn set_last_processed_block(&self, block: u64) -> Result<()> {
        self.set_state(STATE_LAST_PROCESSED_BLOCK, &block.to_string())
            .await
    }

    pub async fn advance_last_processed_block(&self, block: u64) -> Result<()> {
        let now = Utc::now().timestamp();
        let val = i64::try_from(block).unwrap_or(i64::MAX);
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::advance_numeric_state(p, STATE_LAST_PROCESSED_BLOCK, val, now).await
            }
            DbBackend::Sqlite(p) => {
                sqlite::advance_numeric_state(p, STATE_LAST_PROCESSED_BLOCK, val, now).await
            }
        }
    }

    pub async fn is_paused(&self) -> Result<bool> {
        Ok(self
            .get_state(STATE_PAUSED)
            .await?
            .map(|v| v == "true")
            .unwrap_or(false))
    }

    pub async fn set_paused(&self, paused: bool) -> Result<()> {
        self.set_state(STATE_PAUSED, if paused { "true" } else { "false" })
            .await
    }

    pub async fn get_min_transfer_amount(&self) -> Result<Option<String>> {
        self.get_state(STATE_MIN_TRANSFER_AMOUNT).await
    }

    pub async fn set_min_transfer_amount(&self, amount: &str) -> Result<()> {
        self.set_state(STATE_MIN_TRANSFER_AMOUNT, amount).await
    }

    pub async fn get_last_env_tokens(&self) -> Result<Option<String>> {
        self.get_state(STATE_LAST_ENV_TOKENS).await
    }

    pub async fn set_last_env_tokens(&self, csv: &str) -> Result<()> {
        self.set_state(STATE_LAST_ENV_TOKENS, csv).await
    }

    pub async fn get_telegram_update_offset(&self) -> Result<i64> {
        Ok(self
            .get_state(STATE_TELEGRAM_UPDATE_OFFSET)
            .await?
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0))
    }

    pub async fn set_telegram_update_offset(&self, offset: i64) -> Result<()> {
        self.set_state(STATE_TELEGRAM_UPDATE_OFFSET, &offset.to_string())
            .await
    }

    pub async fn upsert_token(&self, token: &MonitoredToken) -> Result<()> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::upsert_token(p, token).await,
            DbBackend::Sqlite(p) => sqlite::upsert_token(p, token).await,
        }
    }

    pub async fn disable_token(&self, address_lower: &str) -> Result<bool> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => postgres::disable_token(p, address_lower, now).await,
            DbBackend::Sqlite(p) => sqlite::disable_token(p, address_lower, now).await,
        }
    }

    pub async fn set_token_min_amount(
        &self,
        address_lower: &str,
        min_amount: Option<&str>,
    ) -> Result<bool> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::set_token_min_amount(p, address_lower, min_amount, now).await
            }
            DbBackend::Sqlite(p) => {
                sqlite::set_token_min_amount(p, address_lower, min_amount, now).await
            }
        }
    }

    pub async fn clear_all_token_min_overrides(&self) -> Result<u64> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => postgres::clear_all_token_min_overrides(p, now).await,
            DbBackend::Sqlite(p) => sqlite::clear_all_token_min_overrides(p, now).await,
        }
    }

    pub async fn switch_to_single_token(
        &self,
        token: &MonitoredToken,
        min_override: Option<Option<&str>>,
    ) -> Result<Vec<MonitoredToken>> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::switch_to_single_token(p, token, min_override, now).await
            }
            DbBackend::Sqlite(p) => {
                sqlite::switch_to_single_token(p, token, min_override, now).await
            }
        }
    }

    pub async fn list_enabled_tokens(&self) -> Result<Vec<MonitoredToken>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::list_tokens(p, true).await,
            DbBackend::Sqlite(p) => sqlite::list_tokens(p, true).await,
        }
    }

    pub async fn list_all_tokens(&self) -> Result<Vec<MonitoredToken>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::list_tokens(p, false).await,
            DbBackend::Sqlite(p) => sqlite::list_tokens(p, false).await,
        }
    }

    pub async fn get_token(&self, address_lower: &str) -> Result<Option<MonitoredToken>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::get_token(p, address_lower).await,
            DbBackend::Sqlite(p) => sqlite::get_token(p, address_lower).await,
        }
    }

    pub async fn count_events_for_token(&self, address_lower: &str) -> Result<i64> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::count_events_for_token(p, address_lower).await,
            DbBackend::Sqlite(p) => sqlite::count_events_for_token(p, address_lower).await,
        }
    }

    pub async fn count_events_by_token(&self) -> Result<HashMap<String, i64>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::count_events_by_token(p).await,
            DbBackend::Sqlite(p) => sqlite::count_events_by_token(p).await,
        }
    }

    pub async fn upsert_recent_block(&self, block: &RecentBlockRecord) -> Result<()> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::upsert_recent_block(p, block).await,
            DbBackend::Sqlite(p) => sqlite::upsert_recent_block(p, block).await,
        }
    }

    pub async fn get_recent_blocks_from(&self, min_block: u64) -> Result<Vec<RecentBlockRecord>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::get_recent_blocks_from(p, min_block as i64).await,
            DbBackend::Sqlite(p) => sqlite::get_recent_blocks_from(p, min_block as i64).await,
        }
    }

    pub async fn prune_recent_blocks_below(&self, min_block: u64) -> Result<u64> {
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::prune_recent_blocks_below(p, min_block as i64).await
            }
            DbBackend::Sqlite(p) => sqlite::prune_recent_blocks_below(p, min_block as i64).await,
        }
    }

    pub async fn record_transfer_and_enqueue(
        &self,
        event: &NewTransferEvent,
        notification: Option<(&str, &str, &str, i16)>,
    ) -> Result<InsertTransferOutcome> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::record_transfer_and_enqueue(p, event, notification, now).await
            }
            DbBackend::Sqlite(p) => {
                sqlite::record_transfer_and_enqueue(p, event, notification, now).await
            }
        }
    }

    pub async fn mark_event_reorged(
        &self,
        tx_hash: &str,
        log_index: i32,
    ) -> Result<Option<TransferEventRecord>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::mark_event_reorged(p, tx_hash, log_index).await,
            DbBackend::Sqlite(p) => sqlite::mark_event_reorged(p, tx_hash, log_index).await,
        }
    }

    pub async fn mark_block_hash_reorged(
        &self,
        block_hash: &str,
    ) -> Result<Vec<TransferEventRecord>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::mark_block_hash_reorged(p, block_hash).await,
            DbBackend::Sqlite(p) => sqlite::mark_block_hash_reorged(p, block_hash).await,
        }
    }

    pub async fn get_recent_transfers(&self, limit: i64) -> Result<Vec<TransferEventRecord>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::get_recent_transfers(p, limit).await,
            DbBackend::Sqlite(p) => sqlite::get_recent_transfers(p, limit).await,
        }
    }

    pub async fn enqueue_notification(
        &self,
        dedupe_key: &str,
        chat_id: &str,
        message_html: &str,
        priority: i16,
    ) -> Result<bool> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::enqueue_notification(p, dedupe_key, chat_id, message_html, priority, now)
                    .await
            }
            DbBackend::Sqlite(p) => {
                sqlite::enqueue_notification(p, dedupe_key, chat_id, message_html, priority, now)
                    .await
            }
        }
    }

    pub async fn claim_next_notification(
        &self,
        now_secs: i64,
        lease_secs: i64,
    ) -> Result<Option<NotificationRecord>> {
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::claim_next_notification(p, now_secs, lease_secs).await
            }
            DbBackend::Sqlite(p) => sqlite::claim_next_notification(p, now_secs, lease_secs).await,
        }
    }

    pub async fn recover_expired_leases(
        &self,
        now_secs: i64,
        max_retry_attempts: i32,
        retry_on_ambiguous: bool,
    ) -> Result<u64> {
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::recover_expired_leases(
                    p,
                    now_secs,
                    max_retry_attempts,
                    retry_on_ambiguous,
                )
                .await
            }
            DbBackend::Sqlite(p) => {
                sqlite::recover_expired_leases(p, now_secs, max_retry_attempts, retry_on_ambiguous)
                    .await
            }
        }
    }

    pub async fn mark_notification_sent(
        &self,
        id: i64,
        telegram_message_id: Option<i64>,
    ) -> Result<()> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::mark_notification_sent(p, id, telegram_message_id, now).await
            }
            DbBackend::Sqlite(p) => {
                sqlite::mark_notification_sent(p, id, telegram_message_id, now).await
            }
        }
    }

    pub async fn reschedule_notification(
        &self,
        id: i64,
        next_attempt_at: i64,
        error: &str,
        consume_attempt: bool,
        is_ambiguous: bool,
    ) -> Result<()> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::reschedule_notification(
                    p,
                    id,
                    next_attempt_at,
                    error,
                    consume_attempt,
                    is_ambiguous,
                    now,
                )
                .await
            }
            DbBackend::Sqlite(p) => {
                sqlite::reschedule_notification(
                    p,
                    id,
                    next_attempt_at,
                    error,
                    consume_attempt,
                    is_ambiguous,
                    now,
                )
                .await
            }
        }
    }

    pub async fn mark_notification_dead_letter(&self, id: i64, error: &str) -> Result<()> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::mark_notification_dead_letter(p, id, error, now).await
            }
            DbBackend::Sqlite(p) => sqlite::mark_notification_dead_letter(p, id, error, now).await,
        }
    }

    pub async fn get_queue_counts(&self) -> Result<QueueCounts> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::get_queue_counts(p).await,
            DbBackend::Sqlite(p) => sqlite::get_queue_counts(p).await,
        }
    }

    pub async fn get_dead_letter_notifications(
        &self,
        limit: i64,
    ) -> Result<Vec<NotificationRecord>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::get_dead_letter_notifications(p, limit).await,
            DbBackend::Sqlite(p) => sqlite::get_dead_letter_notifications(p, limit).await,
        }
    }

    pub async fn retry_dead_letter_notifications(
        &self,
        default_chat_id: &str,
        whale_chat_id: Option<&str>,
    ) -> Result<u64> {
        let now = Utc::now().timestamp();
        let effective_whale_chat = whale_chat_id.unwrap_or(default_chat_id);
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::retry_dead_letter_notifications(
                    p,
                    default_chat_id,
                    effective_whale_chat,
                    now,
                )
                .await
            }
            DbBackend::Sqlite(p) => {
                sqlite::retry_dead_letter_notifications(
                    p,
                    default_chat_id,
                    effective_whale_chat,
                    now,
                )
                .await
            }
        }
    }

    pub async fn retry_single_dead_letter_notification(
        &self,
        id: i64,
        default_chat_id: &str,
        whale_chat_id: Option<&str>,
    ) -> Result<bool> {
        let now = Utc::now().timestamp();
        let effective_whale_chat = whale_chat_id.unwrap_or(default_chat_id);
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::retry_single_dead_letter_notification(
                    p,
                    id,
                    default_chat_id,
                    effective_whale_chat,
                    now,
                )
                .await
            }
            DbBackend::Sqlite(p) => {
                sqlite::retry_single_dead_letter_notification(
                    p,
                    id,
                    default_chat_id,
                    effective_whale_chat,
                    now,
                )
                .await
            }
        }
    }

    pub async fn clear_pending_notifications(&self) -> Result<u64> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::clear_pending_notifications(p).await,
            DbBackend::Sqlite(p) => sqlite::clear_pending_notifications(p).await,
        }
    }

    pub async fn cancel_sending_notification(&self, id: i64) -> Result<bool> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::cancel_sending_notification(p, id).await,
            DbBackend::Sqlite(p) => sqlite::cancel_sending_notification(p, id).await,
        }
    }

    pub async fn clear_expired_sending_leases(&self, now_secs: i64) -> Result<u64> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::clear_expired_sending_leases(p, now_secs).await,
            DbBackend::Sqlite(p) => sqlite::clear_expired_sending_leases(p, now_secs).await,
        }
    }

    pub async fn prune_old_sent_notifications(&self, older_than_secs: i64) -> Result<u64> {
        const SENT_PRUNE_BATCH: i64 = 1_000;
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::prune_old_sent_notifications(p, older_than_secs, SENT_PRUNE_BATCH).await
            }
            DbBackend::Sqlite(p) => {
                sqlite::prune_old_sent_notifications(p, older_than_secs, SENT_PRUNE_BATCH).await
            }
        }
    }

    pub async fn prune_old_transfer_events(
        &self,
        older_than_secs: i64,
        batch_limit: i64,
    ) -> Result<u64> {
        let limit = batch_limit.clamp(1, 50_000);
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::prune_old_transfer_events(p, older_than_secs, limit).await
            }
            DbBackend::Sqlite(p) => {
                sqlite::prune_old_transfer_events(p, older_than_secs, limit).await
            }
        }
    }

    pub async fn prune_old_dead_letters(
        &self,
        older_than_secs: i64,
        batch_limit: i64,
    ) -> Result<u64> {
        let limit = batch_limit.clamp(1, 50_000);
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::prune_old_dead_letters(p, older_than_secs, limit).await
            }
            DbBackend::Sqlite(p) => sqlite::prune_old_dead_letters(p, older_than_secs, limit).await,
        }
    }

    pub async fn increment_stat(&self, key: &str, delta: i64) -> Result<()> {
        let now = Utc::now().timestamp();
        match &self.backend {
            DbBackend::Postgres(p) => postgres::increment_stat(p, key, delta, now).await,
            DbBackend::Sqlite(p) => sqlite::increment_stat(p, key, delta, now).await,
        }
    }

    pub async fn get_whale_threshold_usd(&self) -> Result<Option<Option<Decimal>>> {
        match self.get_state(STATE_WHALE_THRESHOLD_USD).await? {
            None => Ok(None),
            Some(v) if v.trim().is_empty() => Ok(Some(None)),
            Some(v) => {
                let d = Decimal::from_str(v.trim()).context("invalid whale_threshold_usd in DB")?;
                if d <= Decimal::ZERO {
                    Ok(Some(None))
                } else {
                    Ok(Some(Some(d)))
                }
            }
        }
    }

    pub async fn set_whale_threshold_usd(&self, threshold: Option<Decimal>) -> Result<()> {
        let val = match threshold {
            Some(d) if d > Decimal::ZERO => d.normalize().to_string(),
            _ => "0".to_string(),
        };
        self.set_state(STATE_WHALE_THRESHOLD_USD, &val).await
    }

    pub async fn get_whale_threshold_amount(&self) -> Result<Option<Option<String>>> {
        match self.get_state(STATE_WHALE_THRESHOLD_AMOUNT).await? {
            None => Ok(None),
            Some(v) => {
                let t = v.trim();
                if t.is_empty()
                    || matches!(crate::math::normalize_decimal_string(t).as_deref(), Ok("0"))
                {
                    Ok(Some(None))
                } else {
                    Ok(Some(Some(t.to_string())))
                }
            }
        }
    }

    pub async fn set_whale_threshold_amount(&self, threshold: Option<&str>) -> Result<()> {
        let val = match threshold {
            Some(s) => {
                let t = s.trim();
                if t.is_empty()
                    || matches!(crate::math::normalize_decimal_string(t).as_deref(), Ok("0"))
                {
                    "0"
                } else {
                    t
                }
            }
            None => "0",
        };
        self.set_state(STATE_WHALE_THRESHOLD_AMOUNT, val).await
    }

    pub async fn get_notify_types(&self) -> Result<Option<String>> {
        self.get_state(STATE_NOTIFY_TYPES).await
    }

    pub async fn set_notify_types(&self, csv: &str) -> Result<()> {
        self.set_state(STATE_NOTIFY_TYPES, csv).await
    }

    pub async fn get_daily_report_hours(&self) -> Result<Option<String>> {
        self.get_state(STATE_DAILY_REPORT_HOURS).await
    }

    pub async fn set_daily_report_hours(&self, csv: &str) -> Result<()> {
        self.set_state(STATE_DAILY_REPORT_HOURS, csv).await
    }

    pub async fn upsert_address_rule(&self, rule: &AddressRule) -> Result<()> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::upsert_address_rule(p, rule).await,
            DbBackend::Sqlite(p) => sqlite::upsert_address_rule(p, rule).await,
        }
    }

    pub async fn delete_address_rule(&self, address_lower: &str) -> Result<bool> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::delete_address_rule(p, address_lower).await,
            DbBackend::Sqlite(p) => sqlite::delete_address_rule(p, address_lower).await,
        }
    }

    pub async fn list_address_rules(&self) -> Result<Vec<AddressRule>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::list_address_rules(p).await,
            DbBackend::Sqlite(p) => sqlite::list_address_rules(p).await,
        }
    }

    pub async fn get_address_rule(&self, address_lower: &str) -> Result<Option<AddressRule>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::get_address_rule(p, address_lower).await,
            DbBackend::Sqlite(p) => sqlite::get_address_rule(p, address_lower).await,
        }
    }

    pub async fn clear_dead_letter_notifications(&self) -> Result<u64> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::clear_dead_letter_notifications(p).await,
            DbBackend::Sqlite(p) => sqlite::clear_dead_letter_notifications(p).await,
        }
    }

    pub async fn query_transfers(
        &self,
        filter: &TransferQueryFilter,
    ) -> Result<Vec<TransferEventRecord>> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::query_transfers(p, filter).await,
            DbBackend::Sqlite(p) => sqlite::query_transfers(p, filter).await,
        }
    }

    pub async fn get_notification_statuses_for_keys(
        &self,
        dedupe_keys: &[String],
    ) -> Result<HashMap<String, (String, Option<String>)>> {
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::get_notification_statuses_for_keys(p, dedupe_keys).await
            }
            DbBackend::Sqlite(p) => {
                sqlite::get_notification_statuses_for_keys(p, dedupe_keys).await
            }
        }
    }

    pub async fn get_transfers_since(
        &self,
        since_utc_secs: i64,
        limit: i64,
        token_address: Option<&str>,
    ) -> Result<Vec<TransferEventRecord>> {
        match &self.backend {
            DbBackend::Postgres(p) => {
                postgres::get_transfers_since(p, since_utc_secs, limit, token_address).await
            }
            DbBackend::Sqlite(p) => {
                sqlite::get_transfers_since(p, since_utc_secs, limit, token_address).await
            }
        }
    }

    /// Compute exact Decimal USD flow & top active senders/receivers over the last `hours` hours.
    pub async fn get_period_summary(
        &self,
        hours: u32,
        labels: &HashMap<String, String>,
    ) -> Result<PeriodSummary> {
        self.get_period_summary_for_token(hours, labels, None, None)
            .await
    }

    /// Compute exact Decimal USD flow & top active senders/receivers optionally scoped to one token.
    pub async fn get_period_summary_for_token(
        &self,
        hours: u32,
        labels: &HashMap<String, String>,
        token_address: Option<&str>,
        token_symbol: Option<String>,
    ) -> Result<PeriodSummary> {
        let clamped_hours = hours.clamp(1, 168);
        let since = Utc::now().timestamp() - i64::from(clamped_hours) * 3600;
        let rows = self
            .get_transfers_since(since, 20_000, token_address)
            .await?;

        let mut summary = PeriodSummary {
            hours: clamped_hours,
            token_address: token_address.map(|s| s.to_ascii_lowercase()),
            token_symbol,
            ..Default::default()
        };
        let mut buy_usd = Decimal::ZERO;
        let mut sell_usd = Decimal::ZERO;
        let mut total_usd = Decimal::ZERO;

        // key: lowercase address -> (checksum_display, tx_count, usd_sum, has_usd)
        let mut senders: HashMap<String, (String, i64, Decimal, bool)> = HashMap::new();
        let mut receivers: HashMap<String, (String, i64, Decimal, bool)> = HashMap::new();
        let zero_lower = "0x0000000000000000000000000000000000000000";

        for ev in rows {
            summary.total_events += 1;
            if ev.is_whale {
                summary.whale_count += 1;
            }
            let ev_usd = ev
                .usd_value
                .as_deref()
                .and_then(|s| Decimal::from_str(s).ok());
            if let Some(u) = ev_usd {
                total_usd = total_usd.saturating_add(u);
            }
            match ev.transfer_type.as_str() {
                "buy" => {
                    summary.buy_count += 1;
                    if let Some(u) = ev_usd {
                        buy_usd = buy_usd.saturating_add(u);
                    }
                }
                "sell" => {
                    summary.sell_count += 1;
                    if let Some(u) = ev_usd {
                        sell_usd = sell_usd.saturating_add(u);
                    }
                }
                "transfer" => summary.transfer_count += 1,
                "mint" => summary.mint_count += 1,
                "burn" => summary.burn_count += 1,
                _ => summary.unknown_count += 1,
            }

            let from_lower = ev.from_address.to_ascii_lowercase();
            if from_lower != zero_lower {
                let entry = senders
                    .entry(from_lower)
                    .or_insert_with(|| (ev.from_address.clone(), 0, Decimal::ZERO, false));
                entry.1 += 1;
                if let Some(u) = ev_usd {
                    entry.2 = entry.2.saturating_add(u);
                    entry.3 = true;
                }
            }

            let to_lower = ev.to_address.to_ascii_lowercase();
            if to_lower != zero_lower {
                let entry = receivers
                    .entry(to_lower)
                    .or_insert_with(|| (ev.to_address.clone(), 0, Decimal::ZERO, false));
                entry.1 += 1;
                if let Some(u) = ev_usd {
                    entry.2 = entry.2.saturating_add(u);
                    entry.3 = true;
                }
            }
        }

        summary.buy_usd_total = format_usd(buy_usd);
        summary.sell_usd_total = format_usd(sell_usd);
        let net_flow = buy_usd.saturating_sub(sell_usd);
        if net_flow > Decimal::ZERO {
            summary.net_flow_sign = 1;
            summary.net_flow_usd = format!("+{}", format_usd(net_flow));
        } else if net_flow < Decimal::ZERO {
            summary.net_flow_sign = -1;
            summary.net_flow_usd = format!("-{}", format_usd(net_flow.abs()));
        } else {
            summary.net_flow_sign = 0;
            summary.net_flow_usd = "$0.00".to_string();
        }
        let buy_sell_sum = buy_usd.saturating_add(sell_usd);
        summary.buy_ratio_pct = if buy_sell_sum > Decimal::ZERO {
            let pct = buy_usd
                .saturating_mul(Decimal::from(100u64))
                .checked_div(buy_sell_sum)
                .map(|d| d.round_dp(1));
            pct.and_then(|d| d.to_string().parse::<f64>().ok())
                .map(|v| v.clamp(0.0, 100.0))
        } else {
            None
        };
        summary.total_usd_volume = format_usd(total_usd);

        let build_top =
            |map: HashMap<String, (String, i64, Decimal, bool)>| -> Vec<TopAddressStat> {
                let mut items: Vec<(String, String, i64, Decimal, bool)> = map
                    .into_iter()
                    .map(|(lower, (disp, cnt, usd, has_usd))| (lower, disp, cnt, usd, has_usd))
                    .collect();
                items.sort_by(|a, b| {
                    b.3.cmp(&a.3)
                        .then_with(|| b.2.cmp(&a.2))
                        .then_with(|| a.0.cmp(&b.0))
                });
                items
                    .into_iter()
                    .take(5)
                    .map(|(lower, disp, cnt, usd, has_usd)| TopAddressStat {
                        address: disp,
                        label: labels.get(&lower).cloned(),
                        tx_count: cnt,
                        total_usd: if has_usd { Some(format_usd(usd)) } else { None },
                    })
                    .collect()
            };

        summary.top_senders = build_top(senders);
        summary.top_receivers = build_top(receivers);
        Ok(summary)
    }

    pub async fn get_stats_summary(&self, today_start_utc: i64) -> Result<StatsSummary> {
        match &self.backend {
            DbBackend::Postgres(p) => postgres::get_stats_summary(p, today_start_utc).await,
            DbBackend::Sqlite(p) => sqlite::get_stats_summary(p, today_start_utc).await,
        }
    }
}

/// Escape SQL `LIKE` wildcard characters (`\`, `%`, `_`) so user search input is matched literally.
pub(crate) fn escape_like_pattern(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 4);
    out.push('%');
    for ch in input.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out.push('%');
    out
}

fn ensure_sqlite_parent_dir(url: &str) -> Result<Option<String>> {
    if url.contains(":memory:") {
        return Ok(None);
    }
    let without_scheme = url
        .strip_prefix("sqlite://")
        .or_else(|| url.strip_prefix("sqlite:file://"))
        .or_else(|| url.strip_prefix("sqlite:file:"))
        .or_else(|| url.strip_prefix("sqlite:"))
        .unwrap_or(url);
    let path_str = without_scheme.split('?').next().unwrap_or("");
    if path_str.is_empty() || path_str == ":memory:" {
        return Ok(None);
    }
    let path = Path::new(path_str);
    if path_str.ends_with('/') || path.is_dir() {
        bail!(
            "SQLite DATABASE_URL points to directory '{path_str}' instead of a file (example: sqlite:///data/bsc_monitor.db?mode=rwc)"
        );
    }
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() && !parent.exists() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed to create SQLite parent directory {}",
                    parent.display()
                )
            })?;
        }
    }
    Ok(Some(path_str.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_event(tx: &str, log_idx: i32, block_num: i64, block_hash: &str) -> NewTransferEvent {
        NewTransferEvent {
            tx_hash: tx.to_string(),
            log_index: log_idx,
            block_number: block_num,
            block_hash: block_hash.to_string(),
            block_timestamp: 1_730_000_000,
            token_address: "0x8888cef3923385c7f90ade66d09f41fb16668888".to_string(),
            token_symbol: "PREDICT".to_string(),
            token_decimals: 18,
            from_address: "0x1111111111111111111111111111111111111111".to_string(),
            to_address: "0x2222222222222222222222222222222222222222".to_string(),
            amount_raw: "1000000000000000000000".to_string(),
            amount_formatted: "1,000".to_string(),
            usd_value: Some("12.50".to_string()),
            transfer_type: "transfer".to_string(),
            is_whale: false,
            from_balance: Some("5,000".to_string()),
            to_balance: Some("1,000".to_string()),
            detect_latency_ms: 250,
            source: "ws".to_string(),
            notified: true,
            filtered_out: false,
            created_at: 1_730_000_001,
        }
    }

    #[test]
    fn test_ensure_sqlite_parent_dir_validation() {
        assert_eq!(ensure_sqlite_parent_dir("sqlite::memory:").unwrap(), None);
        assert!(ensure_sqlite_parent_dir("sqlite:///tmp").is_err());
        assert!(ensure_sqlite_parent_dir("sqlite:///tmp/").is_err());

        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("nested").join("monitor.db");
        let url = format!("sqlite://{}?mode=rwc", nested.display());
        let resolved = ensure_sqlite_parent_dir(&url).unwrap();
        assert_eq!(resolved.as_deref(), Some(nested.to_str().unwrap()));
        assert!(nested.parent().unwrap().exists());
    }

    #[tokio::test]
    async fn test_sqlite_dedup_outbox_reorg_and_lease_recovery() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.ping().await.unwrap();

        let ev = sample_event("0xaaa", 3, 100, "0xhash_a");
        let o1 = db
            .record_transfer_and_enqueue(&ev, Some(("transfer:0xaaa:3", "chat1", "<b>msg</b>", 0)))
            .await
            .unwrap();
        assert!(matches!(o1, InsertTransferOutcome::Inserted(_)));

        // Exact duplicate must be ignored and NOT duplicate queue item
        let o2 = db
            .record_transfer_and_enqueue(&ev, Some(("transfer:0xaaa:3", "chat1", "<b>msg</b>", 0)))
            .await
            .unwrap();
        assert_eq!(o2, InsertTransferOutcome::Duplicate);
        let counts = db.get_queue_counts().await.unwrap();
        assert_eq!(counts.pending, 1);

        // Claim notification, simulate crash (lease expires), then recover
        let now = Utc::now().timestamp();
        let claimed = db.claim_next_notification(now, 10).await.unwrap().unwrap();
        assert_eq!(claimed.attempt_count, 1);
        assert_eq!(claimed.status, "sending");

        let recovered = db.recover_expired_leases(now + 20, 5, true).await.unwrap();
        assert_eq!(recovered, 1);

        let counts_after = db.get_queue_counts().await.unwrap();
        assert_eq!(counts_after.pending, 1);
        assert_eq!(counts_after.sending, 0);

        // Mark reorged then reinstate in new block
        let reorged = db.mark_block_hash_reorged("0xhash_a").await.unwrap();
        assert_eq!(reorged.len(), 1);
        assert!(reorged[0].reorged);

        let ev_new = sample_event("0xaaa", 3, 101, "0xhash_b");
        let o3 = db.record_transfer_and_enqueue(&ev_new, None).await.unwrap();
        assert_eq!(o3, InsertTransferOutcome::ReinstatedAfterReorg);
    }
}
