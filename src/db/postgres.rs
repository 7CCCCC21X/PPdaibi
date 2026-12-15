use crate::db::{escape_like_pattern, InsertTransferOutcome};
use crate::types::{
    MonitoredToken, NewTransferEvent, NotificationRecord, QueueCounts, RecentBlockRecord,
    StatsSummary, TransferEventRecord, TransferQueryFilter, TransferTypeBreakdown,
};
use anyhow::{Context, Result};
use sqlx::{PgPool, Postgres, QueryBuilder, Row};
use std::collections::HashMap;

pub async fn run_migrations(pool: &PgPool) -> Result<()> {
    sqlx::migrate!("./migrations/postgres")
        .run(pool)
        .await
        .context("failed to run PostgreSQL migrations")?;
    Ok(())
}

pub async fn ping(pool: &PgPool) -> Result<()> {
    sqlx::query("SELECT 1").execute(pool).await?;
    Ok(())
}

pub async fn get_state(pool: &PgPool, key: &str) -> Result<Option<String>> {
    let row = sqlx::query("SELECT value FROM system_state WHERE key = $1")
        .bind(key)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|r| r.get::<String, _>("value")))
}

pub async fn set_state(pool: &PgPool, key: &str, value: &str, now: i64) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO system_state (key, value, updated_at)
        VALUES ($1, $2, $3)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at
        "#,
    )
    .bind(key)
    .bind(value)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

/// Atomically advance a numeric state value (`GREATEST(existing, new)`) inside PostgreSQL.
pub async fn advance_numeric_state(pool: &PgPool, key: &str, value: i64, now: i64) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO system_state (key, value, updated_at)
        VALUES ($1, CAST($2 AS TEXT), $3)
        ON CONFLICT (key) DO UPDATE SET
            value = CASE
                WHEN CAST(EXCLUDED.value AS BIGINT) > CAST(system_state.value AS BIGINT)
                THEN EXCLUDED.value
                ELSE system_state.value
            END,
            updated_at = CASE
                WHEN CAST(EXCLUDED.value AS BIGINT) > CAST(system_state.value AS BIGINT)
                THEN EXCLUDED.updated_at
                ELSE system_state.updated_at
            END
        "#,
    )
    .bind(key)
    .bind(value)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn upsert_token(pool: &PgPool, token: &MonitoredToken) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO monitored_tokens
            (address, checksum_address, name, symbol, decimals, min_transfer_amount, enabled, added_by, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT (address) DO UPDATE SET
            checksum_address = EXCLUDED.checksum_address,
            name = EXCLUDED.name,
            symbol = EXCLUDED.symbol,
            decimals = EXCLUDED.decimals,
            enabled = EXCLUDED.enabled,
            updated_at = EXCLUDED.updated_at
        "#,
    )
    .bind(&token.address)
    .bind(&token.checksum_address)
    .bind(&token.name)
    .bind(&token.symbol)
    .bind(i16::from(token.decimals))
    .bind(&token.min_transfer_amount)
    .bind(token.enabled)
    .bind(token.added_by)
    .bind(token.created_at)
    .bind(token.updated_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn disable_token(pool: &PgPool, address_lower: &str, now: i64) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE monitored_tokens SET enabled = FALSE, updated_at = $2 WHERE address = $1 AND enabled = TRUE",
    )
    .bind(address_lower)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn set_token_min_amount(
    pool: &PgPool,
    address_lower: &str,
    min_amount: Option<&str>,
    now: i64,
) -> Result<bool> {
    let res = sqlx::query(
        "UPDATE monitored_tokens SET min_transfer_amount = $2, updated_at = $3 WHERE address = $1",
    )
    .bind(address_lower)
    .bind(min_amount)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn clear_all_token_min_overrides(pool: &PgPool, now: i64) -> Result<u64> {
    let res = sqlx::query(
        "UPDATE monitored_tokens SET min_transfer_amount = NULL, updated_at = $1 WHERE min_transfer_amount IS NOT NULL",
    )
    .bind(now)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

/// Atomically switch monitoring to a single token inside one transaction.
pub async fn switch_to_single_token(
    pool: &PgPool,
    token: &MonitoredToken,
    min_override: Option<Option<&str>>,
    now: i64,
) -> Result<Vec<MonitoredToken>> {
    let mut tx = pool.begin().await?;

    let prev_rows = sqlx::query(
        r#"
        UPDATE monitored_tokens
        SET enabled = FALSE, updated_at = $2
        WHERE address != $1 AND enabled = TRUE
        RETURNING address, checksum_address, name, symbol, decimals, min_transfer_amount, enabled, added_by, created_at, updated_at
        "#,
    )
    .bind(&token.address)
    .bind(now)
    .fetch_all(&mut *tx)
    .await?;
    let mut replaced: Vec<MonitoredToken> = prev_rows.iter().map(map_token_row).collect();
    replaced.sort_by_key(|t| t.created_at);

    sqlx::query(
        r#"
        INSERT INTO monitored_tokens
            (address, checksum_address, name, symbol, decimals, min_transfer_amount, enabled, added_by, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, TRUE, $7, $8, $9)
        ON CONFLICT (address) DO UPDATE SET
            checksum_address = EXCLUDED.checksum_address,
            name = EXCLUDED.name,
            symbol = EXCLUDED.symbol,
            decimals = EXCLUDED.decimals,
            enabled = TRUE,
            updated_at = EXCLUDED.updated_at
        "#,
    )
    .bind(&token.address)
    .bind(&token.checksum_address)
    .bind(&token.name)
    .bind(&token.symbol)
    .bind(i16::from(token.decimals))
    .bind(min_override.flatten().or(token.min_transfer_amount.as_deref()))
    .bind(token.added_by)
    .bind(token.created_at)
    .bind(now)
    .execute(&mut *tx)
    .await?;

    if let Some(explicit_min) = min_override {
        sqlx::query(
            "UPDATE monitored_tokens SET min_transfer_amount = $2, updated_at = $3 WHERE address = $1",
        )
        .bind(&token.address)
        .bind(explicit_min)
        .bind(now)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(replaced)
}

fn map_token_row(row: &sqlx::postgres::PgRow) -> MonitoredToken {
    let decimals: i16 = row.get("decimals");
    MonitoredToken {
        address: row.get("address"),
        checksum_address: row.get("checksum_address"),
        name: row.get("name"),
        symbol: row.get("symbol"),
        decimals: decimals.clamp(0, 255) as u8,
        min_transfer_amount: row.get("min_transfer_amount"),
        enabled: row.get("enabled"),
        added_by: row.get("added_by"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

pub async fn list_tokens(pool: &PgPool, enabled_only: bool) -> Result<Vec<MonitoredToken>> {
    let sql = if enabled_only {
        "SELECT address, checksum_address, name, symbol, decimals, min_transfer_amount, enabled, added_by, created_at, updated_at FROM monitored_tokens WHERE enabled = TRUE ORDER BY created_at ASC"
    } else {
        "SELECT address, checksum_address, name, symbol, decimals, min_transfer_amount, enabled, added_by, created_at, updated_at FROM monitored_tokens ORDER BY enabled DESC, created_at ASC"
    };
    let rows = sqlx::query(sql).fetch_all(pool).await?;
    Ok(rows.iter().map(map_token_row).collect())
}

pub async fn get_token(pool: &PgPool, address_lower: &str) -> Result<Option<MonitoredToken>> {
    let row = sqlx::query(
        "SELECT address, checksum_address, name, symbol, decimals, min_transfer_amount, enabled, added_by, created_at, updated_at FROM monitored_tokens WHERE address = $1",
    )
    .bind(address_lower)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(map_token_row))
}

pub async fn count_events_for_token(pool: &PgPool, address_lower: &str) -> Result<i64> {
    let row = sqlx::query(
        "SELECT COUNT(*) AS cnt FROM transfer_events WHERE token_address = $1 AND reorged = FALSE",
    )
    .bind(address_lower)
    .fetch_one(pool)
    .await?;
    Ok(row.get("cnt"))
}

pub async fn count_events_by_token(pool: &PgPool) -> Result<HashMap<String, i64>> {
    let rows = sqlx::query(
        "SELECT token_address, COUNT(*) AS cnt FROM transfer_events WHERE reorged = FALSE GROUP BY token_address",
    )
    .fetch_all(pool)
    .await?;
    let mut out = HashMap::with_capacity(rows.len());
    for r in rows {
        let addr: String = r.get("token_address");
        let cnt: i64 = r.get("cnt");
        out.insert(addr, cnt);
    }
    Ok(out)
}

pub async fn upsert_recent_block(pool: &PgPool, block: &RecentBlockRecord) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO recent_blocks (block_number, block_hash, parent_hash, block_timestamp, processed_at)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (block_number) DO UPDATE SET
            block_hash = EXCLUDED.block_hash,
            parent_hash = CASE
                WHEN EXCLUDED.parent_hash = '' AND recent_blocks.block_hash = EXCLUDED.block_hash
                THEN recent_blocks.parent_hash
                ELSE EXCLUDED.parent_hash
            END,
            block_timestamp = EXCLUDED.block_timestamp,
            processed_at = EXCLUDED.processed_at
        "#,
    )
    .bind(block.block_number)
    .bind(&block.block_hash)
    .bind(&block.parent_hash)
    .bind(block.block_timestamp)
    .bind(block.processed_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_recent_blocks_from(
    pool: &PgPool,
    min_block: i64,
) -> Result<Vec<RecentBlockRecord>> {
    let rows = sqlx::query(
        "SELECT block_number, block_hash, parent_hash, block_timestamp, processed_at FROM recent_blocks WHERE block_number >= $1 ORDER BY block_number ASC",
    )
    .bind(min_block)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| RecentBlockRecord {
            block_number: r.get("block_number"),
            block_hash: r.get("block_hash"),
            parent_hash: r.get("parent_hash"),
            block_timestamp: r.get("block_timestamp"),
            processed_at: r.get("processed_at"),
        })
        .collect())
}

pub async fn prune_recent_blocks_below(pool: &PgPool, min_block: i64) -> Result<u64> {
    let res = sqlx::query("DELETE FROM recent_blocks WHERE block_number < $1")
        .bind(min_block)
        .execute(pool)
        .await?;
    Ok(res.rows_affected())
}

fn map_transfer_row(row: &sqlx::postgres::PgRow) -> TransferEventRecord {
    TransferEventRecord {
        id: row.get("id"),
        tx_hash: row.get("tx_hash"),
        log_index: row.get("log_index"),
        block_number: row.get("block_number"),
        block_hash: row.get("block_hash"),
        block_timestamp: row.get("block_timestamp"),
        token_address: row.get("token_address"),
        token_symbol: row.get("token_symbol"),
        token_decimals: row.get("token_decimals"),
        from_address: row.get("from_address"),
        to_address: row.get("to_address"),
        amount_raw: row.get("amount_raw"),
        amount_formatted: row.get("amount_formatted"),
        usd_value: row.get("usd_value"),
        transfer_type: row.get("transfer_type"),
        is_whale: row.get("is_whale"),
        from_balance: row.get("from_balance"),
        to_balance: row.get("to_balance"),
        detect_latency_ms: row.get("detect_latency_ms"),
        source: row.get("source"),
        notified: row.get("notified"),
        filtered_out: row.get("filtered_out"),
        reorged: row.get("reorged"),
        created_at: row.get("created_at"),
    }
}

pub async fn record_transfer_and_enqueue(
    pool: &PgPool,
    event: &NewTransferEvent,
    notification: Option<(&str, &str, &str, i16)>,
    now: i64,
) -> Result<InsertTransferOutcome> {
    let mut tx = pool.begin().await?;

    let inserted = sqlx::query(
        r#"
        INSERT INTO transfer_events (
            tx_hash, log_index, block_number, block_hash, block_timestamp,
            token_address, token_symbol, token_decimals,
            from_address, to_address, amount_raw, amount_formatted, usd_value,
            transfer_type, is_whale, from_balance, to_balance,
            detect_latency_ms, source, notified, filtered_out, reorged, created_at
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,FALSE,$22)
        ON CONFLICT (tx_hash, log_index) DO NOTHING
        RETURNING id
        "#,
    )
    .bind(&event.tx_hash)
    .bind(event.log_index)
    .bind(event.block_number)
    .bind(&event.block_hash)
    .bind(event.block_timestamp)
    .bind(&event.token_address)
    .bind(&event.token_symbol)
    .bind(event.token_decimals)
    .bind(&event.from_address)
    .bind(&event.to_address)
    .bind(&event.amount_raw)
    .bind(&event.amount_formatted)
    .bind(&event.usd_value)
    .bind(&event.transfer_type)
    .bind(event.is_whale)
    .bind(&event.from_balance)
    .bind(&event.to_balance)
    .bind(event.detect_latency_ms)
    .bind(&event.source)
    .bind(event.notified)
    .bind(event.filtered_out)
    .bind(event.created_at)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some(row) = inserted {
        let id: i64 = row.get("id");
        if let Some((dedupe_key, chat_id, message_html, priority)) = notification {
            sqlx::query(
                r#"
                INSERT INTO notification_queue
                    (dedupe_key, chat_id, message_html, priority, status, attempt_count, ambiguous_count, next_attempt_at, created_at, updated_at)
                VALUES ($1, $2, $3, $4, 'pending', 0, 0, $5, $5, $5)
                ON CONFLICT (dedupe_key) DO NOTHING
                "#,
            )
            .bind(dedupe_key)
            .bind(chat_id)
            .bind(message_html)
            .bind(priority)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        return Ok(InsertTransferOutcome::Inserted(id));
    }

    // Conflict: check if previously marked reorged and now re-included in a new canonical block
    let updated = sqlx::query(
        r#"
        UPDATE transfer_events
        SET block_number = $3, block_hash = $4, block_timestamp = $5, reorged = FALSE
        WHERE tx_hash = $1 AND log_index = $2 AND (reorged = TRUE OR block_hash <> $4)
        "#,
    )
    .bind(&event.tx_hash)
    .bind(event.log_index)
    .bind(event.block_number)
    .bind(&event.block_hash)
    .bind(event.block_timestamp)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    if updated.rows_affected() > 0 {
        Ok(InsertTransferOutcome::ReinstatedAfterReorg)
    } else {
        Ok(InsertTransferOutcome::Duplicate)
    }
}

pub async fn mark_event_reorged(
    pool: &PgPool,
    tx_hash: &str,
    log_index: i32,
) -> Result<Option<TransferEventRecord>> {
    let row = sqlx::query(
        r#"
        UPDATE transfer_events
        SET reorged = TRUE
        WHERE tx_hash = $1 AND log_index = $2 AND reorged = FALSE
        RETURNING *
        "#,
    )
    .bind(tx_hash)
    .bind(log_index)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(map_transfer_row))
}

pub async fn mark_block_hash_reorged(
    pool: &PgPool,
    block_hash: &str,
) -> Result<Vec<TransferEventRecord>> {
    let rows = sqlx::query(
        r#"
        UPDATE transfer_events
        SET reorged = TRUE
        WHERE block_hash = $1 AND reorged = FALSE
        RETURNING *
        "#,
    )
    .bind(block_hash)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(map_transfer_row).collect())
}

pub async fn get_recent_transfers(pool: &PgPool, limit: i64) -> Result<Vec<TransferEventRecord>> {
    let rows = sqlx::query(
        r#"
        SELECT * FROM transfer_events
        WHERE reorged = FALSE
        ORDER BY block_number DESC, log_index DESC
        LIMIT $1
        "#,
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(map_transfer_row).collect())
}

pub async fn enqueue_notification(
    pool: &PgPool,
    dedupe_key: &str,
    chat_id: &str,
    message_html: &str,
    priority: i16,
    now: i64,
) -> Result<bool> {
    let res = sqlx::query(
        r#"
        INSERT INTO notification_queue
            (dedupe_key, chat_id, message_html, priority, status, attempt_count, ambiguous_count, next_attempt_at, created_at, updated_at)
        VALUES ($1, $2, $3, $4, 'pending', 0, 0, $5, $5, $5)
        ON CONFLICT (dedupe_key) DO NOTHING
        "#,
    )
    .bind(dedupe_key)
    .bind(chat_id)
    .bind(message_html)
    .bind(priority)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

fn map_notification_row(row: &sqlx::postgres::PgRow) -> NotificationRecord {
    NotificationRecord {
        id: row.get("id"),
        dedupe_key: row.get("dedupe_key"),
        chat_id: row.get("chat_id"),
        message_html: row.get("message_html"),
        priority: row.get("priority"),
        status: row.get("status"),
        attempt_count: row.get("attempt_count"),
        ambiguous_count: row.get("ambiguous_count"),
        next_attempt_at: row.get("next_attempt_at"),
        lease_until: row.get("lease_until"),
        telegram_message_id: row.get("telegram_message_id"),
        last_error: row.get("last_error"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

pub async fn claim_next_notification(
    pool: &PgPool,
    now: i64,
    lease_secs: i64,
) -> Result<Option<NotificationRecord>> {
    let lease_until = now + lease_secs;
    let row = sqlx::query(
        r#"
        WITH next_item AS (
            SELECT id
            FROM notification_queue
            WHERE status = 'pending' AND next_attempt_at <= $1
            ORDER BY priority DESC, next_attempt_at ASC, id ASC
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE notification_queue q
        SET status = 'sending',
            attempt_count = q.attempt_count + 1,
            lease_until = $2,
            updated_at = $1
        FROM next_item
        WHERE q.id = next_item.id
        RETURNING q.*
        "#,
    )
    .bind(now)
    .bind(lease_until)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(map_notification_row))
}

pub async fn recover_expired_leases(
    pool: &PgPool,
    now: i64,
    max_retry_attempts: i32,
    retry_on_ambiguous: bool,
) -> Result<u64> {
    let mut total = 0u64;
    if retry_on_ambiguous {
        let retry_res = sqlx::query(
            r#"
            UPDATE notification_queue
            SET status = 'pending',
                ambiguous_count = ambiguous_count + 1,
                next_attempt_at = $1 + 5,
                lease_until = NULL,
                last_error = 'recovered expired sending lease after crash/timeout (ambiguous send)',
                updated_at = $1
            WHERE status = 'sending'
              AND lease_until IS NOT NULL
              AND lease_until <= $1
              AND attempt_count < $2
            "#,
        )
        .bind(now)
        .bind(max_retry_attempts)
        .execute(pool)
        .await?;
        total += retry_res.rows_affected();
    }

    let dl_res = sqlx::query(
        r#"
        UPDATE notification_queue
        SET status = 'dead_letter',
            ambiguous_count = ambiguous_count + 1,
            lease_until = NULL,
            last_error = 'expired sending lease exceeded retry policy (ambiguous send)',
            updated_at = $1
        WHERE status = 'sending'
          AND lease_until IS NOT NULL
          AND lease_until <= $1
        "#,
    )
    .bind(now)
    .execute(pool)
    .await?;
    total += dl_res.rows_affected();
    Ok(total)
}

pub async fn mark_notification_sent(
    pool: &PgPool,
    id: i64,
    telegram_message_id: Option<i64>,
    now: i64,
) -> Result<()> {
    sqlx::query(
        r#"
        UPDATE notification_queue
        SET status = 'sent',
            telegram_message_id = $2,
            lease_until = NULL,
            last_error = NULL,
            updated_at = $3
        WHERE id = $1 AND status = 'sending'
        "#,
    )
    .bind(id)
    .bind(telegram_message_id)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn reschedule_notification(
    pool: &PgPool,
    id: i64,
    next_attempt_at: i64,
    error: &str,
    consume_attempt: bool,
    is_ambiguous: bool,
    now: i64,
) -> Result<()> {
    let attempt_delta: i32 = if consume_attempt { 0 } else { -1 };
    let amb_delta: i32 = if is_ambiguous { 1 } else { 0 };
    sqlx::query(
        r#"
        UPDATE notification_queue
        SET status = 'pending',
            attempt_count = GREATEST(0, attempt_count + $2),
            ambiguous_count = ambiguous_count + $3,
            next_attempt_at = $4,
            lease_until = NULL,
            last_error = $5,
            updated_at = $6
        WHERE id = $1 AND status = 'sending'
        "#,
    )
    .bind(id)
    .bind(attempt_delta)
    .bind(amb_delta)
    .bind(next_attempt_at)
    .bind(error)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn mark_notification_dead_letter(
    pool: &PgPool,
    id: i64,
    error: &str,
    now: i64,
) -> Result<()> {
    sqlx::query(
        r#"
        UPDATE notification_queue
        SET status = 'dead_letter',
            lease_until = NULL,
            last_error = $2,
            updated_at = $3
        WHERE id = $1 AND status = 'sending'
        "#,
    )
    .bind(id)
    .bind(error)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_queue_counts(pool: &PgPool) -> Result<QueueCounts> {
    let rows =
        sqlx::query("SELECT status, COUNT(*) AS cnt FROM notification_queue GROUP BY status")
            .fetch_all(pool)
            .await?;
    let mut counts = QueueCounts::default();
    for r in rows {
        let status: String = r.get("status");
        let cnt: i64 = r.get("cnt");
        match status.as_str() {
            "pending" => counts.pending = cnt,
            "sending" => counts.sending = cnt,
            "sent" => counts.sent = cnt,
            "dead_letter" => counts.dead_letter = cnt,
            _ => {}
        }
    }
    Ok(counts)
}

pub async fn get_dead_letter_notifications(
    pool: &PgPool,
    limit: i64,
) -> Result<Vec<NotificationRecord>> {
    let rows = sqlx::query(
        r#"
        SELECT * FROM notification_queue
        WHERE status = 'dead_letter'
        ORDER BY updated_at DESC, id DESC
        LIMIT $1
        "#,
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(map_notification_row).collect())
}

pub async fn retry_dead_letter_notifications(
    pool: &PgPool,
    default_chat_id: &str,
    whale_chat_id: &str,
    now: i64,
) -> Result<u64> {
    let res = sqlx::query(
        r#"
        UPDATE notification_queue
        SET status = 'pending',
            chat_id = CASE
                WHEN dedupe_key LIKE 'whale:%' THEN $3
                ELSE $2
            END,
            attempt_count = 0,
            next_attempt_at = $1,
            lease_until = NULL,
            last_error = NULL,
            updated_at = $1
        WHERE status = 'dead_letter'
        "#,
    )
    .bind(now)
    .bind(default_chat_id)
    .bind(whale_chat_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

pub async fn retry_single_dead_letter_notification(
    pool: &PgPool,
    id: i64,
    default_chat_id: &str,
    whale_chat_id: &str,
    now: i64,
) -> Result<bool> {
    let res = sqlx::query(
        r#"
        UPDATE notification_queue
        SET status = 'pending',
            chat_id = CASE
                WHEN dedupe_key LIKE 'whale:%' THEN $4
                ELSE $3
            END,
            attempt_count = 0,
            next_attempt_at = $2,
            lease_until = NULL,
            last_error = NULL,
            updated_at = $2
        WHERE id = $1 AND status = 'dead_letter'
        "#,
    )
    .bind(id)
    .bind(now)
    .bind(default_chat_id)
    .bind(whale_chat_id)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn clear_pending_notifications(pool: &PgPool) -> Result<u64> {
    let res = sqlx::query("DELETE FROM notification_queue WHERE status = 'pending'")
        .execute(pool)
        .await?;
    Ok(res.rows_affected())
}

pub async fn cancel_sending_notification(pool: &PgPool, id: i64) -> Result<bool> {
    let res = sqlx::query("DELETE FROM notification_queue WHERE id = $1 AND status = 'sending'")
        .bind(id)
        .execute(pool)
        .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn clear_expired_sending_leases(pool: &PgPool, now: i64) -> Result<u64> {
    let res = sqlx::query(
        r#"
        DELETE FROM notification_queue
        WHERE status = 'sending'
          AND lease_until IS NOT NULL
          AND lease_until <= $1
        "#,
    )
    .bind(now)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

pub async fn prune_old_sent_notifications(
    pool: &PgPool,
    older_than: i64,
    batch_limit: i64,
) -> Result<u64> {
    let res = sqlx::query(
        r#"
        DELETE FROM notification_queue
        WHERE id IN (
            SELECT id FROM notification_queue
            WHERE status = 'sent' AND updated_at < $1
            LIMIT $2
        )
        "#,
    )
    .bind(older_than)
    .bind(batch_limit)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

pub async fn prune_old_transfer_events(
    pool: &PgPool,
    older_than: i64,
    batch_limit: i64,
) -> Result<u64> {
    let res = sqlx::query(
        r#"
        DELETE FROM transfer_events
        WHERE id IN (
            SELECT id FROM transfer_events
            WHERE created_at < $1
            LIMIT $2
        )
        "#,
    )
    .bind(older_than)
    .bind(batch_limit)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

pub async fn prune_old_dead_letters(
    pool: &PgPool,
    older_than: i64,
    batch_limit: i64,
) -> Result<u64> {
    let res = sqlx::query(
        r#"
        DELETE FROM notification_queue
        WHERE id IN (
            SELECT id FROM notification_queue
            WHERE status = 'dead_letter' AND updated_at < $1
            LIMIT $2
        )
        "#,
    )
    .bind(older_than)
    .bind(batch_limit)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

pub async fn increment_stat(pool: &PgPool, key: &str, delta: i64, now: i64) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO runtime_stats (stat_key, stat_value, updated_at)
        VALUES ($1, $2, $3)
        ON CONFLICT (stat_key) DO UPDATE SET
            stat_value = runtime_stats.stat_value + EXCLUDED.stat_value,
            updated_at = EXCLUDED.updated_at
        "#,
    )
    .bind(key)
    .bind(delta)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_stats_summary(pool: &PgPool, today_start_utc: i64) -> Result<StatsSummary> {
    let ev_row = sqlx::query(
        r#"
        SELECT
            COUNT(*) AS total_events,
            COUNT(*) FILTER (WHERE created_at >= $1 AND reorged = FALSE) AS today_events,
            COUNT(*) FILTER (WHERE notified = TRUE) AS notified_events,
            COUNT(*) FILTER (WHERE filtered_out = TRUE) AS filtered_events,
            COUNT(*) FILTER (WHERE reorged = TRUE) AS reorged_events,
            COUNT(*) FILTER (WHERE is_whale = TRUE AND reorged = FALSE) AS whale_events,
            COUNT(*) FILTER (WHERE reorged = FALSE AND transfer_type = 'transfer') AS type_transfer,
            COUNT(*) FILTER (WHERE reorged = FALSE AND transfer_type = 'buy') AS type_buy,
            COUNT(*) FILTER (WHERE reorged = FALSE AND transfer_type = 'sell') AS type_sell,
            COUNT(*) FILTER (WHERE reorged = FALSE AND transfer_type = 'mint') AS type_mint,
            COUNT(*) FILTER (WHERE reorged = FALSE AND transfer_type = 'burn') AS type_burn,
            COUNT(*) FILTER (WHERE reorged = FALSE AND transfer_type NOT IN ('transfer', 'buy', 'sell', 'mint', 'burn')) AS type_unknown,
            MAX(created_at) AS last_event_at
        FROM transfer_events
        "#,
    )
    .bind(today_start_utc)
    .fetch_one(pool)
    .await?;

    let breakdown = TransferTypeBreakdown {
        transfer: ev_row.get("type_transfer"),
        buy: ev_row.get("type_buy"),
        sell: ev_row.get("type_sell"),
        mint: ev_row.get("type_mint"),
        burn: ev_row.get("type_burn"),
        unknown: ev_row.get("type_unknown"),
    };

    let queue = get_queue_counts(pool).await?;

    let stat_rows = sqlx::query("SELECT stat_key, stat_value FROM runtime_stats")
        .fetch_all(pool)
        .await?;
    let mut summary = StatsSummary {
        total_events: ev_row.get("total_events"),
        today_events: ev_row.get("today_events"),
        notified_events: ev_row.get("notified_events"),
        filtered_events: ev_row.get("filtered_events"),
        reorged_events: ev_row.get("reorged_events"),
        whale_events: ev_row.get("whale_events"),
        type_breakdown: breakdown,
        queue,
        last_event_at: ev_row.get("last_event_at"),
        ..Default::default()
    };

    for r in stat_rows {
        let k: String = r.get("stat_key");
        let v: i64 = r.get("stat_value");
        match k.as_str() {
            "ws_reconnects" => summary.ws_reconnects = v,
            "http_backfill_runs" => summary.http_backfill_runs = v,
            "http_backfill_events" => summary.http_backfill_events = v,
            "rpc_errors" => summary.rpc_errors = v,
            "notifications_sent" => summary.notifications_sent = v,
            "notifications_failed" => summary.notifications_failed = v,
            _ => {}
        }
    }

    Ok(summary)
}

pub async fn upsert_address_rule(pool: &PgPool, rule: &crate::types::AddressRule) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO address_rules (address, checksum_address, label, is_watched, is_ignored, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (address) DO UPDATE SET
            checksum_address = EXCLUDED.checksum_address,
            label = EXCLUDED.label,
            is_watched = EXCLUDED.is_watched,
            is_ignored = EXCLUDED.is_ignored,
            updated_at = EXCLUDED.updated_at
        "#,
    )
    .bind(&rule.address)
    .bind(&rule.checksum_address)
    .bind(&rule.label)
    .bind(rule.is_watched)
    .bind(rule.is_ignored)
    .bind(rule.updated_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn delete_address_rule(pool: &PgPool, address_lower: &str) -> Result<bool> {
    let res = sqlx::query("DELETE FROM address_rules WHERE address = $1")
        .bind(address_lower)
        .execute(pool)
        .await?;
    Ok(res.rows_affected() > 0)
}

fn map_address_rule_row(row: &sqlx::postgres::PgRow) -> crate::types::AddressRule {
    crate::types::AddressRule {
        address: row.get("address"),
        checksum_address: row.get("checksum_address"),
        label: row.get("label"),
        is_watched: row.get("is_watched"),
        is_ignored: row.get("is_ignored"),
        updated_at: row.get("updated_at"),
    }
}

pub async fn list_address_rules(pool: &PgPool) -> Result<Vec<crate::types::AddressRule>> {
    let rows = sqlx::query(
        r#"
        SELECT address, checksum_address, label, is_watched, is_ignored, updated_at
        FROM address_rules
        ORDER BY is_watched DESC, is_ignored DESC, updated_at DESC
        "#,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows.iter().map(map_address_rule_row).collect())
}

pub async fn get_address_rule(
    pool: &PgPool,
    address_lower: &str,
) -> Result<Option<crate::types::AddressRule>> {
    let row = sqlx::query(
        "SELECT address, checksum_address, label, is_watched, is_ignored, updated_at FROM address_rules WHERE address = $1",
    )
    .bind(address_lower)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(map_address_rule_row))
}

pub async fn get_transfers_since(
    pool: &PgPool,
    since_utc_secs: i64,
    limit: i64,
    token_address: Option<&str>,
) -> Result<Vec<TransferEventRecord>> {
    let rows = if let Some(tok) = token_address {
        sqlx::query(
            r#"
            SELECT * FROM transfer_events
            WHERE reorged = FALSE AND block_timestamp >= $1 AND token_address = $2
            ORDER BY block_timestamp DESC, id DESC
            LIMIT $3
            "#,
        )
        .bind(since_utc_secs)
        .bind(tok.to_ascii_lowercase())
        .bind(limit)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query(
            r#"
            SELECT * FROM transfer_events
            WHERE reorged = FALSE AND block_timestamp >= $1
            ORDER BY block_timestamp DESC, id DESC
            LIMIT $2
            "#,
        )
        .bind(since_utc_secs)
        .bind(limit)
        .fetch_all(pool)
        .await?
    };
    Ok(rows.iter().map(map_transfer_row).collect())
}

pub async fn query_transfers(
    pool: &PgPool,
    filter: &TransferQueryFilter,
) -> Result<Vec<TransferEventRecord>> {
    if filter.watched_only && filter.watched_addresses.is_empty() {
        return Ok(Vec::new());
    }

    let mut qb: QueryBuilder<Postgres> =
        QueryBuilder::new("SELECT * FROM transfer_events WHERE reorged = FALSE");

    if let Some(tok) = filter.token_address.as_deref().filter(|s| !s.is_empty()) {
        qb.push(" AND token_address = ");
        qb.push_bind(tok.to_ascii_lowercase());
    }
    if let Some(tt) = filter.transfer_type.as_deref().filter(|s| !s.is_empty()) {
        qb.push(" AND transfer_type = ");
        qb.push_bind(tt.to_ascii_lowercase());
    }
    if filter.whale_only {
        qb.push(" AND is_whale = TRUE");
    }
    if filter.hide_filtered {
        qb.push(" AND filtered_out = FALSE");
    }
    if filter.watched_only {
        qb.push(" AND (LOWER(from_address) IN (");
        {
            let mut sep = qb.separated(", ");
            for a in &filter.watched_addresses {
                sep.push_bind(a.to_ascii_lowercase());
            }
        }
        qb.push(") OR LOWER(to_address) IN (");
        {
            let mut sep = qb.separated(", ");
            for a in &filter.watched_addresses {
                sep.push_bind(a.to_ascii_lowercase());
            }
        }
        qb.push("))");
    }
    if let Some(q) = filter
        .query
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let pattern = escape_like_pattern(&q.to_lowercase());
        qb.push(" AND (LOWER(tx_hash) LIKE ");
        qb.push_bind(pattern.clone());
        qb.push(" ESCAPE '\\' OR LOWER(from_address) LIKE ");
        qb.push_bind(pattern.clone());
        qb.push(" ESCAPE '\\' OR LOWER(to_address) LIKE ");
        qb.push_bind(pattern.clone());
        qb.push(" ESCAPE '\\' OR LOWER(token_symbol) LIKE ");
        qb.push_bind(pattern);
        qb.push(" ESCAPE '\\'");
        if !filter.matched_label_addresses.is_empty() {
            qb.push(" OR LOWER(from_address) IN (");
            {
                let mut sep = qb.separated(", ");
                for a in &filter.matched_label_addresses {
                    sep.push_bind(a.to_ascii_lowercase());
                }
            }
            qb.push(") OR LOWER(to_address) IN (");
            {
                let mut sep = qb.separated(", ");
                for a in &filter.matched_label_addresses {
                    sep.push_bind(a.to_ascii_lowercase());
                }
            }
            qb.push(")");
        }
        qb.push(")");
    }

    qb.push(" ORDER BY block_number DESC, log_index DESC, id DESC LIMIT ");
    qb.push_bind(filter.limit.clamp(1, 200));

    let rows = qb.build().fetch_all(pool).await?;
    Ok(rows.iter().map(map_transfer_row).collect())
}

pub async fn get_notification_statuses_for_keys(
    pool: &PgPool,
    dedupe_keys: &[String],
) -> Result<HashMap<String, (String, Option<String>)>> {
    if dedupe_keys.is_empty() {
        return Ok(HashMap::new());
    }
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT dedupe_key, status, last_error FROM notification_queue WHERE dedupe_key IN (",
    );
    {
        let mut sep = qb.separated(", ");
        for k in dedupe_keys {
            sep.push_bind(k.as_str());
        }
    }
    qb.push(")");
    let rows = qb.build().fetch_all(pool).await?;
    let mut out = HashMap::with_capacity(rows.len());
    for r in rows {
        let k: String = r.get("dedupe_key");
        let st: String = r.get("status");
        let err: Option<String> = r.get("last_error");
        out.insert(k, (st, err));
    }
    Ok(out)
}

pub async fn clear_dead_letter_notifications(pool: &PgPool) -> Result<u64> {
    let res = sqlx::query("DELETE FROM notification_queue WHERE status = 'dead_letter'")
        .execute(pool)
        .await?;
    Ok(res.rows_affected())
}
