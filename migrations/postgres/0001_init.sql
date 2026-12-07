-- PostgreSQL schema for BSC Token Transfer Monitor

CREATE TABLE IF NOT EXISTS system_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS monitored_tokens (
    address TEXT PRIMARY KEY,
    checksum_address TEXT NOT NULL,
    name TEXT NOT NULL,
    symbol TEXT NOT NULL,
    decimals SMALLINT NOT NULL,
    min_transfer_amount TEXT,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    added_by BIGINT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_monitored_tokens_enabled
    ON monitored_tokens (enabled);

CREATE TABLE IF NOT EXISTS recent_blocks (
    block_number BIGINT PRIMARY KEY,
    block_hash TEXT NOT NULL,
    parent_hash TEXT NOT NULL,
    block_timestamp BIGINT NOT NULL,
    processed_at BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_recent_blocks_hash
    ON recent_blocks (block_hash);

CREATE TABLE IF NOT EXISTS transfer_events (
    id BIGSERIAL PRIMARY KEY,
    tx_hash TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    block_number BIGINT NOT NULL,
    block_hash TEXT NOT NULL,
    block_timestamp BIGINT NOT NULL,
    token_address TEXT NOT NULL,
    token_symbol TEXT NOT NULL,
    token_decimals SMALLINT NOT NULL,
    from_address TEXT NOT NULL,
    to_address TEXT NOT NULL,
    amount_raw TEXT NOT NULL,
    amount_formatted TEXT NOT NULL,
    usd_value TEXT,
    transfer_type TEXT NOT NULL,
    is_whale BOOLEAN NOT NULL DEFAULT FALSE,
    from_balance TEXT,
    to_balance TEXT,
    detect_latency_ms BIGINT NOT NULL,
    source TEXT NOT NULL,
    notified BOOLEAN NOT NULL DEFAULT FALSE,
    filtered_out BOOLEAN NOT NULL DEFAULT FALSE,
    reorged BOOLEAN NOT NULL DEFAULT FALSE,
    created_at BIGINT NOT NULL,
    CONSTRAINT uq_transfer_tx_log UNIQUE (tx_hash, log_index)
);

CREATE INDEX IF NOT EXISTS idx_transfer_events_block_number
    ON transfer_events (block_number DESC);
CREATE INDEX IF NOT EXISTS idx_transfer_events_block_hash
    ON transfer_events (block_hash);
CREATE INDEX IF NOT EXISTS idx_transfer_events_token_created
    ON transfer_events (token_address, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_transfer_events_created
    ON transfer_events (created_at DESC);

CREATE TABLE IF NOT EXISTS notification_queue (
    id BIGSERIAL PRIMARY KEY,
    dedupe_key TEXT NOT NULL UNIQUE,
    chat_id TEXT NOT NULL,
    message_html TEXT NOT NULL,
    priority SMALLINT NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    ambiguous_count INTEGER NOT NULL DEFAULT 0,
    next_attempt_at BIGINT NOT NULL,
    lease_until BIGINT,
    telegram_message_id BIGINT,
    last_error TEXT,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_notification_queue_dispatch
    ON notification_queue (status, priority DESC, next_attempt_at ASC, id ASC);
CREATE INDEX IF NOT EXISTS idx_notification_queue_lease
    ON notification_queue (status, lease_until);

CREATE TABLE IF NOT EXISTS runtime_stats (
    stat_key TEXT PRIMARY KEY,
    stat_value BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL
);
