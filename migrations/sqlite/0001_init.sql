-- SQLite schema for BSC Token Transfer Monitor

CREATE TABLE IF NOT EXISTS system_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS monitored_tokens (
    address TEXT PRIMARY KEY,
    checksum_address TEXT NOT NULL,
    name TEXT NOT NULL,
    symbol TEXT NOT NULL,
    decimals INTEGER NOT NULL,
    min_transfer_amount TEXT,
    enabled INTEGER NOT NULL DEFAULT 1,
    added_by INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_monitored_tokens_enabled
    ON monitored_tokens (enabled);

CREATE TABLE IF NOT EXISTS recent_blocks (
    block_number INTEGER PRIMARY KEY,
    block_hash TEXT NOT NULL,
    parent_hash TEXT NOT NULL,
    block_timestamp INTEGER NOT NULL,
    processed_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_recent_blocks_hash
    ON recent_blocks (block_hash);

CREATE TABLE IF NOT EXISTS transfer_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tx_hash TEXT NOT NULL,
    log_index INTEGER NOT NULL,
    block_number INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    block_timestamp INTEGER NOT NULL,
    token_address TEXT NOT NULL,
    token_symbol TEXT NOT NULL,
    token_decimals INTEGER NOT NULL,
    from_address TEXT NOT NULL,
    to_address TEXT NOT NULL,
    amount_raw TEXT NOT NULL,
    amount_formatted TEXT NOT NULL,
    usd_value TEXT,
    transfer_type TEXT NOT NULL,
    is_whale INTEGER NOT NULL DEFAULT 0,
    from_balance TEXT,
    to_balance TEXT,
    detect_latency_ms INTEGER NOT NULL,
    source TEXT NOT NULL,
    notified INTEGER NOT NULL DEFAULT 0,
    filtered_out INTEGER NOT NULL DEFAULT 0,
    reorged INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    UNIQUE (tx_hash, log_index)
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
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dedupe_key TEXT NOT NULL UNIQUE,
    chat_id TEXT NOT NULL,
    message_html TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    ambiguous_count INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    lease_until INTEGER,
    telegram_message_id INTEGER,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_notification_queue_dispatch
    ON notification_queue (status, priority DESC, next_attempt_at ASC, id ASC);
CREATE INDEX IF NOT EXISTS idx_notification_queue_lease
    ON notification_queue (status, lease_until);

CREATE TABLE IF NOT EXISTS runtime_stats (
    stat_key TEXT PRIMARY KEY,
    stat_value INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
);
