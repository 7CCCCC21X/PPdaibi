-- SQLite migration 0002: address labels, watched wallets, and ignored addresses

CREATE TABLE IF NOT EXISTS address_rules (
    address TEXT PRIMARY KEY,
    checksum_address TEXT NOT NULL,
    label TEXT,
    is_watched INTEGER NOT NULL DEFAULT 0,
    is_ignored INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_address_rules_flags
    ON address_rules (is_watched, is_ignored);
