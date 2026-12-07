-- Additional covering indexes for transfer feed, period summaries, and notification queue maintenance

CREATE INDEX IF NOT EXISTS idx_transfer_events_feed
    ON transfer_events (reorged, block_number DESC, log_index DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_transfer_events_block_ts
    ON transfer_events (reorged, block_timestamp DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_transfer_events_token_ts
    ON transfer_events (token_address, reorged, block_timestamp DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_notification_queue_status_updated
    ON notification_queue (status, updated_at DESC, id DESC);
