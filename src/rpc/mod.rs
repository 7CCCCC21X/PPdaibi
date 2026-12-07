pub mod http;
pub mod ws;

use chrono::Utc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::RwLock;

pub struct RpcRuntimeState {
    ws_connected: AtomicBool,
    ws_enabled: AtomicBool,
    active_ws_url: RwLock<Option<String>>,
    ws_disconnected_since: AtomicI64,
    last_ws_message_at: AtomicI64,
    latest_chain_block: AtomicU64,
    last_processed_block: AtomicU64,
}

#[derive(Debug, Clone)]
pub struct RpcTelemetrySnapshot {
    pub ws_enabled: bool,
    pub ws_connected: bool,
    pub active_ws_url: Option<String>,
    pub ws_disconnected_secs: u64,
    pub last_ws_message_at: Option<i64>,
    pub latest_chain_block: u64,
    pub last_processed_block: u64,
    pub block_lag: u64,
}

impl RpcRuntimeState {
    pub fn new(ws_enabled: bool) -> Self {
        let now = Utc::now().timestamp();
        Self {
            ws_connected: AtomicBool::new(false),
            ws_enabled: AtomicBool::new(ws_enabled),
            active_ws_url: RwLock::new(None),
            ws_disconnected_since: AtomicI64::new(if ws_enabled { now } else { 0 }),
            last_ws_message_at: AtomicI64::new(0),
            latest_chain_block: AtomicU64::new(0),
            last_processed_block: AtomicU64::new(0),
        }
    }

    pub fn set_ws_connected(&self, url_redacted: String) {
        self.ws_connected.store(true, Ordering::Relaxed);
        self.ws_disconnected_since.store(0, Ordering::Relaxed);
        self.last_ws_message_at
            .store(Utc::now().timestamp(), Ordering::Relaxed);
        *self.active_ws_url.write().unwrap() = Some(url_redacted);
    }

    pub fn set_ws_disconnected(&self, _last_url: Option<String>) {
        let was_connected = self.ws_connected.swap(false, Ordering::Relaxed);
        if was_connected || self.ws_disconnected_since.load(Ordering::Relaxed) == 0 {
            self.ws_disconnected_since
                .store(Utc::now().timestamp(), Ordering::Relaxed);
        }
        *self.active_ws_url.write().unwrap() = None;
    }

    pub fn touch_ws_message(&self) {
        self.last_ws_message_at
            .store(Utc::now().timestamp(), Ordering::Relaxed);
    }

    pub fn update_latest_chain_block(&self, block: u64) {
        self.latest_chain_block.fetch_max(block, Ordering::Relaxed);
    }

    pub fn set_last_processed_block(&self, block: u64) {
        self.last_processed_block.store(block, Ordering::Relaxed);
    }

    pub fn advance_last_processed_block(&self, block: u64) {
        self.last_processed_block
            .fetch_max(block, Ordering::Relaxed);
    }

    pub fn latest_chain_block(&self) -> u64 {
        self.latest_chain_block.load(Ordering::Relaxed)
    }

    pub fn last_processed_block(&self) -> u64 {
        self.last_processed_block.load(Ordering::Relaxed)
    }

    pub fn snapshot(&self) -> RpcTelemetrySnapshot {
        let now = Utc::now().timestamp();
        let ws_enabled = self.ws_enabled.load(Ordering::Relaxed);
        let ws_connected = self.ws_connected.load(Ordering::Relaxed);
        let disconnected_since = self.ws_disconnected_since.load(Ordering::Relaxed);
        let ws_disconnected_secs = if ws_enabled && !ws_connected && disconnected_since > 0 {
            now.saturating_sub(disconnected_since).max(0) as u64
        } else {
            0
        };
        let last_msg = self.last_ws_message_at.load(Ordering::Relaxed);
        let latest = self.latest_chain_block.load(Ordering::Relaxed);
        let processed = self.last_processed_block.load(Ordering::Relaxed);
        RpcTelemetrySnapshot {
            ws_enabled,
            ws_connected,
            active_ws_url: self.active_ws_url.read().unwrap().clone(),
            ws_disconnected_secs,
            last_ws_message_at: if last_msg > 0 { Some(last_msg) } else { None },
            latest_chain_block: latest,
            last_processed_block: processed,
            block_lag: latest.saturating_sub(processed),
        }
    }
}
