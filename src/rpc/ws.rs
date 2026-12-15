use crate::config::redact_url;
use crate::db::Database;
use crate::rpc::http::HttpRpcPool;
use crate::rpc::RpcRuntimeState;
use crate::types::{
    parse_hex_u64, parse_transfer_log, EventSource, ParsedTransferLog, RpcBlockHeader, RpcLog,
    TRANSFER_EVENT_TOPIC,
};
use alloy_primitives::Address;
use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Notify};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(12);
const WS_PING_INTERVAL: Duration = Duration::from_secs(15);
const WS_IDLE_TIMEOUT: Duration = Duration::from_secs(35);

pub struct WsSubscriber {
    urls: Vec<String>,
    http_pool: Arc<HttpRpcPool>,
    runtime_state: Arc<RpcRuntimeState>,
    db: Database,
    tokens_rx: watch::Receiver<Vec<Address>>,
    event_tx: mpsc::Sender<ParsedTransferLog>,
    reconnect_notify: Arc<Notify>,
    shutdown_rx: watch::Receiver<bool>,
}

impl WsSubscriber {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        urls: Vec<String>,
        http_pool: Arc<HttpRpcPool>,
        runtime_state: Arc<RpcRuntimeState>,
        db: Database,
        tokens_rx: watch::Receiver<Vec<Address>>,
        event_tx: mpsc::Sender<ParsedTransferLog>,
        reconnect_notify: Arc<Notify>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            urls,
            http_pool,
            runtime_state,
            db,
            tokens_rx,
            event_tx,
            reconnect_notify,
            shutdown_rx,
        }
    }

    pub async fn run(mut self) {
        if self.urls.is_empty() {
            warn!("No BSC_WS_RPC_URLS configured; running in HTTP-polling fallback mode only");
            self.runtime_state.set_ws_disconnected(None);
            let _ = self.shutdown_rx.changed().await;
            return;
        }

        let mut url_idx = 0usize;
        let mut backoff_secs = 1u64;
        let mut had_connected_before = false;

        loop {
            if *self.shutdown_rx.borrow() {
                info!("WebSocket subscriber received shutdown signal");
                break;
            }

            let url = self.urls[url_idx % self.urls.len()].clone();
            let redacted = redact_url(&url);
            info!(endpoint = %redacted, "Connecting to BSC WebSocket RPC");

            match self
                .run_session(&url, &redacted, had_connected_before)
                .await
            {
                Ok(SessionExit::Shutdown) => {
                    info!("WebSocket subscriber shutting down cleanly");
                    break;
                }
                Ok(SessionExit::Disconnected(reason)) => {
                    warn!(endpoint = %redacted, reason = %reason, "WebSocket session ended; will reconnect");
                    had_connected_before = true;
                    backoff_secs = 1;
                }
                Err(e) => {
                    warn!(endpoint = %redacted, error = %e, "WebSocket connection/session error");
                    let _ = self.db.increment_stat("rpc_errors", 1).await;
                }
            }

            self.runtime_state.set_ws_disconnected(Some(redacted));
            let _ = self.db.increment_stat("ws_reconnects", 1).await;

            // Rotate to next WS node
            url_idx = (url_idx + 1) % self.urls.len();

            // Jittered exponential backoff (1s -> 2s -> 4s -> ... -> 30s)
            let jitter_ms = rand::random::<u64>() % 500;
            let sleep_dur = Duration::from_secs(backoff_secs) + Duration::from_millis(jitter_ms);
            backoff_secs = (backoff_secs * 2).min(30);

            tokio::select! {
                _ = tokio::time::sleep(sleep_dur) => {}
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    }

    async fn run_session(
        &mut self,
        url: &str,
        redacted: &str,
        is_reconnect: bool,
    ) -> Result<SessionExit> {
        let (ws_stream, _) = tokio::time::timeout(WS_CONNECT_TIMEOUT, connect_async(url))
            .await
            .context("WebSocket handshake timed out")?
            .map_err(|e| {
                let sanitized = e.to_string().replace(url, redacted);
                anyhow!("WebSocket connection failed: {sanitized}")
            })?;

        let (mut write, mut read) = ws_stream.split();
        let mut next_req_id = 1u64;

        // Track pending subscribe request IDs -> kind
        let mut pending_logs_req_id: Option<u64> = None;
        let mut stale_logs_req_ids: HashSet<u64> = HashSet::new();
        let mut logs_sub_id: Option<String> = None;
        let mut heads_sub_id: Option<String> = None;

        // Subscribe to newHeads for live block tip + header cache + heartbeat
        let heads_req = next_req_id;
        next_req_id += 1;
        let mut pending_heads_req_id: Option<u64> = Some(heads_req);
        let heads_sub = json!({
            "jsonrpc": "2.0",
            "id": heads_req,
            "method": "eth_subscribe",
            "params": ["newHeads"]
        });
        write
            .send(Message::Text(heads_sub.to_string().into()))
            .await
            .context("failed to send newHeads subscribe")?;

        // Subscribe to Transfer logs for all active monitored tokens
        let current_tokens = self.tokens_rx.borrow_and_update().clone();
        if !current_tokens.is_empty() {
            let logs_req = next_req_id;
            next_req_id += 1;
            pending_logs_req_id = Some(logs_req);
            let sub_payload = build_logs_subscribe_payload(logs_req, &current_tokens);
            write
                .send(Message::Text(sub_payload.to_string().into()))
                .await
                .context("failed to send logs subscribe")?;
        }

        self.runtime_state.set_ws_connected(redacted.to_string());
        info!(
            endpoint = %redacted,
            token_count = current_tokens.len(),
            is_reconnect,
            "Connected to BSC WebSocket RPC and subscribed"
        );

        // Immediately trigger HTTP backfill to close any gap from startup or disconnect
        self.reconnect_notify.notify_one();

        let mut ping_interval = tokio::time::interval(WS_PING_INTERVAL);
        ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_activity = Instant::now();

        loop {
            tokio::select! {
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        let _ = write.send(Message::Close(None)).await;
                        return Ok(SessionExit::Shutdown);
                    }
                }
                res = self.tokens_rx.changed() => {
                    if res.is_err() {
                        let _ = write.send(Message::Close(None)).await;
                        return Ok(SessionExit::Shutdown);
                    }
                    let updated_tokens = self.tokens_rx.borrow_and_update().clone();
                    info!(token_count = updated_tokens.len(), "Monitored token list changed; refreshing WebSocket logs subscription");
                    if let Some(old_req) = pending_logs_req_id.take() {
                        stale_logs_req_ids.insert(old_req);
                    }
                    if let Some(old_id) = logs_sub_id.take() {
                        let req_id = next_req_id;
                        next_req_id += 1;
                        let unsub = json!({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "method": "eth_unsubscribe",
                            "params": [old_id]
                        });
                        if let Err(e) = write.send(Message::Text(unsub.to_string().into())).await {
                            return Ok(SessionExit::Disconnected(format!("unsubscribe write error: {e}")));
                        }
                    }
                    if !updated_tokens.is_empty() {
                        let req_id = next_req_id;
                        next_req_id += 1;
                        pending_logs_req_id = Some(req_id);
                        let sub_payload = build_logs_subscribe_payload(req_id, &updated_tokens);
                        if let Err(e) = write.send(Message::Text(sub_payload.to_string().into())).await {
                            return Ok(SessionExit::Disconnected(format!("resubscribe write error: {e}")));
                        }
                    }
                }
                _ = ping_interval.tick() => {
                    if last_activity.elapsed() > WS_IDLE_TIMEOUT {
                        return Ok(SessionExit::Disconnected(format!(
                            "no WS activity for {}s (stale connection)",
                            last_activity.elapsed().as_secs()
                        )));
                    }
                    if let Err(e) = write.send(Message::Ping(Vec::new().into())).await {
                        return Ok(SessionExit::Disconnected(format!("ping send failed: {e}")));
                    }
                }
                frame = read.next() => {
                    match frame {
                        Some(Ok(Message::Text(text))) => {
                            last_activity = Instant::now();
                            self.runtime_state.touch_ws_message();
                            match serde_json::from_str::<Value>(&text) {
                                Ok(val) => {
                                    if let Some(id) = val.get("id").and_then(|v| v.as_u64()) {
                                        if let Some(err) = val.get("error") {
                                            if stale_logs_req_ids.remove(&id) {
                                                debug!(endpoint = %redacted, id, error = %err, "Ignoring error for stale WS logs subscription");
                                                continue;
                                            }
                                            if Some(id) == pending_logs_req_id {
                                                return Err(anyhow!("logs eth_subscribe rejected: {err}"));
                                            }
                                            warn!(endpoint = %redacted, id, error = %err, "WS RPC subscription returned error");
                                            continue;
                                        }
                                        if let Some(sub_id) = val.get("result").and_then(|v| v.as_str()) {
                                            if stale_logs_req_ids.remove(&id) {
                                                let unsub_req = next_req_id;
                                                next_req_id += 1;
                                                let unsub = json!({
                                                    "jsonrpc": "2.0",
                                                    "id": unsub_req,
                                                    "method": "eth_unsubscribe",
                                                    "params": [sub_id]
                                                });
                                                if let Err(e) = write.send(Message::Text(unsub.to_string().into())).await {
                                                    return Ok(SessionExit::Disconnected(format!("stale unsubscribe write error: {e}")));
                                                }
                                                debug!(endpoint = %redacted, sub_id, "Unsubscribed late-arriving stale WS logs subscription");
                                                continue;
                                            }
                                            if Some(id) == pending_logs_req_id {
                                                logs_sub_id = Some(sub_id.to_string());
                                                pending_logs_req_id = None;
                                                info!(endpoint = %redacted, sub_id, "WS Transfer logs subscription active");
                                            } else if Some(id) == pending_heads_req_id {
                                                heads_sub_id = Some(sub_id.to_string());
                                                pending_heads_req_id = None;
                                                debug!(endpoint = %redacted, sub_id, "WS newHeads subscription active");
                                            }
                                        }
                                        continue;
                                    }

                                    if val.get("method").and_then(|m| m.as_str()) == Some("eth_subscription") {
                                        let Some(params) = val.get("params") else { continue };
                                        let Some(sub) = params.get("subscription").and_then(|s| s.as_str()) else { continue };
                                        let Some(result) = params.get("result") else { continue };

                                        if Some(sub) == logs_sub_id.as_deref() {
                                            let detected_ms = Utc::now().timestamp_millis();
                                            match serde_json::from_value::<RpcLog>(result.clone()) {
                                                Ok(raw_log) => {
                                                    if let Some(parsed) = parse_transfer_log(&raw_log, EventSource::Ws, detected_ms) {
                                                        tokio::select! {
                                                            send_res = self.event_tx.send(parsed) => {
                                                                if send_res.is_err() {
                                                                    return Ok(SessionExit::Shutdown);
                                                                }
                                                            }
                                                            _ = self.shutdown_rx.changed() => {
                                                                if *self.shutdown_rx.borrow() {
                                                                    return Ok(SessionExit::Shutdown);
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                                Err(e) => {
                                                    debug!(error = %e, "Failed to parse WS log frame");
                                                }
                                            }
                                        } else if Some(sub) == heads_sub_id.as_deref() {
                                            if let Ok(header) = serde_json::from_value::<RpcBlockHeader>(result.clone()) {
                                                if let Ok(num) = parse_hex_u64(&header.number) {
                                                    self.runtime_state.update_latest_chain_block(num);
                                                }
                                                self.http_pool.cache_block_header(header).await;
                                            }
                                        }
                                    }
                                }
                                Err(e) => {
                                    debug!(error = %e, "Non-JSON WebSocket text frame ignored");
                                }
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            last_activity = Instant::now();
                            let _ = write.send(Message::Pong(payload)).await;
                        }
                        Some(Ok(Message::Pong(_))) => {
                            last_activity = Instant::now();
                        }
                        Some(Ok(Message::Close(frame))) => {
                            return Ok(SessionExit::Disconnected(format!("server closed WS: {frame:?}")));
                        }
                        Some(Ok(_)) => {
                            last_activity = Instant::now();
                        }
                        Some(Err(e)) => {
                            return Ok(SessionExit::Disconnected(format!("WS stream error: {e}")));
                        }
                        None => {
                            return Ok(SessionExit::Disconnected("WS stream EOF".to_string()));
                        }
                    }
                }
            }
        }
    }
}

enum SessionExit {
    Shutdown,
    Disconnected(String),
}

fn build_logs_subscribe_payload(req_id: u64, tokens: &[Address]) -> Value {
    let addr_param: Value = if tokens.len() == 1 {
        json!(format!("{:#x}", tokens[0]))
    } else {
        json!(tokens.iter().map(|a| format!("{a:#x}")).collect::<Vec<_>>())
    };
    json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "method": "eth_subscribe",
        "params": [
            "logs",
            {
                "address": addr_param,
                "topics": [format!("{TRANSFER_EVENT_TOPIC:#x}")]
            }
        ]
    })
}
