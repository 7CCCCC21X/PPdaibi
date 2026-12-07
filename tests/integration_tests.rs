use alloy_primitives::{address, Address, B256, U256};
use bsc_token_monitor::alerts::{AlertKind, AlertManager};
use bsc_token_monitor::config::Config;
use bsc_token_monitor::db::Database;
use bsc_token_monitor::enrich::price::PriceService;
use bsc_token_monitor::enrich::EnrichmentService;
use bsc_token_monitor::health::{build_health_router, HealthState};
use bsc_token_monitor::math::parse_decimal_to_u256;
use bsc_token_monitor::monitor::reconciler::BlockReconciler;
use bsc_token_monitor::monitor::{EventProcessor, MonitorState};
use bsc_token_monitor::rpc::http::HttpRpcPool;
use bsc_token_monitor::rpc::ws::WsSubscriber;
use bsc_token_monitor::rpc::RpcRuntimeState;
use bsc_token_monitor::telegram::commands::CommandHandler;
use bsc_token_monitor::telegram::dispatcher::NotificationDispatcher;
use bsc_token_monitor::telegram::{TelegramClient, TgCallbackQuery, TgChat, TgMessage, TgUser};
use bsc_token_monitor::types::{
    address_checksum, address_key, EventSource, MonitoredToken, ParsedTransferLog,
    RecentBlockRecord, TRANSFER_EVENT_TOPIC,
};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::NamedTempFile;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch, Notify};
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const TOKEN_ADDR: Address = address!("8888cef3923385c7f90ade66d09f41fb16668888");
const TOKEN2_ADDR: Address = address!("55d398326f99059ff775485246999027b3197955");
const USER_FROM: Address = address!("1111111111111111111111111111111111111111");
const USER_TO: Address = address!("2222222222222222222222222222222222222222");

fn test_token(addr: Address, symbol: &str, name: &str, decimals: u8) -> MonitoredToken {
    let now = Utc::now().timestamp();
    MonitoredToken {
        address: address_key(addr),
        checksum_address: address_checksum(addr),
        name: name.to_string(),
        symbol: symbol.to_string(),
        decimals,
        min_transfer_amount: None,
        enabled: true,
        added_by: None,
        created_at: now,
        updated_at: now,
    }
}

fn test_config(
    http_urls: Vec<String>,
    ws_urls: Vec<String>,
    tg_base: String,
    dex_base: String,
    db_url: String,
) -> Arc<Config> {
    Arc::new(Config {
        telegram_bot_token: "test_token".to_string(),
        telegram_chat_id: "-100999".to_string(),
        telegram_admin_ids: HashSet::from([42_i64]),
        telegram_api_base_url: tg_base,
        dexscreener_api_base_url: dex_base,
        bsc_ws_rpc_urls: ws_urls,
        bsc_http_rpc_urls: http_urls,
        database_url: db_url,
        initial_token_addresses: vec![TOKEN_ADDR],
        min_transfer_amount: "0".to_string(),
        ignore_zero_value_transfers: true,
        tz: "Asia/Shanghai".to_string(),
        port: 0,
        whale_threshold_usd: Some(Decimal::from(10_000u64)),
        whale_threshold_amount: None,
        backfill_chunk_size: 20,
        max_catchup_blocks: 10_000,
        reconcile_interval_secs: 5,
        reorg_lookback_blocks: 20,
        notify_on_reorg: true,
        enrichment_timeout_ms: 800,
        price_cache_ttl_secs: 60,
        alert_cooldown_secs: 60,
        ws_disconnect_alert_secs: 30,
        sync_lag_alert_blocks: 100,
        queue_backlog_alert_threshold: 20,
        telegram_min_interval_ms: 10,
        max_retry_attempts: 4,
        retry_on_ambiguous_send: true,
        known_dex_pools: HashSet::new(),
        web_admin_token: Some("secret_web_pass".to_string()),
    })
}

fn padded_topic(addr: Address) -> String {
    format!("0x000000000000000000000000{}", hex::encode(addr.as_slice()))
}

fn encode_u256_hex(val: U256) -> String {
    format!("0x{:064x}", val)
}

fn encode_abi_string_hex(s: &str) -> String {
    let bytes = s.as_bytes();
    let padded_len = bytes.len().div_ceil(32) * 32;
    let mut out = vec![0u8; 64 + padded_len];
    out[31] = 32;
    out[63] = bytes.len() as u8;
    out[64..64 + bytes.len()].copy_from_slice(bytes);
    format!("0x{}", hex::encode(out))
}

#[tokio::test]
async fn test_end_to_end_ws_capture_dedup_and_concurrent_burst() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    // 1. Mock Telegram API capturing sent HTML messages
    let tg_server = MockServer::start().await;
    let captured_msgs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = Arc::clone(&captured_msgs);

    Mock::given(method("POST"))
        .and(path("/bottest_token/sendMessage"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            if let Some(txt) = body.get("text").and_then(|v| v.as_str()) {
                captured_clone.lock().unwrap().push(txt.to_string());
            }
            ResponseTemplate::new(200).set_body_json(json!({
                "ok": true,
                "result": { "message_id": 1001 }
            }))
        })
        .mount(&tg_server)
        .await;

    // 2. Mock DexScreener API returning $0.02 price
    let dex_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!(
            "/token-pairs/v1/bsc/{}",
            address_key(TOKEN_ADDR)
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {
                "chainId": "bsc",
                "pairAddress": "0x3333333333333333333333333333333333333333",
                "priceUsd": "0.02",
                "liquidity": { "usd": 250000.0 }
            }
        ])))
        .mount(&dex_server)
        .await;

    // 3. Mock BSC HTTP RPC supporting batch enrichment
    let rpc_server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(|req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let handle_one = |item: &Value| -> Value {
                let id = item.get("id").cloned().unwrap_or(json!(1));
                let m = item.get("method").and_then(|v| v.as_str()).unwrap_or("");
                let result = match m {
                    "eth_call" => json!(encode_u256_hex(
                        parse_decimal_to_u256("5000000", 18).unwrap()
                    )),
                    "eth_getTransactionReceipt" => json!({
                        "transactionHash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "from": format!("{USER_FROM:#x}"),
                        "to": format!("{TOKEN_ADDR:#x}"),
                        "status": "0x1",
                        "logs": []
                    }),
                    "eth_getBlockByNumber" => json!({
                        "number": "0x3e8",
                        "hash": "0x1111111111111111111111111111111111111111111111111111111111111111",
                        "parentHash": "0x0000000000000000000000000000000000000000000000000000000000000000",
                        "timestamp": format!("0x{:x}", Utc::now().timestamp())
                    }),
                    _ => Value::Null,
                };
                json!({ "jsonrpc": "2.0", "id": id, "result": result })
            };

            if let Some(arr) = body.as_array() {
                let res: Vec<Value> = arr.iter().map(handle_one).collect();
                ResponseTemplate::new(200).set_body_json(res)
            } else {
                ResponseTemplate::new(200).set_body_json(handle_one(&body))
            }
        })
        .mount(&rpc_server)
        .await;

    // 4. Local mock WebSocket RPC server pushing a live whale Transfer + duplicate
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_url = format!("ws://{ws_addr}");

    let ws_server_task = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let mut logs_sub_id: Option<String> = None;

        while let Some(Ok(msg)) = ws.next().await {
            if let Message::Text(txt) = msg {
                let v: Value = serde_json::from_str(&txt).unwrap();
                let id = v["id"].as_u64().unwrap();
                let kind = v["params"][0].as_str().unwrap_or("");
                if kind == "newHeads" {
                    let _ = ws
                        .send(Message::Text(
                            json!({"jsonrpc":"2.0","id":id,"result":"0xhead_sub"})
                                .to_string()
                                .into(),
                        ))
                        .await;
                } else if kind == "logs" {
                    logs_sub_id = Some("0xlog_sub".to_string());
                    let _ = ws
                        .send(Message::Text(
                            json!({"jsonrpc":"2.0","id":id,"result":"0xlog_sub"})
                                .to_string()
                                .into(),
                        ))
                        .await;
                    break;
                }
            }
        }

        if let Some(sub_id) = logs_sub_id {
            // Send 1,000,000 PREDICT ($20,000 -> whale!) twice to verify WS dedup
            let whale_amount = parse_decimal_to_u256("1000000", 18).unwrap();
            let notif = json!({
                "jsonrpc": "2.0",
                "method": "eth_subscription",
                "params": {
                    "subscription": sub_id,
                    "result": {
                        "address": format!("{TOKEN_ADDR:#x}"),
                        "topics": [
                            format!("{TRANSFER_EVENT_TOPIC:#x}"),
                            padded_topic(USER_FROM),
                            padded_topic(USER_TO)
                        ],
                        "data": encode_u256_hex(whale_amount),
                        "blockNumber": "0x3e8",
                        "transactionHash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "logIndex": "0x0",
                        "blockHash": "0x1111111111111111111111111111111111111111111111111111111111111111",
                        "removed": false,
                        "blockTimestamp": format!("0x{:x}", Utc::now().timestamp())
                    }
                }
            });
            let _ = ws.send(Message::Text(notif.to_string().into())).await;
            let _ = ws.send(Message::Text(notif.to_string().into())).await;

            // Keep socket open briefly
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });

    // 5. Wire system
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let tok = test_token(TOKEN_ADDR, "PREDICT", "Predict", 18);
    db.upsert_token(&tok).await.unwrap();
    let cfg = test_config(
        vec![rpc_server.uri()],
        vec![ws_url],
        tg_server.uri(),
        dex_server.uri(),
        "sqlite::memory:".to_string(),
    );
    let http_pool = HttpRpcPool::new(cfg.bsc_http_rpc_urls.clone()).unwrap();
    let rpc_state = Arc::new(RpcRuntimeState::new(true));
    let (monitor_state, tokens_rx) = MonitorState::new(vec![tok], false, "0".to_string());
    let price_service = PriceService::new(cfg.dexscreener_api_base_url.clone(), 60, HashSet::new());
    let enrichment = EnrichmentService::new(Arc::clone(&http_pool), price_service, 800);
    let tg = TelegramClient::new(
        cfg.telegram_api_base_url.clone(),
        cfg.telegram_bot_token.clone(),
    )
    .unwrap();

    let wake_disp = Arc::new(Notify::new());
    let reconcile_notify = Arc::new(Notify::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (event_tx, event_rx) = mpsc::channel(256);

    let processor = EventProcessor::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&http_pool),
        enrichment,
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake_disp),
        Arc::clone(&reconcile_notify),
    );

    let disp_handle = tokio::spawn(
        NotificationDispatcher::new(
            db.clone(),
            Arc::clone(&tg),
            Arc::clone(&wake_disp),
            10,
            4,
            true,
            shutdown_rx.clone(),
        )
        .run(),
    );
    let proc_clone = Arc::clone(&processor);
    let consumer_handle = tokio::spawn(proc_clone.run_ws_consumer(event_rx, shutdown_rx.clone()));
    let ws_handle = tokio::spawn(
        WsSubscriber::new(
            cfg.bsc_ws_rpc_urls.clone(),
            Arc::clone(&http_pool),
            Arc::clone(&rpc_state),
            db.clone(),
            tokens_rx,
            event_tx,
            Arc::clone(&reconcile_notify),
            shutdown_rx.clone(),
        )
        .run(),
    );

    // Wait until WS whale event arrives and is delivered to Telegram
    for _ in 0..40 {
        if !captured_msgs.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Now test concurrent burst of 12 batch transfers (same tx_hash, log_index 1..=12) + duplicates
    let mut join_set = tokio::task::JoinSet::new();
    let batch_tx = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        .parse::<B256>()
        .unwrap();
    let batch_bh = "0x2222222222222222222222222222222222222222222222222222222222222222"
        .parse::<B256>()
        .unwrap();
    for log_idx in 1..=12u32 {
        for _dup in 0..2 {
            let p = Arc::clone(&processor);
            join_set.spawn(async move {
                p.process_log(ParsedTransferLog {
                    token_address: TOKEN_ADDR,
                    from: USER_FROM,
                    to: USER_TO,
                    amount: parse_decimal_to_u256("100", 18).unwrap(),
                    tx_hash: batch_tx,
                    log_index: log_idx,
                    block_number: 1001,
                    block_hash: batch_bh,
                    block_timestamp: Some(Utc::now().timestamp() as u64),
                    removed: false,
                    detected_at_ms: Utc::now().timestamp_millis(),
                    source: EventSource::Ws,
                })
                .await
            });
        }
    }
    while join_set.join_next().await.is_some() {}

    // Wait for dispatcher to drain all 13 messages (1 whale + 12 batch)
    for _ in 0..60 {
        if captured_msgs.lock().unwrap().len() >= 13 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = shutdown_tx.send(true);
    let _ = ws_server_task.await;
    let _ = ws_handle.await;
    let _ = consumer_handle.await;
    let _ = disp_handle.await;

    let msgs = captured_msgs.lock().unwrap();
    assert_eq!(
        msgs.len(),
        13,
        "expected exactly 13 deduplicated Telegram alerts"
    );
    let whale_msg = &msgs[0];
    assert!(whale_msg.contains("大额转账预警"));
    assert!(whale_msg.contains("1,000,000 PREDICT"));
    assert!(whale_msg.contains("$20,000.00"));
    assert!(whale_msg.contains("普通转账"));
    assert!(whale_msg.contains("5,000,000 PREDICT"));
    assert!(whale_msg.contains("UTC+8"));
    assert!(whale_msg.contains("https://bscscan.com/tx/0xaaaa"));
}

#[tokio::test]
async fn test_restart_persistence_backfill_and_reorg_handling() {
    let tmp = NamedTempFile::new().unwrap();
    let db_url = format!("sqlite://{}?mode=rwc", tmp.path().display());

    // Phase 1: Initial run records block 500 with an event that will later be reorged
    {
        let db = Database::connect(&db_url).await.unwrap();
        let tok = test_token(TOKEN_ADDR, "PREDICT", "Predict", 18);
        db.upsert_token(&tok).await.unwrap();
        db.set_last_processed_block(500).await.unwrap();
        db.set_min_transfer_amount("0").await.unwrap();
        db.upsert_recent_block(&RecentBlockRecord {
            block_number: 500,
            block_hash: "0xold_hash_500".to_string(),
            parent_hash: "0xparent_499".to_string(),
            block_timestamp: 1_730_000_000,
            processed_at: Utc::now().timestamp(),
        })
        .await
        .unwrap();

        let ev = bsc_token_monitor::types::NewTransferEvent {
            tx_hash: "0xdead000000000000000000000000000000000000000000000000000000000500"
                .to_string(),
            log_index: 0,
            block_number: 500,
            block_hash: "0xold_hash_500".to_string(),
            block_timestamp: 1_730_000_000,
            token_address: address_key(TOKEN_ADDR),
            token_symbol: "PREDICT".to_string(),
            token_decimals: 18,
            from_address: address_checksum(USER_FROM),
            to_address: address_checksum(USER_TO),
            amount_raw: "100000000000000000000".to_string(),
            amount_formatted: "100".to_string(),
            usd_value: None,
            transfer_type: "transfer".to_string(),
            is_whale: false,
            from_balance: None,
            to_balance: None,
            detect_latency_ms: 100,
            source: "ws".to_string(),
            notified: true,
            filtered_out: false,
            created_at: Utc::now().timestamp(),
        };
        db.record_transfer_and_enqueue(&ev, None).await.unwrap();
    }

    // Phase 2: Simulated process restart after downtime + reorg at block 500 + missed tx in block 505
    let rpc_server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(|req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let handle_one = |item: &Value| -> Value {
                let id = item.get("id").cloned().unwrap_or(json!(1));
                let m = item.get("method").and_then(|v| v.as_str()).unwrap_or("");
                let result = match m {
                    "eth_blockNumber" => json!("0x1f9"), // block 505
                    "eth_getBlockByNumber" => {
                        let bhex = item["params"][0].as_str().unwrap_or("0x1f4");
                        if bhex == "0x1f4" {
                            // Reorged canonical block 500 has NEW hash!
                            json!({
                                "number": "0x1f4",
                                "hash": "0xnew_canonical_hash_500",
                                "parentHash": "0xparent_499",
                                "timestamp": "0x67200000"
                            })
                        } else {
                            json!({
                                "number": bhex,
                                "hash": format!("0xcanonical_{bhex}"),
                                "parentHash": "0xparent",
                                "timestamp": "0x67200010"
                            })
                        }
                    }
                    "eth_getLogs" => json!([
                        {
                            "address": format!("{TOKEN_ADDR:#x}"),
                            "topics": [
                                format!("{TRANSFER_EVENT_TOPIC:#x}"),
                                padded_topic(USER_FROM),
                                padded_topic(USER_TO)
                            ],
                            "data": encode_u256_hex(parse_decimal_to_u256("777", 18).unwrap()),
                            "blockNumber": "0x1f9",
                            "transactionHash": "0xfeed000000000000000000000000000000000000000000000000000000000505",
                            "logIndex": "0x2",
                            "blockHash": "0x2222222222222222222222222222222222222222222222222222222222222505",
                            "removed": false,
                            "blockTimestamp": "0x67200010"
                        }
                    ]),
                    _ => Value::Null,
                };
                json!({ "jsonrpc": "2.0", "id": id, "result": result })
            };
            if let Some(arr) = body.as_array() {
                ResponseTemplate::new(200).set_body_json(arr.iter().map(handle_one).collect::<Vec<_>>())
            } else {
                ResponseTemplate::new(200).set_body_json(handle_one(&body))
            }
        })
        .mount(&rpc_server)
        .await;

    let dex_server = MockServer::start().await; // returns 404 -> tests non-blocking enrichment failure!
    let tg_server = MockServer::start().await;

    let db = Database::connect(&db_url).await.unwrap();
    assert_eq!(db.get_last_processed_block().await.unwrap(), Some(500));
    let tokens = db.list_enabled_tokens().await.unwrap();
    assert_eq!(tokens.len(), 1);

    let cfg = test_config(
        vec![rpc_server.uri()],
        vec![],
        tg_server.uri(),
        dex_server.uri(),
        db_url,
    );
    let http_pool = HttpRpcPool::new(cfg.bsc_http_rpc_urls.clone()).unwrap();
    let rpc_state = Arc::new(RpcRuntimeState::new(false));
    let (monitor_state, _rx) = MonitorState::new(tokens, false, "0".to_string());
    let price_service = PriceService::new(dex_server.uri(), 60, HashSet::new());
    let enrichment = EnrichmentService::new(Arc::clone(&http_pool), price_service, 400);
    let wake_disp = Arc::new(Notify::new());
    let reconcile_notify = Arc::new(Notify::new());
    let (_stx, srx) = watch::channel(false);

    let processor = EventProcessor::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&http_pool),
        enrichment,
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake_disp),
        Arc::clone(&reconcile_notify),
    );

    let reconciler = BlockReconciler::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&http_pool),
        Arc::clone(&processor),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&reconcile_notify),
        srx,
    );

    reconciler.reconcile_once(true).await;

    // Verify:
    // 1. Cursor advanced to 505
    assert_eq!(db.get_last_processed_block().await.unwrap(), Some(505));
    // 2. Old orphaned block 500 event marked reorged=true, new block 505 event present
    let recent = db.get_recent_transfers(10).await.unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].block_number, 505);
    assert_eq!(recent[0].amount_formatted, "777");
    // 3. Queue contains BOTH the reorg retraction alert AND the newly caught-up transfer alert
    let q_counts = db.get_queue_counts().await.unwrap();
    assert_eq!(q_counts.pending, 2);
}

#[tokio::test]
async fn test_telegram_429_rate_limit_and_dead_letter_no_silent_drop() {
    let tg_server = MockServer::start().await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_clone = Arc::clone(&attempts);

    struct RateLimitResponder(Arc<AtomicUsize>);
    impl Respond for RateLimitResponder {
        fn respond(&self, req: &Request) -> ResponseTemplate {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            let text = body["text"].as_str().unwrap_or("");
            if text.contains("PERMANENT_BAD") {
                return ResponseTemplate::new(400).set_body_json(json!({
                    "ok": false,
                    "error_code": 400,
                    "description": "Bad Request: chat not found"
                }));
            }
            let n = self.0.fetch_add(1, Ordering::SeqCst);
            if n < 2 {
                ResponseTemplate::new(429).set_body_json(json!({
                    "ok": false,
                    "error_code": 429,
                    "description": "Too Many Requests: retry after 1",
                    "parameters": { "retry_after": 1 }
                }))
            } else {
                ResponseTemplate::new(200).set_body_json(json!({
                    "ok": true,
                    "result": { "message_id": 777 }
                }))
            }
        }
    }

    Mock::given(method("POST"))
        .and(path("/bottest_token/sendMessage"))
        .respond_with(RateLimitResponder(attempts_clone))
        .mount(&tg_server)
        .await;

    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.enqueue_notification("k_ok", "-100", "GOOD_MSG", 5)
        .await
        .unwrap();
    db.enqueue_notification("k_bad", "-100", "PERMANENT_BAD", 0)
        .await
        .unwrap();

    let tg = TelegramClient::new(tg_server.uri(), "test_token".to_string()).unwrap();
    let wake = Arc::new(Notify::new());
    let (stx, srx) = watch::channel(false);

    let handle = tokio::spawn(
        NotificationDispatcher::new(db.clone(), tg, Arc::clone(&wake), 10, 3, true, srx).run(),
    );
    wake.notify_one();

    // Wait up to 6s for 2x 1s Retry-After backoffs + final send
    for _ in 0..60 {
        let counts = db.get_queue_counts().await.unwrap();
        if counts.sent == 1 && counts.dead_letter == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let _ = stx.send(true);
    let _ = handle.await;

    let counts = db.get_queue_counts().await.unwrap();
    assert_eq!(
        counts.sent, 1,
        "rate-limited message must eventually succeed without drop"
    );
    assert_eq!(
        counts.dead_letter, 1,
        "permanent 400 error must move to dead_letter without infinite retry"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn test_adaptive_get_logs_chunk_splitting_on_bsc_32005() {
    let rpc_server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(|req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let id = body["id"].clone();
            let from = u64::from_str_radix(
                body["params"][0]["fromBlock"]
                    .as_str()
                    .unwrap()
                    .trim_start_matches("0x"),
                16,
            )
            .unwrap();
            let to = u64::from_str_radix(
                body["params"][0]["toBlock"]
                    .as_str()
                    .unwrap()
                    .trim_start_matches("0x"),
                16,
            )
            .unwrap();

            // Simulate BSC public node rejecting ranges > 5 blocks
            if to - from > 4 {
                return ResponseTemplate::new(200).set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32005, "message": "limit exceeded" }
                }));
            }

            let mut logs = Vec::new();
            if from <= 112 && 112 <= to {
                logs.push(json!({
                    "address": format!("{TOKEN_ADDR:#x}"),
                    "topics": [
                        format!("{TRANSFER_EVENT_TOPIC:#x}"),
                        padded_topic(USER_FROM),
                        padded_topic(USER_TO)
                    ],
                    "data": encode_u256_hex(U256::from(42u64)),
                    "blockNumber": "0x70",
                    "transactionHash": "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "logIndex": "0x1",
                    "blockHash": "0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
                    "removed": false
                }));
            }
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": logs
            }))
        })
        .mount(&rpc_server)
        .await;

    let pool = HttpRpcPool::new(vec![rpc_server.uri()]).unwrap();
    let logs = pool
        .get_transfer_logs_range(&[TOKEN_ADDR], 100, 120, 20)
        .await
        .unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].block_number, 112);
    assert_eq!(logs[0].amount, U256::from(42u64));
}

#[tokio::test]
async fn test_admin_whitelist_commands_and_health_endpoint() {
    let tg_server = MockServer::start().await;
    let replies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let replies_clone = Arc::clone(&replies);

    Mock::given(method("POST"))
        .and(path("/bottest_token/sendMessage"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            replies_clone.lock().unwrap().push(body);
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "result": { "message_id": 1 } }))
        })
        .mount(&tg_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/bottest_token/setMyCommands"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "result": true })),
        )
        .mount(&tg_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/bottest_token/setChatMenuButton"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "result": true })),
        )
        .mount(&tg_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/bottest_token/answerCallbackQuery"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "result": true })),
        )
        .mount(&tg_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/bottest_token/deleteWebhook"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "result": true })),
        )
        .mount(&tg_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/bottest_token/getMe"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "result": { "id": 123456, "username": "bsc_monitor_bot", "first_name": "BSC Monitor" }
        })))
        .mount(&tg_server)
        .await;

    Mock::given(method("GET"))
        .and(path("/bottest_token/getWebhookInfo"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "result": { "url": "", "pending_update_count": 0 }
        })))
        .mount(&tg_server)
        .await;

    // Mock HTTP RPC answering chainId, blockNumber, and ERC-20 metadata
    let rpc_server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(|req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let handle_one = |item: &Value| -> Value {
                let id = item["id"].clone();
                let m = item["method"].as_str().unwrap_or("");
                let result = match m {
                    "eth_chainId" => json!("0x38"),
                    "eth_blockNumber" => json!("0x837f200"),
                    "eth_getCode" => json!("0x6080604052"),
                    "eth_call" => {
                        let data = item["params"][0]["data"].as_str().unwrap_or("");
                        match data {
                            "0x06fdde03" => json!(encode_abi_string_hex("Tether USD")),
                            "0x95d89b41" => json!(encode_abi_string_hex("USDT")),
                            "0x313ce567" => json!(encode_u256_hex(U256::from(18u64))),
                            _ => json!("0x0"),
                        }
                    }
                    _ => Value::Null,
                };
                json!({ "jsonrpc": "2.0", "id": id, "result": result })
            };
            if let Some(arr) = body.as_array() {
                ResponseTemplate::new(200)
                    .set_body_json(arr.iter().map(handle_one).collect::<Vec<_>>())
            } else {
                ResponseTemplate::new(200).set_body_json(handle_one(&body))
            }
        })
        .mount(&rpc_server)
        .await;

    let dex_server = MockServer::start().await;
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let tok = test_token(TOKEN_ADDR, "PREDICT", "Predict", 18);
    db.upsert_token(&tok).await.unwrap();

    let cfg = test_config(
        vec![rpc_server.uri()],
        vec![],
        tg_server.uri(),
        dex_server.uri(),
        "sqlite::memory:".to_string(),
    );
    let http_pool = HttpRpcPool::new(cfg.bsc_http_rpc_urls.clone()).unwrap();
    let rpc_state = Arc::new(RpcRuntimeState::new(false));
    rpc_state.set_last_processed_block(0x837f200);
    let (monitor_state, tokens_rx) = MonitorState::new(vec![tok], false, "0".to_string());
    let price_service = PriceService::new(dex_server.uri(), 60, HashSet::new());
    let enrichment = EnrichmentService::new(Arc::clone(&http_pool), price_service, 400);
    let tg = TelegramClient::new(tg_server.uri(), "test_token".to_string()).unwrap();

    // Verify native Telegram webhook clear, command menu & Menu button registration succeed
    tg.delete_webhook().await.unwrap();
    tg.set_my_commands().await.unwrap();

    let (_stx, srx) = watch::channel(false);

    let cmd = CommandHandler::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&tg),
        Arc::clone(&http_pool),
        Arc::clone(&enrichment),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Instant::now(),
        srx,
    );

    let mk_msg = |uid: i64, text: &str| TgMessage {
        message_id: 1,
        from: Some(TgUser {
            id: uid,
            username: Some("tester".to_string()),
        }),
        chat: TgChat { id: 999 },
        text: Some(text.to_string()),
    };

    let last_text = |r: &Arc<Mutex<Vec<Value>>>| -> String {
        r.lock()
            .unwrap()
            .last()
            .and_then(|v| v.get("text"))
            .and_then(|t| t.as_str())
            .unwrap_or("")
            .to_string()
    };

    // Unauthorized user MUST be rejected and cannot mutate state
    cmd.handle_message(mk_msg(999_999, "/pause")).await;
    assert!(!monitor_state.is_paused());
    assert!(last_text(&replies).contains("无权限"));

    // Unauthorized inline menu callback MUST be rejected
    cmd.handle_callback_query(TgCallbackQuery {
        id: "cb_unauth".to_string(),
        from: TgUser {
            id: 999_999,
            username: None,
        },
        message: Some(mk_msg(42, "/menu")),
        data: Some("cmd:pause".to_string()),
    })
    .await;
    assert!(!monitor_state.is_paused());

    // Authorized /menu returns inline keyboard markup
    cmd.handle_message(mk_msg(42, "/menu")).await;
    {
        let guard = replies.lock().unwrap();
        let last = guard.last().unwrap();
        assert!(last
            .get("reply_markup")
            .and_then(|m| m.get("inline_keyboard"))
            .is_some());
    }

    // Authorized /test verifies DB + RPC + ERC-20 + sends simulated alert to TELEGRAM_CHAT_ID
    cmd.handle_message(mk_msg(42, "/test")).await;
    {
        let guard = replies.lock().unwrap();
        assert!(guard.len() >= 2);
        let preview_msg = &guard[guard.len() - 2];
        assert_eq!(preview_msg["chat_id"], "-100999");
        assert!(preview_msg["text"].as_str().unwrap().contains("测试通知"));
        let report_msg = guard.last().unwrap()["text"].as_str().unwrap();
        assert!(report_msg.contains("系统自检报告"));
        assert!(report_msg.contains("Chain ID: 56"));
        assert!(report_msg.contains("推送成功"));
    }

    // Authorized inline menu button callback executes /pause
    cmd.handle_callback_query(TgCallbackQuery {
        id: "cb_pause".to_string(),
        from: TgUser {
            id: 42,
            username: Some("admin".to_string()),
        },
        message: Some(mk_msg(42, "/menu")),
        data: Some("cmd:pause".to_string()),
    })
    .await;
    assert!(monitor_state.is_paused());
    assert!(db.is_paused().await.unwrap());

    cmd.handle_message(mk_msg(42, "/resume")).await;
    assert!(!monitor_state.is_paused());

    cmd.handle_message(mk_msg(42, "/min 1000.5")).await;
    assert_eq!(monitor_state.min_transfer_amount(), "1000.5");

    cmd.handle_message(mk_msg(42, "/min 0")).await;
    assert_eq!(monitor_state.min_transfer_amount(), "0");

    cmd.handle_message(mk_msg(42, &format!("/add {TOKEN2_ADDR:#x}")))
        .await;
    assert_eq!(tokens_rx.borrow().len(), 2);

    cmd.handle_message(mk_msg(42, "/list")).await;
    assert!(last_text(&replies).contains("USDT"));

    cmd.handle_message(mk_msg(42, &format!("/remove {TOKEN2_ADDR:#x}")))
        .await;
    assert_eq!(tokens_rx.borrow().len(), 1);

    for c in [
        "/start", "/check", "/status", "/stats", "/recent", "/token", "/help",
    ] {
        cmd.handle_message(mk_msg(42, c)).await;
    }

    // Verify /check via inline button returns full diagnostic report without sending a test preview
    let count_before_check = replies.lock().unwrap().len();
    cmd.handle_callback_query(TgCallbackQuery {
        id: "cb_check".to_string(),
        from: TgUser {
            id: 42,
            username: Some("admin".to_string()),
        },
        message: Some(mk_msg(42, "/menu")),
        data: Some("cmd:check".to_string()),
    })
    .await;
    assert_eq!(replies.lock().unwrap().len(), count_before_check + 1);
    let check_txt = last_text(&replies);
    assert!(check_txt.contains("全链路状态检测"));
    assert!(check_txt.contains("@bsc_monitor_bot"));
    assert!(check_txt.contains("Webhook: 无冲突"));

    // Verify HTTP /health, /ready, /check, and Web Console UI + Control APIs
    let health_app = build_health_router(HealthState {
        cfg: Arc::clone(&cfg),
        db: db.clone(),
        http_pool,
        enrichment,
        rpc_state,
        monitor_state: Arc::clone(&monitor_state),
        tg,
        wake_dispatcher: Arc::new(Notify::new()),
        started_at: Instant::now(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, health_app).await;
    });

    let base = format!("http://{addr}");
    let client = reqwest::Client::new();

    // 1. Health & readiness endpoints
    let resp = client.get(format!("{base}/health")).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let json_body: Value = resp.json().await.unwrap();
    assert_eq!(json_body["chain_id"], 56);
    assert_eq!(json_body["db_ok"], true);
    assert_eq!(json_body["monitored_tokens"], 1);

    let ready = client.get(format!("{base}/ready")).send().await.unwrap();
    assert_eq!(ready.status(), 200);

    let check_resp = client.get(format!("{base}/check")).send().await.unwrap();
    assert_eq!(check_resp.status(), 200);
    let check_json: Value = check_resp.json().await.unwrap();
    assert_eq!(check_json["overall_status"], "healthy");
    assert_eq!(check_json["db_ok"], true);
    assert_eq!(check_json["rpc_ok"], true);
    assert_eq!(check_json["telegram_ok"], true);
    assert_eq!(check_json["telegram_bot_username"], "bsc_monitor_bot");

    // 2. Web Console HTML/CSS/JS assets
    let index_resp = client.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(index_resp.status(), 200);
    let index_html = index_resp.text().await.unwrap();
    assert!(index_html.contains("BSC 代币转账监控控制台"));

    let css_resp = client
        .get(format!("{base}/assets/style.css"))
        .send()
        .await
        .unwrap();
    assert_eq!(css_resp.status(), 200);
    let js_resp = client
        .get(format!("{base}/assets/app.js"))
        .send()
        .await
        .unwrap();
    assert_eq!(js_resp.status(), 200);

    // 3. Web read APIs
    let ov: Value = client
        .get(format!("{base}/api/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov["chain_id"], 56);
    assert_eq!(ov["auth_configured"], true);

    let toks: Value = client
        .get(format!("{base}/api/tokens"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!toks.as_array().unwrap().is_empty());

    let txs = client
        .get(format!("{base}/api/transfers?limit=20"))
        .send()
        .await
        .unwrap();
    assert_eq!(txs.status(), 200);

    // 4. Unauthenticated / wrong-token control calls MUST be rejected (401)
    let unauth_pause = client
        .post(format!("{base}/api/control/pause"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_pause.status(), 401);
    assert!(!monitor_state.is_paused());

    let bad_tok = client
        .post(format!("{base}/api/auth/verify"))
        .header("X-Admin-Token", "wrong_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_tok.status(), 401);

    // 5. Authorized web control operations succeed and live-update DB + WS subscription
    let ok_auth = client
        .post(format!("{base}/api/auth/verify"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(ok_auth.status(), 200);

    let web_pause = client
        .post(format!("{base}/api/control/pause"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(web_pause.status(), 200);
    assert!(monitor_state.is_paused());
    assert!(db.is_paused().await.unwrap());

    let web_resume = client
        .post(format!("{base}/api/control/resume"))
        .header("Authorization", "Bearer secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(web_resume.status(), 200);
    assert!(!monitor_state.is_paused());

    let web_min = client
        .post(format!("{base}/api/control/min"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "amount": "2500.5" }))
        .send()
        .await
        .unwrap();
    assert_eq!(web_min.status(), 200);
    assert_eq!(monitor_state.min_transfer_amount(), "2500.5");

    let web_add = client
        .post(format!("{base}/api/control/tokens"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "address": format!("{TOKEN2_ADDR:#x}") }))
        .send()
        .await
        .unwrap();
    assert_eq!(web_add.status(), 200);
    assert_eq!(tokens_rx.borrow().len(), 2);

    let web_del = client
        .delete(format!("{base}/api/control/tokens/{TOKEN2_ADDR:#x}"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(web_del.status(), 200);
    assert_eq!(tokens_rx.borrow().len(), 1);

    let web_test = client
        .post(format!("{base}/api/control/test"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(web_test.status(), 200);

    // 6. Verify dead-letter viewer and 1-click retry
    db.enqueue_notification("dead_key_1", "-100999", "dead msg", 0)
        .await
        .unwrap();
    let claimed = db
        .claim_next_notification(Utc::now().timestamp() + 10, 30)
        .await
        .unwrap()
        .unwrap();
    db.mark_notification_dead_letter(claimed.id, "HTTP 400: chat not found")
        .await
        .unwrap();

    let dead_list: Value = client
        .get(format!("{base}/api/queue/failed"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dead_list.as_array().unwrap().len(), 1);
    assert!(dead_list[0]["last_error"]
        .as_str()
        .unwrap()
        .contains("chat not found"));

    let retry_res: Value = client
        .post(format!("{base}/api/control/queue/retry"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retry_res["retried"], 1);
    assert_eq!(db.get_queue_counts().await.unwrap().dead_letter, 0);
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 1);

    srv.abort();
}

#[tokio::test]
async fn test_ws_disconnect_failover_and_reconnect() {
    // Node 1 accepts then immediately closes socket to simulate disconnect
    let ws1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws1_url = format!("ws://{}", ws1_listener.local_addr().unwrap());
    let ws1_task = tokio::spawn(async move {
        if let Ok((stream, _)) = ws1_listener.accept().await {
            if let Ok(mut ws) = accept_async(stream).await {
                let _ = ws.send(Message::Close(None)).await;
            }
        }
    });

    // Node 2 accepts, subscribes, and delivers a Transfer event
    let ws2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws2_url = format!("ws://{}", ws2_listener.local_addr().unwrap());
    let ws2_task = tokio::spawn(async move {
        let (stream, _) = ws2_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let id = v["id"].as_u64().unwrap();
            let kind = v["params"][0].as_str().unwrap_or("");
            if kind == "newHeads" {
                let _ = ws
                    .send(Message::Text(
                        json!({"jsonrpc":"2.0","id":id,"result":"0xh2"})
                            .to_string()
                            .into(),
                    ))
                    .await;
            } else if kind == "logs" {
                let _ = ws
                    .send(Message::Text(
                        json!({"jsonrpc":"2.0","id":id,"result":"0xl2"})
                            .to_string()
                            .into(),
                    ))
                    .await;
                let notif = json!({
                    "jsonrpc": "2.0",
                    "method": "eth_subscription",
                    "params": {
                        "subscription": "0xl2",
                        "result": {
                            "address": format!("{TOKEN_ADDR:#x}"),
                            "topics": [
                                format!("{TRANSFER_EVENT_TOPIC:#x}"),
                                padded_topic(USER_FROM),
                                padded_topic(USER_TO)
                            ],
                            "data": encode_u256_hex(U256::from(999u64)),
                            "blockNumber": "0x200",
                            "transactionHash": "0x9999999999999999999999999999999999999999999999999999999999999999",
                            "logIndex": "0x0",
                            "blockHash": "0x8888888888888888888888888888888888888888888888888888888888888888",
                            "removed": false
                        }
                    }
                });
                let _ = ws.send(Message::Text(notif.to_string().into())).await;
                tokio::time::sleep(Duration::from_secs(2)).await;
                break;
            }
        }
    });

    let rpc_server = MockServer::start().await;
    let http_pool = HttpRpcPool::new(vec![rpc_server.uri()]).unwrap();
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let rpc_state = Arc::new(RpcRuntimeState::new(true));
    let (_ttx, trx) = watch::channel(vec![TOKEN_ADDR]);
    let (event_tx, mut event_rx) = mpsc::channel(32);
    let reconnect_notify = Arc::new(Notify::new());
    let (stx, srx) = watch::channel(false);

    let ws_handle = tokio::spawn(
        WsSubscriber::new(
            vec![ws1_url, ws2_url],
            http_pool,
            Arc::clone(&rpc_state),
            db,
            trx,
            event_tx,
            reconnect_notify,
            srx,
        )
        .run(),
    );

    let ev = tokio::time::timeout(Duration::from_secs(6), event_rx.recv())
        .await
        .expect("WS failover to node 2 timed out")
        .expect("event channel closed");
    assert_eq!(ev.amount, U256::from(999u64));
    assert_eq!(ev.block_number, 0x200);
    assert!(rpc_state.snapshot().ws_connected);

    let _ = stx.send(true);
    let _ = ws1_task.await;
    let _ = ws2_task.await;
    let _ = ws_handle.await;
}

#[tokio::test]
async fn test_ws_removed_true_reorg_signal_and_alert_cooldown() {
    let rpc_server = MockServer::start().await;
    let dex_server = MockServer::start().await;
    let tg_server = MockServer::start().await;
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let tok = test_token(TOKEN_ADDR, "PREDICT", "Predict", 18);
    db.upsert_token(&tok).await.unwrap();

    let cfg = test_config(
        vec![rpc_server.uri()],
        vec![],
        tg_server.uri(),
        dex_server.uri(),
        "sqlite::memory:".to_string(),
    );
    let http_pool = HttpRpcPool::new(cfg.bsc_http_rpc_urls.clone()).unwrap();
    let rpc_state = Arc::new(RpcRuntimeState::new(false));
    let (monitor_state, _rx) = MonitorState::new(vec![tok], false, "0".to_string());
    let price_service = PriceService::new(dex_server.uri(), 60, HashSet::new());
    let enrichment = EnrichmentService::new(Arc::clone(&http_pool), price_service, 200);
    let wake_disp = Arc::new(Notify::new());
    let reconcile_notify = Arc::new(Notify::new());

    let processor = EventProcessor::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&http_pool),
        enrichment,
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake_disp),
        Arc::clone(&reconcile_notify),
    );

    let tx_hash: B256 = "0x7777777777777777777777777777777777777777777777777777777777777777"
        .parse()
        .unwrap();
    let bh: B256 = "0x6666666666666666666666666666666666666666666666666666666666666666"
        .parse()
        .unwrap();

    // 1. Insert normal WS log
    let inserted = processor
        .process_log(ParsedTransferLog {
            token_address: TOKEN_ADDR,
            from: USER_FROM,
            to: USER_TO,
            amount: parse_decimal_to_u256("500", 18).unwrap(),
            tx_hash,
            log_index: 7,
            block_number: 888,
            block_hash: bh,
            block_timestamp: Some(Utc::now().timestamp() as u64),
            removed: false,
            detected_at_ms: Utc::now().timestamp_millis(),
            source: EventSource::Ws,
        })
        .await;
    assert!(inserted);
    assert_eq!(db.get_recent_transfers(10).await.unwrap().len(), 1);

    // 2. Receive WS `removed: true` reorg log -> marks reorged and enqueues retraction notice
    processor
        .process_log(ParsedTransferLog {
            token_address: TOKEN_ADDR,
            from: USER_FROM,
            to: USER_TO,
            amount: parse_decimal_to_u256("500", 18).unwrap(),
            tx_hash,
            log_index: 7,
            block_number: 888,
            block_hash: bh,
            block_timestamp: Some(Utc::now().timestamp() as u64),
            removed: true,
            detected_at_ms: Utc::now().timestamp_millis(),
            source: EventSource::Ws,
        })
        .await;
    assert_eq!(db.get_recent_transfers(10).await.unwrap().len(), 0);
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 2);

    // 3. Verify AlertManager rate limiting (cooldown) + single recovery notice
    let tg = TelegramClient::new(tg_server.uri(), "test_token".to_string()).unwrap();
    let am = AlertManager::new(db.clone(), tg, "-100999".to_string(), wake_disp, 300);

    // Trigger same anomaly 3 times inside cooldown -> only 1 alert queued!
    am.report_anomaly(AlertKind::SyncLag, "lag 150").await;
    am.report_anomaly(AlertKind::SyncLag, "lag 160").await;
    am.report_anomaly(AlertKind::SyncLag, "lag 170").await;
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 3);

    // Trigger recovery twice -> only 1 recovery notice queued!
    am.report_recovered(AlertKind::SyncLag, "lag 0").await;
    am.report_recovered(AlertKind::SyncLag, "lag 0").await;
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 4);
}
