use alloy_primitives::{address, Address, B256, U256};
use bsc_token_monitor::alerts::{AlertKind, AlertManager};
use bsc_token_monitor::config::Config;
use bsc_token_monitor::db::Database;
use bsc_token_monitor::enrich::price::PriceService;
use bsc_token_monitor::enrich::EnrichmentService;
use bsc_token_monitor::health::{build_health_router, HealthState};
use bsc_token_monitor::math::parse_decimal_to_u256;
use bsc_token_monitor::monitor::digest::DigestScheduler;
use bsc_token_monitor::monitor::reconciler::BlockReconciler;
use bsc_token_monitor::monitor::{EventProcessor, MonitorRuntimeConfig, MonitorState};
use bsc_token_monitor::rpc::http::HttpRpcPool;
use bsc_token_monitor::rpc::ws::WsSubscriber;
use bsc_token_monitor::rpc::RpcRuntimeState;
use bsc_token_monitor::telegram::commands::CommandHandler;
use bsc_token_monitor::telegram::dispatcher::NotificationDispatcher;
use bsc_token_monitor::telegram::{TelegramClient, TgCallbackQuery, TgChat, TgMessage, TgUser};
use bsc_token_monitor::types::{
    address_checksum, address_key, AddressRule, EventSource, MonitoredToken, ParsedTransferLog,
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
        token_address_from_env: false,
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
        whale_chat_id: None,
        daily_report_hours: Vec::new(),
        event_retention_days: 90,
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
                "baseToken": { "address": format!("{TOKEN_ADDR:#x}") },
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
            Arc::clone(&monitor_state),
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
    let (monitor_state, _tokens_rx) = MonitorState::new(vec![], false, "0".to_string());
    let wake = Arc::new(Notify::new());
    let (stx, srx) = watch::channel(false);

    let handle = tokio::spawn(
        NotificationDispatcher::new(
            db.clone(),
            tg,
            Arc::clone(&monitor_state),
            Arc::clone(&wake),
            10,
            3,
            true,
            srx,
        )
        .run(),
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
                    "eth_getLogs" => json!([]),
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
    let wake_dispatcher = Arc::new(Notify::new());
    let reconcile_notify = Arc::new(Notify::new());
    let processor = EventProcessor::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&http_pool),
        Arc::clone(&enrichment),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake_dispatcher),
        Arc::clone(&reconcile_notify),
    );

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
        Arc::clone(&processor),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake_dispatcher),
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

    // Hot config commands: /whale, /types, /report, /label, /watch, /ignore, /summary, /backfill
    cmd.handle_message(mk_msg(42, "/whale 2500")).await;
    assert_eq!(
        monitor_state.whale_threshold_usd(),
        Some(Decimal::from(2500u64))
    );
    cmd.handle_message(mk_msg(42, "/whale amount 50000")).await;
    assert_eq!(
        monitor_state.whale_threshold_amount().as_deref(),
        Some("50000")
    );
    cmd.handle_message(mk_msg(42, "/types buy,sell")).await;
    assert!(monitor_state.notify_types().contains("buy"));
    assert!(!monitor_state.notify_types().contains("transfer"));
    cmd.handle_message(mk_msg(42, "/types all")).await;
    assert_eq!(monitor_state.notify_types().len(), 6);

    cmd.handle_message(mk_msg(42, "/report 09,21")).await;
    assert_eq!(monitor_state.daily_report_hours(), vec![9, 21]);
    cmd.handle_message(mk_msg(42, "/report off")).await;
    assert!(monitor_state.daily_report_hours().is_empty());

    cmd.handle_message(mk_msg(42, &format!("/label {USER_FROM:#x} 币安热钱包")))
        .await;
    assert_eq!(
        monitor_state
            .get_address_rule(&USER_FROM)
            .and_then(|r| r.label)
            .as_deref(),
        Some("币安热钱包")
    );
    cmd.handle_message(mk_msg(42, &format!("/watch {USER_FROM:#x}")))
        .await;
    assert!(
        monitor_state
            .get_address_rule(&USER_FROM)
            .unwrap()
            .is_watched
    );
    cmd.handle_message(mk_msg(42, "/labels")).await;
    assert!(last_text(&replies).contains("币安热钱包"));
    cmd.handle_message(mk_msg(42, &format!("/unwatch {USER_FROM:#x}")))
        .await;
    cmd.handle_message(mk_msg(42, &format!("/ignore {USER_TO:#x} 刷量机器")))
        .await;
    assert!(monitor_state.get_address_rule(&USER_TO).unwrap().is_ignored);
    cmd.handle_message(mk_msg(42, &format!("/unignore {USER_TO:#x}")))
        .await;
    cmd.handle_message(mk_msg(42, &format!("/unlabel {USER_FROM:#x}")))
        .await;
    assert!(monitor_state.get_address_rule(&USER_FROM).is_none());

    cmd.handle_message(mk_msg(42, "/summary 24h")).await;
    assert!(last_text(&replies).contains("资金汇总"));

    cmd.handle_message(mk_msg(42, "/summary 24h PREDICT")).await;
    let sum_tok_txt = last_text(&replies);
    assert!(sum_tok_txt.contains("PREDICT"));
    assert!(sum_tok_txt.contains("资金汇总"));

    cmd.handle_message(mk_msg(42, "/chatid")).await;
    let chatid_txt = last_text(&replies);
    assert!(chatid_txt.contains("当前会话 Chat ID"));
    assert!(chatid_txt.contains("-100999"));

    cmd.handle_message(mk_msg(42, "/backfill 20")).await;
    assert!(last_text(&replies).contains("历史区块回溯完成"));

    cmd.handle_message(mk_msg(42, &format!("/add {TOKEN2_ADDR:#x}")))
        .await;
    assert_eq!(tokens_rx.borrow().len(), 2);

    cmd.handle_message(mk_msg(42, "/list")).await;
    assert!(last_text(&replies).contains("USDT"));

    cmd.handle_message(mk_msg(42, &format!("/remove {TOKEN2_ADDR:#x}")))
        .await;
    assert_eq!(tokens_rx.borrow().len(), 1);

    cmd.handle_message(mk_msg(42, "/start")).await;
    let start_txt = last_text(&replies);
    assert!(start_txt.contains("当前会话 ID"));
    assert!(start_txt.contains("通知目标 ID"));
    assert!(start_txt.contains("-100999"));

    for c in ["/check", "/status", "/stats", "/recent", "/token", "/help"] {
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
        processor,
        rpc_state,
        monitor_state: Arc::clone(&monitor_state),
        tg,
        wake_dispatcher,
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
    let theme_js_resp = client
        .get(format!("{base}/assets/theme.js"))
        .send()
        .await
        .unwrap();
    assert_eq!(theme_js_resp.status(), 200);
    assert!(theme_js_resp
        .text()
        .await
        .unwrap()
        .contains("bsc_monitor_ui_prefs"));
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
    assert!(ov["notify_types"].is_array());
    assert!(ov["server_time"].as_i64().unwrap() > 0);
    assert!(!ov["server_time_beijing"].as_str().unwrap().is_empty());
    assert_eq!(ov["chat_id_masked"], true);
    assert_eq!(ov["telegram_chat_id"], "-100***");

    let ov_authed: Value = client
        .get(format!("{base}/api/overview"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ov_authed["chat_id_masked"], false);
    assert_eq!(ov_authed["telegram_chat_id"], "-100999");

    let sum_resp: Value = client
        .get(format!("{base}/api/summary?hours=24"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sum_resp["hours"], 24);
    assert!(sum_resp["net_flow_usd"].is_string());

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

    // Whale threshold, notify types, report hours, address rules & manual backfill via Web API
    let web_whale = client
        .post(format!("{base}/api/control/whale"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "usd": "8888", "amount": "12345" }))
        .send()
        .await
        .unwrap();
    assert_eq!(web_whale.status(), 200);
    assert_eq!(
        monitor_state.whale_threshold_usd(),
        Some(Decimal::from(8888u64))
    );

    let web_types = client
        .post(format!("{base}/api/control/types"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "types": ["buy", "sell"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(web_types.status(), 200);
    assert_eq!(monitor_state.notify_types().len(), 2);

    let web_report = client
        .post(format!("{base}/api/control/report"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "hours": "08,20" }))
        .send()
        .await
        .unwrap();
    assert_eq!(web_report.status(), 200);
    assert_eq!(monitor_state.daily_report_hours(), vec![8, 20]);

    let web_addr_up = client
        .post(format!("{base}/api/control/addresses"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({
            "address": format!("{USER_FROM:#x}"),
            "label": "庄家主钱包",
            "is_watched": true,
            "is_ignored": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(web_addr_up.status(), 200);
    let addrs_list: Value = client
        .get(format!("{base}/api/addresses"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(addrs_list.as_array().unwrap().len(), 2); // USER_TO still has label from /ignore test + USER_FROM

    let web_addr_del = client
        .delete(format!("{base}/api/control/addresses/{USER_FROM:#x}"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(web_addr_del.status(), 200);

    let web_bf = client
        .post(format!("{base}/api/control/backfill"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "blocks": 30, "notify": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(web_bf.status(), 200);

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

    let web_test_custom: Value = client
        .post(format!("{base}/api/control/test"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "chat_id": "6087199675" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(web_test_custom["target_chat_id"], "6087199675");

    // 6. Verify dead-letter viewer, smart diagnosis_hint, 1-click retry, AND clear dead letters
    db.enqueue_notification(
        "dead_key_1",
        "-6087199675",
        "<b>测试死信</b> 100 PREDICT",
        0,
    )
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

    let dead_list_pub: Value = client
        .get(format!("{base}/api/queue/failed"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dead_list_pub.as_array().unwrap().len(), 1);
    assert_eq!(dead_list_pub[0]["chat_id_masked"], true);
    assert_eq!(dead_list_pub[0]["chat_id"], "-60***675");
    assert!(!dead_list_pub[0]["diagnosis_hint"]
        .as_str()
        .unwrap()
        .contains("6087199675"));

    let dead_list: Value = client
        .get(format!("{base}/api/queue/failed"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dead_list.as_array().unwrap().len(), 1);
    assert_eq!(dead_list[0]["chat_id_masked"], false);
    assert_eq!(dead_list[0]["chat_id"], "-6087199675");
    assert_eq!(dead_list[0]["message_preview"], "测试死信 100 PREDICT");
    assert!(dead_list[0]["diagnosis_hint"]
        .as_str()
        .unwrap()
        .contains("6087199675"));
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

    // Mark dead again and verify DELETE /api/control/queue/dead removes it
    let claimed2 = db
        .claim_next_notification(Utc::now().timestamp() + 10, 30)
        .await
        .unwrap()
        .unwrap();
    db.mark_notification_dead_letter(claimed2.id, "HTTP 400: permanently invalid")
        .await
        .unwrap();
    let clear_res: Value = client
        .delete(format!("{base}/api/control/queue/dead"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(clear_res["deleted"], 1);
    assert_eq!(db.get_queue_counts().await.unwrap().dead_letter, 0);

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
    let am = AlertManager::new(
        db.clone(),
        tg,
        Arc::clone(&monitor_state),
        "-100999".to_string(),
        wake_disp,
        300,
    );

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

#[tokio::test]
async fn test_address_rules_whale_routing_type_filter_summary_and_digest() {
    let watched_addr = address!("3333333333333333333333333333333333333333");
    let ignored_addr = address!("4444444444444444444444444444444444444444");
    let normal_addr = address!("5555555555555555555555555555555555555555");

    let rpc_server = MockServer::start().await;
    let dex_server = MockServer::start().await;
    let tg_server = MockServer::start().await;

    // Mock DexScreener returning $2.00 price
    Mock::given(method("GET"))
        .and(path(format!("/latest/dex/tokens/{TOKEN_ADDR:#x}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "pairs": [{
                "chainId": "bsc",
                "pairAddress": "0x9999999999999999999999999999999999999999",
                "baseToken": { "address": format!("{TOKEN_ADDR:#x}") },
                "priceUsd": "2.00",
                "liquidity": { "usd": 100000.0 }
            }]
        })))
        .mount(&dex_server)
        .await;

    let now_ts = Utc::now().timestamp();
    // Mock RPC returning block number, EOA code ("0x"), balances, and 1 historical log for backfill
    Mock::given(method("POST"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let method_name = body["method"].as_str().unwrap_or("");
            let id = body["id"].clone();
            let result = match method_name {
                "eth_blockNumber" => json!("0x3e8"), // 1000
                "eth_getCode" => json!("0x"),
                "eth_call" => json!(encode_u256_hex(parse_decimal_to_u256("100", 18).unwrap())),
                "eth_getTransactionReceipt" => json!({
                    "transactionHash": "0x1111111111111111111111111111111111111111111111111111111111111111",
                    "from": format!("{watched_addr:#x}"),
                    "to": format!("{TOKEN_ADDR:#x}"),
                    "status": "0x1",
                    "logs": []
                }),
                "eth_getLogs" => {
                    let from_hex = body["params"][0]["fromBlock"].as_str().unwrap_or("0x0");
                    let to_hex = body["params"][0]["toBlock"].as_str().unwrap_or("0x0");
                    let from_n =
                        u64::from_str_radix(from_hex.trim_start_matches("0x"), 16).unwrap_or(0);
                    let to_n =
                        u64::from_str_radix(to_hex.trim_start_matches("0x"), 16).unwrap_or(0);
                    if (from_n..=to_n).contains(&0x3e0) {
                        json!([{
                            "address": format!("{TOKEN_ADDR:#x}"),
                            "topics": [
                                format!("{TRANSFER_EVENT_TOPIC:#x}"),
                                padded_topic(normal_addr),
                                padded_topic(USER_TO)
                            ],
                            "data": encode_u256_hex(parse_decimal_to_u256("2000", 18).unwrap()),
                            "blockNumber": "0x3e0",
                            "transactionHash": "0x5555555555555555555555555555555555555555555555555555555555555555",
                            "logIndex": "0x1",
                            "blockHash": "0x4444444444444444444444444444444444444444444444444444444444444444",
                            "blockTimestamp": format!("0x{:x}", now_ts),
                            "removed": false
                        }])
                    } else {
                        json!([])
                    }
                }
                _ => Value::Null,
            };
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": result
            }))
        })
        .mount(&rpc_server)
        .await;

    let db = Database::connect("sqlite::memory:").await.unwrap();
    let tok = test_token(TOKEN_ADDR, "PREDICT", "Predict", 18);
    db.upsert_token(&tok).await.unwrap();

    // Configure dedicated WHALE_CHAT_ID distinct from primary TELEGRAM_CHAT_ID
    let mut cfg_val = (*test_config(
        vec![rpc_server.uri()],
        vec![],
        tg_server.uri(),
        dex_server.uri(),
        "sqlite::memory:".to_string(),
    ))
    .clone();
    cfg_val.whale_chat_id = Some("-100888".to_string());
    let cfg = Arc::new(cfg_val);

    let http_pool = HttpRpcPool::new(cfg.bsc_http_rpc_urls.clone()).unwrap();
    let rpc_state = Arc::new(RpcRuntimeState::new(false));
    let rules = vec![
        AddressRule {
            address: address_key(watched_addr),
            checksum_address: address_checksum(watched_addr),
            label: Some("巨鲸主号".to_string()),
            is_watched: true,
            is_ignored: false,
            updated_at: now_ts,
        },
        AddressRule {
            address: address_key(ignored_addr),
            checksum_address: address_checksum(ignored_addr),
            label: Some("噪声机器人".to_string()),
            is_watched: false,
            is_ignored: true,
            updated_at: now_ts,
        },
    ];
    for r in &rules {
        db.upsert_address_rule(r).await.unwrap();
    }

    // Set min_transfer_amount = 1000 AND restrict notify_types to ONLY ["buy", "sell"]
    let runtime = MonitorRuntimeConfig {
        paused: false,
        min_transfer_amount: "1000".to_string(),
        whale_threshold_usd: Some(Decimal::from(1000u64)),
        whale_threshold_amount: None,
        notify_types: HashSet::from(["buy".to_string(), "sell".to_string()]),
        daily_report_hours: vec![9, 21],
    };
    let (monitor_state, _rx) = MonitorState::with_config(vec![tok], rules, runtime);

    let price_service = PriceService::new(dex_server.uri(), 60, HashSet::new());
    let enrichment = EnrichmentService::new(Arc::clone(&http_pool), price_service, 600);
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
        reconcile_notify,
    );

    // 1. Small transfer (10 PREDICT < min 1000, type=transfer excluded from notify_types) involving
    //    WATCHED wallet -> MUST bypass min & type filter, render label + watched banner,
    //    AND enqueue to BOTH primary chat (-100999) and WHALE_CHAT_ID (-100888)!
    assert!(
        processor
            .process_log(ParsedTransferLog {
                token_address: TOKEN_ADDR,
                from: watched_addr,
                to: normal_addr,
                amount: parse_decimal_to_u256("10", 18).unwrap(),
                tx_hash: "0x1111111111111111111111111111111111111111111111111111111111111111"
                    .parse()
                    .unwrap(),
                log_index: 0,
                block_number: 995,
                block_hash: "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                    .parse()
                    .unwrap(),
                block_timestamp: Some(now_ts as u64),
                removed: false,
                detected_at_ms: now_ts * 1000 + 120,
                source: EventSource::Ws,
            })
            .await
    );
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 2);

    // Inspect both queued notifications (whale channel has priority 8, primary has priority 5)
    let n1 = db
        .claim_next_notification(now_ts + 10, 30)
        .await
        .unwrap()
        .unwrap();
    let n2 = db
        .claim_next_notification(now_ts + 10, 30)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(n1.chat_id, "-100888");
    assert_eq!(n2.chat_id, "-100999");
    assert!(n1.message_html.contains("重点钱包异动"));
    assert!(n1.message_html.contains("[巨鲸主号]"));

    // 2. Large transfer from IGNORED address to normal address -> MUST be recorded but NOT notified!
    assert!(
        processor
            .process_log(ParsedTransferLog {
                token_address: TOKEN_ADDR,
                from: ignored_addr,
                to: normal_addr,
                amount: parse_decimal_to_u256("5000", 18).unwrap(),
                tx_hash: "0x2222222222222222222222222222222222222222222222222222222222222222"
                    .parse()
                    .unwrap(),
                log_index: 0,
                block_number: 996,
                block_hash: "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                    .parse()
                    .unwrap(),
                block_timestamp: Some(now_ts as u64),
                removed: false,
                detected_at_ms: now_ts * 1000 + 100,
                source: EventSource::Ws,
            })
            .await
    );
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 0);

    // 3. Normal transfer (not watched, above min, type=transfer) filtered by notify_types=["buy","sell"]
    assert!(
        processor
            .process_log(ParsedTransferLog {
                token_address: TOKEN_ADDR,
                from: normal_addr,
                to: USER_TO,
                amount: parse_decimal_to_u256("3000", 18).unwrap(),
                tx_hash: "0x3333333333333333333333333333333333333333333333333333333333333333"
                    .parse()
                    .unwrap(),
                log_index: 0,
                block_number: 997,
                block_hash: "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                    .parse()
                    .unwrap(),
                block_timestamp: Some(now_ts as u64),
                removed: false,
                detected_at_ms: now_ts * 1000 + 100,
                source: EventSource::Ws,
            })
            .await
    );
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 0);

    // 4. Silent manual historical backfill (notify = false) inserts 1 event without flooding queue
    let bf = processor
        .backfill_blocks(&[TOKEN_ADDR], 50, false)
        .await
        .unwrap();
    assert_eq!(bf.scanned_logs, 1);
    assert_eq!(bf.inserted_events, 1);
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 0);

    // 5. Verify exact 24h period summary & labeled Top 5 senders
    let labels = monitor_state.label_map_lowercase();
    let summary = db.get_period_summary(24, &labels).await.unwrap();
    assert_eq!(summary.total_events, 4);
    assert!(!summary.top_senders.is_empty());
    assert!(summary
        .top_senders
        .iter()
        .any(|s| s.label.as_deref() == Some("巨鲸主号")));

    // 6. Verify scheduled DigestScheduler idempotent deduplication
    let (_stx, srx) = watch::channel(false);
    let digest = DigestScheduler::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&monitor_state),
        wake_disp,
        srx,
    );
    assert!(digest
        .enqueue_digest_for_slot("2026-12-06", 9)
        .await
        .unwrap());
    assert!(!digest
        .enqueue_digest_for_slot("2026-12-06", 9)
        .await
        .unwrap());
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 1);
}

#[tokio::test]
async fn test_server_side_transfer_filtering_delivery_status_and_per_token_summary() {
    let rpc_server = MockServer::start().await;
    let dex_server = MockServer::start().await;
    let tg_server = MockServer::start().await;

    // Mock DexScreener for TOKEN_ADDR so price_updated_at & price_age_secs are populated
    Mock::given(method("GET"))
        .and(path(format!(
            "/token-pairs/v1/bsc/{}",
            address_key(TOKEN_ADDR)
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {
                "chainId": "bsc",
                "pairAddress": "0x3333333333333333333333333333333333333333",
                "baseToken": { "address": format!("{TOKEN_ADDR:#x}") },
                "priceUsd": "0.25",
                "liquidity": { "usd": 500000.0 }
            }
        ])))
        .mount(&dex_server)
        .await;

    let db = Database::connect("sqlite::memory:").await.unwrap();
    let tok1 = test_token(TOKEN_ADDR, "PREDICT", "Predict", 18);
    let tok2 = test_token(TOKEN2_ADDR, "USDT", "Tether USD", 18);
    db.upsert_token(&tok1).await.unwrap();
    db.upsert_token(&tok2).await.unwrap();

    let now_ts = Utc::now().timestamp();
    let other_from = address!("7777777777777777777777777777777777777777");
    let other_to = address!("8888888888888888888888888888888888888888");

    // Seed an address book rule on USER_FROM: label="做市商主号", watched=true
    let watched_rule = AddressRule {
        address: address_key(USER_FROM),
        checksum_address: address_checksum(USER_FROM),
        label: Some("做市商主号".to_string()),
        is_watched: true,
        is_ignored: false,
        updated_at: now_ts,
    };
    db.upsert_address_rule(&watched_rule).await.unwrap();

    // 1. Insert 1 OLDER USDT whale buy at block 100 (should still be found by server-side
    //    filtering even after 55 newer PREDICT transfers push it past limit=50!)
    let usdt_tx = "0x1000000000000000000000000000000000000000000000000000000000000100";
    let usdt_ev = bsc_token_monitor::types::NewTransferEvent {
        tx_hash: usdt_tx.to_string(),
        log_index: 0,
        block_number: 100,
        block_hash: "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            .to_string(),
        block_timestamp: now_ts - 600,
        token_address: address_key(TOKEN2_ADDR),
        token_symbol: "USDT".to_string(),
        token_decimals: 18,
        from_address: address_checksum(USER_FROM),
        to_address: address_checksum(USER_TO),
        amount_raw: "50000000000000000000000".to_string(),
        amount_formatted: "50,000".to_string(),
        usd_value: Some("50000.00".to_string()),
        transfer_type: "buy".to_string(),
        is_whale: true,
        from_balance: Some("100,000".to_string()),
        to_balance: Some("50,000".to_string()),
        detect_latency_ms: 120,
        source: "ws".to_string(),
        notified: true,
        filtered_out: false,
        created_at: now_ts - 600,
    };
    db.record_transfer_and_enqueue(&usdt_ev, None)
        .await
        .unwrap();
    // Simulate Telegram delivery failure (dead_letter) for that USDT event
    db.enqueue_notification(
        &format!("transfer:{usdt_tx}:0"),
        "-100999",
        "<b>USDT 买入</b> 50,000 USDT",
        10,
    )
    .await
    .unwrap();
    let claimed_dead = db
        .claim_next_notification(now_ts + 10, 30)
        .await
        .unwrap()
        .unwrap();
    db.mark_notification_dead_letter(claimed_dead.id, "HTTP 400: Bad Request: chat not found")
        .await
        .unwrap();

    // 2. Insert 55 NEWER PREDICT transfers at blocks 101..=155 (odd blocks filtered_out, even notified)
    for i in 1..=55i64 {
        let tx_hash = format!("0x{:064x}", 0x2000 + i);
        let filtered = i % 2 == 1;
        let ev = bsc_token_monitor::types::NewTransferEvent {
            tx_hash: tx_hash.clone(),
            log_index: 0,
            block_number: 100 + i,
            block_hash: format!("0x{:064x}", 0x3000 + i),
            block_timestamp: now_ts - (60 - i),
            token_address: address_key(TOKEN_ADDR),
            token_symbol: "PREDICT".to_string(),
            token_decimals: 18,
            from_address: address_checksum(other_from),
            to_address: address_checksum(other_to),
            amount_raw: "100000000000000000000".to_string(),
            amount_formatted: "100".to_string(),
            usd_value: Some("25.00".to_string()),
            transfer_type: "transfer".to_string(),
            is_whale: false,
            from_balance: None,
            to_balance: None,
            detect_latency_ms: 80,
            source: "ws".to_string(),
            notified: !filtered,
            filtered_out: filtered,
            created_at: now_ts - (60 - i),
        };
        db.record_transfer_and_enqueue(&ev, None).await.unwrap();
        if i == 54 {
            // Mark newest even row as genuinely sent in notification_queue
            db.enqueue_notification(&format!("transfer:{tx_hash}:0"), "-100999", "sent ok", 5)
                .await
                .unwrap();
            let c = db
                .claim_next_notification(now_ts + 10, 30)
                .await
                .unwrap()
                .unwrap();
            db.mark_notification_sent(c.id, Some(9999)).await.unwrap();
        }
    }

    let cfg = test_config(
        vec![rpc_server.uri()],
        vec![],
        tg_server.uri(),
        dex_server.uri(),
        "sqlite::memory:".to_string(),
    );
    let http_pool = HttpRpcPool::new(cfg.bsc_http_rpc_urls.clone()).unwrap();
    let rpc_state = Arc::new(RpcRuntimeState::new(false));
    let (monitor_state, _rx) = MonitorState::with_config(
        vec![tok1, tok2],
        vec![watched_rule],
        MonitorRuntimeConfig::from_config(&cfg, false, "0".to_string()),
    );
    let price_service = PriceService::new(dex_server.uri(), 60, HashSet::new());
    let enrichment = EnrichmentService::new(Arc::clone(&http_pool), price_service, 400);
    let tg = TelegramClient::new(tg_server.uri(), "test_token".to_string()).unwrap();
    let wake_dispatcher = Arc::new(Notify::new());
    let reconcile_notify = Arc::new(Notify::new());
    let processor = EventProcessor::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&http_pool),
        Arc::clone(&enrichment),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake_dispatcher),
        reconcile_notify,
    );

    let app = build_health_router(HealthState {
        cfg,
        db,
        http_pool,
        enrichment,
        processor,
        rpc_state,
        monitor_state,
        tg,
        wake_dispatcher,
        started_at: Instant::now(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let base = format!("http://{addr}");
    let client = reqwest::Client::new();

    // A. Default limit=50 returns 50 newest PREDICT rows (USDT at block 100 is beyond row 50)
    let latest_50: Vec<Value> = client
        .get(format!("{base}/api/transfers?limit=50"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(latest_50.len(), 50);
    assert!(latest_50.iter().all(|r| r["token_symbol"] == "PREDICT"));
    // Row block 154 has verified sent status; odd row block 155 has filtered status
    assert_eq!(latest_50[0]["delivery_status"], "filtered");
    assert_eq!(latest_50[1]["delivery_status"], "sent");

    // B. Server-side token filter FINDS the older USDT row past limit=50 AND exposes real dead_letter status!
    let usdt_only: Vec<Value> = client
        .get(format!(
            "{base}/api/transfers?limit=50&token={}",
            address_key(TOKEN2_ADDR)
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(usdt_only.len(), 1);
    assert_eq!(usdt_only[0]["token_symbol"], "USDT");
    assert_eq!(usdt_only[0]["delivery_status"], "dead_letter");
    assert!(usdt_only[0]["delivery_error"]
        .as_str()
        .unwrap()
        .contains("chat not found"));

    // C. Server-side search by address book label ("做市商") finds the older USDT row
    let by_label: Vec<Value> = client
        .get(format!("{base}/api/transfers?limit=50&q=做市商"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(by_label.len(), 1);
    assert_eq!(by_label[0]["tx_hash"], usdt_tx);

    // D. whale_only, watched_only, type=buy, and hide_filtered filters work in SQL
    let whale_rows: Vec<Value> = client
        .get(format!("{base}/api/transfers?limit=50&whale_only=true"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(whale_rows.len(), 1);
    assert_eq!(whale_rows[0]["tx_hash"], usdt_tx);

    let watched_rows: Vec<Value> = client
        .get(format!("{base}/api/transfers?limit=50&watched_only=true"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(watched_rows.len(), 1);
    assert_eq!(watched_rows[0]["is_watched"], true);

    let buy_rows: Vec<Value> = client
        .get(format!("{base}/api/transfers?limit=50&type=buy"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(buy_rows.len(), 1);

    let clean_rows: Vec<Value> = client
        .get(format!("{base}/api/transfers?limit=50&hide_filtered=true"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(clean_rows.len(), 28); // 27 even PREDICT + 1 USDT
    assert!(clean_rows.iter().all(|r| r["filtered_out"] == false));

    // E. Per-token summary isolates USDT vs combined summary
    let usdt_sum: Value = client
        .get(format!(
            "{base}/api/summary?hours=24&token={}",
            address_key(TOKEN2_ADDR)
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(usdt_sum["token_symbol"], "USDT");
    assert_eq!(usdt_sum["total_events"], 1);
    assert_eq!(usdt_sum["buy_count"], 1);
    assert_eq!(usdt_sum["buy_usd_total"], "$50,000.00");

    let all_sum: Value = client
        .get(format!("{base}/api/summary?hours=24"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(all_sum["token_symbol"].is_null());
    assert_eq!(all_sum["total_events"], 56);

    // F. /api/tokens includes price_updated_at & price_age_secs for PREDICT
    let tokens_json: Vec<Value> = client
        .get(format!("{base}/api/tokens"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pred = tokens_json
        .iter()
        .find(|t| t["symbol"] == "PREDICT")
        .unwrap();
    assert_eq!(pred["price_usd"], "0.25");
    assert!(pred["price_updated_at"].as_i64().unwrap() > 0);
    assert!(pred["price_age_secs"].as_i64().unwrap() >= 0);

    srv.abort();
}

#[tokio::test]
async fn test_audit_fixes_hardening_and_regressions() {
    use bsc_token_monitor::math::parse_decimal_threshold_ceil_u256;
    use bsc_token_monitor::types::{decode_abi_string, decode_abi_u8};

    // 1. ABI decoder wraparound safety & empty "0x" rejection
    let huge_len_hex = format!("0x{:064x}{:064x}{}", 32u64, usize::MAX, "41".repeat(32));
    assert!(decode_abi_string(&huge_len_hex).is_err());
    assert!(decode_abi_u8("0x").is_err());
    assert!(decode_abi_u8("0x00").is_ok());

    // 2. Ceiling threshold parsing for low-decimal tokens (100.5 on 0-decimal => 101)
    assert_eq!(
        parse_decimal_threshold_ceil_u256("100.5", 0).unwrap(),
        U256::from(101u64)
    );
    assert_eq!(
        parse_decimal_threshold_ceil_u256("100.0", 0).unwrap(),
        U256::from(100u64)
    );

    // 3. Spin up in-memory DB + web server + mocks to verify dead-letter chat_id rewrite,
    //    silent backfill filtered_out=false, atomic whale validation, security headers,
    //    per-IP auth rate limiting, and @OtherBot command ignoring.
    let rpc_server = MockServer::start().await;
    let dex_server = MockServer::start().await;
    let tg_server = MockServer::start().await;

    let captured_tg: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_tg_c = Arc::clone(&captured_tg);
    Mock::given(method("POST"))
        .and(path("/bottest_token/sendMessage"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            if let Some(txt) = body.get("text").and_then(|v| v.as_str()) {
                captured_tg_c.lock().unwrap().push(txt.to_string());
            }
            ResponseTemplate::new(200).set_body_json(json!({
                "ok": true,
                "result": { "message_id": 2002 }
            }))
        })
        .mount(&tg_server)
        .await;

    Mock::given(method("POST"))
        .respond_with(|req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let handle = |item: &Value| -> Value {
                let id = item.get("id").cloned().unwrap_or(json!(1));
                let m = item.get("method").and_then(|v| v.as_str()).unwrap_or("");
                let result = match m {
                    "eth_blockNumber" => json!("0x100"),
                    "eth_getCode" => {
                        let target = item["params"][0].as_str().unwrap_or("");
                        if target.eq_ignore_ascii_case(&format!("{TOKEN_ADDR:#x}")) {
                            json!("0x60806040")
                        } else {
                            json!("0x")
                        }
                    }
                    "eth_call" => {
                        let data = item["params"][0]["data"].as_str().unwrap_or("");
                        if data == "0x06fdde03" {
                            json!(encode_abi_string_hex("Predict"))
                        } else if data == "0x95d89b41" {
                            json!(encode_abi_string_hex("PREDICT"))
                        } else if data == "0x313ce567" {
                            json!(encode_u256_hex(U256::from(18u64)))
                        } else {
                            json!(encode_u256_hex(parse_decimal_to_u256("100", 18).unwrap()))
                        }
                    }
                    "eth_getTransactionReceipt" => json!({
                        "transactionHash": "0x2222222222222222222222222222222222222222222222222222222222222222",
                        "from": format!("{USER_FROM:#x}"),
                        "to": format!("{TOKEN_ADDR:#x}"),
                        "status": "0x1",
                        "logs": []
                    }),
                    _ => json!(null),
                };
                json!({ "jsonrpc": "2.0", "id": id, "result": result })
            };
            if let Some(arr) = body.as_array() {
                ResponseTemplate::new(200)
                    .set_body_json(Value::Array(arr.iter().map(handle).collect()))
            } else {
                ResponseTemplate::new(200).set_body_json(handle(&body))
            }
        })
        .mount(&rpc_server)
        .await;

    let db = Database::connect("sqlite::memory:").await.unwrap();
    let mut tok = test_token(TOKEN_ADDR, "PREDICT", "Predict", 18);
    tok.min_transfer_amount = Some("50".to_string());
    db.upsert_token(&tok).await.unwrap();

    // Create a stale dead-letter notification targeting an OLD invalid chat_id (-6087199675)
    db.enqueue_notification("transfer:0xdead1:0", "-6087199675", "<b>alert</b>", 0)
        .await
        .unwrap();
    db.enqueue_notification("whale:0xdead2:0", "-6087199675", "<b>whale</b>", 8)
        .await
        .unwrap();
    let now_s = Utc::now().timestamp();
    let c1 = db
        .claim_next_notification(now_s, 30)
        .await
        .unwrap()
        .unwrap();
    db.mark_notification_dead_letter(c1.id, "HTTP 400: chat not found")
        .await
        .unwrap();
    let c2 = db
        .claim_next_notification(now_s, 30)
        .await
        .unwrap()
        .unwrap();
    db.mark_notification_dead_letter(c2.id, "HTTP 400: chat not found")
        .await
        .unwrap();

    let mut cfg_val = (*test_config(
        vec![rpc_server.uri()],
        vec![],
        tg_server.uri(),
        dex_server.uri(),
        "sqlite::memory:".to_string(),
    ))
    .clone();
    cfg_val.telegram_chat_id = "6087199675".to_string();
    cfg_val.whale_chat_id = Some("-100888777666".to_string());
    let cfg = Arc::new(cfg_val);

    let http_pool = HttpRpcPool::new(cfg.bsc_http_rpc_urls.clone()).unwrap();
    let price_service = PriceService::new(cfg.dexscreener_api_base_url.clone(), 60, HashSet::new());
    let enrichment = EnrichmentService::new(Arc::clone(&http_pool), price_service, 800);
    let (monitor_state, _rx) = MonitorState::with_config(
        vec![tok.clone()],
        vec![],
        MonitorRuntimeConfig::from_config(&cfg, false, "0".to_string()),
    );
    let rpc_state = Arc::new(RpcRuntimeState::new(false));
    let tg =
        TelegramClient::new(cfg.telegram_api_base_url.clone(), "test_token".to_string()).unwrap();
    let wake = Arc::new(Notify::new());
    let reconcile = Arc::new(Notify::new());
    let processor = EventProcessor::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&http_pool),
        Arc::clone(&enrichment),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake),
        Arc::clone(&reconcile),
    );

    // 4. Silent backfill event that meets min threshold must have filtered_out == false
    let silent_log = ParsedTransferLog {
        token_address: TOKEN_ADDR,
        from: USER_FROM,
        to: USER_TO,
        amount: parse_decimal_to_u256("100", 18).unwrap(),
        tx_hash: B256::repeat_byte(0x22),
        log_index: 0,
        block_number: 256,
        block_hash: B256::repeat_byte(0x33),
        block_timestamp: Some(now_s as u64),
        removed: false,
        source: EventSource::HttpBackfill,
        detected_at_ms: now_s * 1000,
    };
    assert!(processor.process_log_with_options(silent_log, true).await);
    let recent = db.get_recent_transfers(5).await.unwrap();
    assert_eq!(recent.len(), 1);
    assert!(!recent[0].notified);
    assert!(
        !recent[0].filtered_out,
        "silent backfill event meeting thresholds must NOT be marked filtered_out"
    );

    // 5. @OtherBot command is ignored cleanly without unauthorized spam
    let (_stx, srx) = watch::channel(false);
    let cmd = CommandHandler::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&tg),
        Arc::clone(&http_pool),
        Arc::clone(&enrichment),
        Arc::clone(&processor),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake),
        Instant::now(),
        srx,
    );
    cmd.set_bot_username(Some("ppdaibi_bot".to_string()));
    cmd.handle_message(TgMessage {
        message_id: 1,
        from: Some(TgUser {
            id: 999_999, // NOT admin
            username: Some("stranger".to_string()),
        }),
        chat: TgChat { id: -10012345 },
        text: Some("/start@other_unrelated_bot".to_string()),
    })
    .await;
    assert!(
        captured_tg.lock().unwrap().is_empty(),
        "command addressed to @other_unrelated_bot must be ignored before admin check"
    );

    // 6. Start web router to test security headers, dead-letter chat_id rewrite, atomic whale,
    //    token re-enable preserving min_transfer_amount, and per-IP auth rate limiting.
    let app = build_health_router(HealthState {
        cfg: Arc::clone(&cfg),
        db: db.clone(),
        http_pool: Arc::clone(&http_pool),
        enrichment: Arc::clone(&enrichment),
        processor: Arc::clone(&processor),
        rpc_state: Arc::clone(&rpc_state),
        monitor_state: Arc::clone(&monitor_state),
        tg: Arc::clone(&tg),
        wake_dispatcher: Arc::clone(&wake),
        started_at: Instant::now(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = reqwest::Client::new();

    // 6a. Security headers present on HTML & API responses
    let idx_resp = client.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(idx_resp.headers().get("x-frame-options").unwrap(), "DENY");
    assert_eq!(
        idx_resp.headers().get("x-content-type-options").unwrap(),
        "nosniff"
    );
    assert_eq!(
        idx_resp.headers().get("referrer-policy").unwrap(),
        "no-referrer"
    );
    assert!(idx_resp
        .headers()
        .get("content-security-policy")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("frame-ancestors 'none'"));

    // 6b. Retry dead letters rewrites stale chat_id to current TELEGRAM_CHAT_ID / WHALE_CHAT_ID
    let retry_resp = client
        .post(format!("{base}/api/control/queue/retry"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(retry_resp.status(), reqwest::StatusCode::OK);
    let retried_items = [
        db.claim_next_notification(Utc::now().timestamp() + 5, 30)
            .await
            .unwrap()
            .unwrap(),
        db.claim_next_notification(Utc::now().timestamp() + 5, 30)
            .await
            .unwrap()
            .unwrap(),
    ];
    let whale_item = retried_items
        .iter()
        .find(|i| i.dedupe_key.starts_with("whale:"))
        .unwrap();
    let main_item = retried_items
        .iter()
        .find(|i| i.dedupe_key.starts_with("transfer:"))
        .unwrap();
    assert_eq!(whale_item.chat_id, "-100888777666");
    assert_eq!(main_item.chat_id, "6087199675");
    assert!(whale_item.last_error.is_none());
    assert!(main_item.last_error.is_none());

    // 6c. Atomic validation on /api/control/whale: valid usd + invalid amount must NOT persist usd
    let prev_usd = monitor_state.whale_threshold_usd();
    let bad_whale = client
        .post(format!("{base}/api/control/whale"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "usd": "5,000", "amount": "not_a_number" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_whale.status(), reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(
        monitor_state.whale_threshold_usd(),
        prev_usd,
        "partial write leaked on invalid whale amount"
    );

    // Comma-formatted USD succeeds cleanly
    let ok_whale = client
        .post(format!("{base}/api/control/whale"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "usd": "$5,000", "amount": "0" }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_whale.status(), reqwest::StatusCode::OK);
    assert_eq!(
        monitor_state.whale_threshold_usd(),
        Some(Decimal::from(5_000u64))
    );

    // 6d. Disabling then re-enabling token preserves its per-token min_transfer_amount ("50") in memory
    let del_tok = client
        .delete(format!("{base}/api/control/tokens/{TOKEN_ADDR:#x}"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(del_tok.status(), reqwest::StatusCode::OK);
    let readd_tok = client
        .post(format!("{base}/api/control/tokens"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "address": format!("{TOKEN_ADDR:#x}") }))
        .send()
        .await
        .unwrap();
    assert_eq!(readd_tok.status(), reqwest::StatusCode::OK);
    assert_eq!(
        monitor_state
            .get_token(&TOKEN_ADDR)
            .unwrap()
            .min_transfer_amount
            .as_deref(),
        Some("50"),
        "re-enabling token must preserve per-token min_transfer_amount in memory"
    );

    // 6e. Strict CSP, Permissions-Policy, and Cache-Control: no-store on /api/*
    let ov_resp = client
        .get(format!("{base}/api/overview"))
        .send()
        .await
        .unwrap();
    let csp = ov_resp
        .headers()
        .get("content-security-policy")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(csp.contains("script-src 'self'"));
    assert!(csp.contains("object-src 'none'"));
    assert!(csp.contains("frame-ancestors 'none'"));
    assert_eq!(ov_resp.headers().get("cache-control").unwrap(), "no-store");
    assert!(ov_resp.headers().get("permissions-policy").is_some());

    // 6e-2. /api/check?fresh=1 and /api/transfers?whale_only=1 must parse "1" leniently (not 400)
    let check_fresh_pub = client
        .get(format!("{base}/api/check?fresh=1"))
        .send()
        .await
        .unwrap();
    assert!(
        check_fresh_pub.status() == reqwest::StatusCode::OK
            || check_fresh_pub.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    let check_pub_json: Value = check_fresh_pub.json().await.unwrap();
    assert_eq!(check_pub_json["chat_id_masked"], true);
    assert!(!check_pub_json["telegram_chat_id"]
        .as_str()
        .unwrap()
        .contains("6087199675"));

    let check_fresh_auth = client
        .get(format!("{base}/api/check?fresh=1"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    let check_auth_json: Value = check_fresh_auth.json().await.unwrap();
    assert_eq!(check_auth_json["chat_id_masked"], false);
    assert_eq!(check_auth_json["telegram_chat_id"], "6087199675");

    let tr_lenient = client
        .get(format!("{base}/api/transfers?whale_only=1"))
        .send()
        .await
        .unwrap();
    assert_eq!(tr_lenient.status(), reqwest::StatusCode::OK);

    // 6f. Single dead-letter retry endpoint + unauthenticated dead-letter Chat ID masking
    db.enqueue_notification("transfer:0xsingle:0", "-6087199675", "<b>one</b>", 0)
        .await
        .unwrap();
    let claimed_single = db
        .claim_next_notification(Utc::now().timestamp() + 10, 30)
        .await
        .unwrap()
        .unwrap();
    db.mark_notification_dead_letter(claimed_single.id, "HTTP 400: chat not found")
        .await
        .unwrap();

    let dead_pub: Value = client
        .get(format!("{base}/api/queue/failed"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dead_pub[0]["chat_id_masked"], true);
    assert!(!dead_pub[0]["chat_id"]
        .as_str()
        .unwrap()
        .contains("6087199675"));

    let dead_auth: Value = client
        .get(format!("{base}/api/queue/failed"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dead_auth[0]["chat_id_masked"], false);
    assert_eq!(dead_auth[0]["chat_id"], "-6087199675");

    let single_retry = client
        .post(format!(
            "{base}/api/control/queue/retry/{}",
            claimed_single.id
        ))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(single_retry.status(), reqwest::StatusCode::OK);
    let reclaimed = db
        .claim_next_notification(Utc::now().timestamp() + 20, 30)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reclaimed.id, claimed_single.id);
    assert_eq!(reclaimed.chat_id, "6087199675");

    // 6g. /api/control/test rejects malformed custom chat_id upfront
    let bad_test_chat = client
        .post(format!("{base}/api/control/test"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "chat_id": "invalid chat id!!!" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_test_chat.status(), reqwest::StatusCode::BAD_REQUEST);

    // 6h. X-Forwarded-For leftmost spoofing resistance: random fake leftmost IPs with same
    //     proxy-appended rightmost IP STILL trigger per-IP HTTP 429 after 10 wrong attempts.
    for i in 0..10 {
        let r = client
            .post(format!("{base}/api/auth/verify"))
            .header("X-Forwarded-For", format!("192.0.2.{i}, 203.0.113.77"))
            .header("X-Admin-Token", "wrong_pass")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), reqwest::StatusCode::UNAUTHORIZED);
    }
    let blocked = client
        .post(format!("{base}/api/auth/verify"))
        .header("X-Forwarded-For", "192.0.2.99, 203.0.113.77")
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);

    srv.abort();
}

#[tokio::test]
async fn test_one_click_stop_silences_all_channels_and_clears_queue() {
    let rpc_server = MockServer::start().await;
    let dex_server = MockServer::start().await;
    let tg_server = MockServer::start().await;

    let get_logs_calls = Arc::new(AtomicUsize::new(0));
    let get_logs_calls_c = Arc::clone(&get_logs_calls);

    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            let m = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
            let id = body.get("id").cloned().unwrap_or(json!(1));
            match m {
                "eth_blockNumber" => {
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"jsonrpc":"2.0","id":id,"result":"0x41a"}))
                    // 1050
                }
                "eth_getLogs" => {
                    get_logs_calls_c.fetch_add(1, Ordering::SeqCst);
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"jsonrpc":"2.0","id":id,"result":[]}))
                }
                "eth_getTransactionByHash" | "eth_getTransactionReceipt" => {
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"jsonrpc":"2.0","id":id,"result":null}))
                }
                _ => ResponseTemplate::new(200)
                    .set_body_json(json!({"jsonrpc":"2.0","id":id,"result":null})),
            }
        })
        .mount(&rpc_server)
        .await;

    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"pairs": []})))
        .mount(&dex_server)
        .await;

    let tg_payloads: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let tg_payloads_c = Arc::clone(&tg_payloads);
    Mock::given(method("POST"))
        .and(path("/bottest_token/sendMessage"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            tg_payloads_c.lock().unwrap().push(body);
            ResponseTemplate::new(200).set_body_json(json!({
                "ok": true,
                "result": { "message_id": 77 }
            }))
        })
        .mount(&tg_server)
        .await;

    let cfg = test_config(
        vec![rpc_server.uri()],
        vec![],
        tg_server.uri(),
        dex_server.uri(),
        "sqlite::memory:".to_string(),
    );
    let db = Database::connect(&cfg.database_url).await.unwrap();
    let tok = test_token(TOKEN_ADDR, "TEST", "Test Token", 18);
    db.upsert_token(&tok).await.unwrap();
    db.advance_last_processed_block(1000).await.unwrap();

    let (monitor_state, tokens_rx) = MonitorState::new(vec![tok], false, "0".to_string());
    assert_eq!(tokens_rx.borrow().as_slice(), &[TOKEN_ADDR]);

    let http_pool = HttpRpcPool::new(cfg.bsc_http_rpc_urls.clone()).unwrap();
    let rpc_state = Arc::new(RpcRuntimeState::new(false));
    rpc_state.set_last_processed_block(1000);
    let price_service = PriceService::new(cfg.dexscreener_api_base_url.clone(), 60, HashSet::new());
    let enrichment = EnrichmentService::new(Arc::clone(&http_pool), price_service, 800);
    let tg =
        TelegramClient::new(cfg.telegram_api_base_url.clone(), "test_token".to_string()).unwrap();
    let wake_disp = Arc::new(Notify::new());
    let reconcile_notify = Arc::new(Notify::new());
    let processor = EventProcessor::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&http_pool),
        Arc::clone(&enrichment),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake_disp),
        Arc::clone(&reconcile_notify),
    );

    // Record one notified transfer BEFORE stopping so we can later test removed/reorg suppression
    let pre_tx = B256::repeat_byte(0xaa);
    let pre_bh = B256::repeat_byte(0xbb);
    let now_s = Utc::now().timestamp();
    assert!(
        processor
            .process_log(ParsedTransferLog {
                token_address: TOKEN_ADDR,
                from: USER_FROM,
                to: USER_TO,
                amount: parse_decimal_to_u256("500", 18).unwrap(),
                tx_hash: pre_tx,
                log_index: 0,
                block_number: 1001,
                block_hash: pre_bh,
                block_timestamp: Some(now_s as u64),
                removed: false,
                detected_at_ms: now_s * 1000,
                source: EventSource::Ws,
            })
            .await
    );
    // Plus 2 extra pending notifications in queue (total 3 pending before /stop)
    db.enqueue_notification("backlog_1", "-100999", "old alert 1", 0)
        .await
        .unwrap();
    db.enqueue_notification("backlog_2", "-100999", "old alert 2", 0)
        .await
        .unwrap();
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 3);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let cmd = CommandHandler::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&tg),
        Arc::clone(&http_pool),
        Arc::clone(&enrichment),
        Arc::clone(&processor),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake_disp),
        Instant::now(),
        shutdown_rx.clone(),
    );

    // 1. Admin invokes `/stop` -> persists paused, unsubscribes WS tokens, purges pending queue
    cmd.handle_message(TgMessage {
        message_id: 10,
        from: Some(TgUser {
            id: 42,
            username: Some("admin".to_string()),
        }),
        chat: TgChat { id: 999 },
        text: Some("/stop".to_string()),
    })
    .await;

    assert!(monitor_state.is_paused());
    assert!(db.is_paused().await.unwrap());
    assert!(
        tokens_rx.borrow().is_empty(),
        "WS watched token list must become empty immediately on /stop"
    );
    assert_eq!(
        db.get_queue_counts().await.unwrap().pending,
        0,
        "/stop must clear all pending notifications"
    );
    {
        let sent = tg_payloads.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let text = sent[0]["text"].as_str().unwrap_or("");
        assert!(
            text.contains("已一键停止全部监控与推送"),
            "reply was: {text}"
        );
        assert!(
            text.contains("<b>3</b>"),
            "reply should report 3 cleared queued messages: {text}"
        );
        let kb = sent[0]["reply_markup"]["inline_keyboard"].to_string();
        assert!(
            kb.contains("cmd:resume"),
            "stopped reply must offer one-click resume button"
        );
    }
    tg_payloads.lock().unwrap().clear();

    // 2. Live transfer & reorg removed log are completely silenced while stopped
    assert!(
        !processor
            .process_log(ParsedTransferLog {
                token_address: TOKEN_ADDR,
                from: USER_FROM,
                to: USER_TO,
                amount: parse_decimal_to_u256("999", 18).unwrap(),
                tx_hash: B256::repeat_byte(0xcc),
                log_index: 1,
                block_number: 1002,
                block_hash: B256::repeat_byte(0xdd),
                block_timestamp: Some(now_s as u64),
                removed: false,
                detected_at_ms: now_s * 1000,
                source: EventSource::Ws,
            })
            .await
    );
    processor
        .process_log(ParsedTransferLog {
            token_address: TOKEN_ADDR,
            from: USER_FROM,
            to: USER_TO,
            amount: parse_decimal_to_u256("500", 18).unwrap(),
            tx_hash: pre_tx,
            log_index: 0,
            block_number: 1001,
            block_hash: pre_bh,
            block_timestamp: Some(now_s as u64),
            removed: true,
            detected_at_ms: now_s * 1000,
            source: EventSource::Ws,
        })
        .await;
    assert_eq!(
        db.get_queue_counts().await.unwrap().pending,
        0,
        "live transfers and reorg events must not enqueue notifications while stopped"
    );

    // 3. AlertManager anomaly & recovery notices are silenced while stopped
    let alert_mgr = AlertManager::new(
        db.clone(),
        Arc::clone(&tg),
        Arc::clone(&monitor_state),
        "-100999".to_string(),
        Arc::clone(&wake_disp),
        60,
    );
    alert_mgr
        .report_anomaly(AlertKind::WsDisconnectedLong, "ws down")
        .await;
    alert_mgr
        .report_recovered(AlertKind::WsDisconnectedLong, "ws up")
        .await;
    assert_eq!(
        db.get_queue_counts().await.unwrap().pending,
        0,
        "AlertManager must stay completely silent while stopped"
    );

    // 4. DigestScheduler is silenced while stopped
    let digest = DigestScheduler::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&monitor_state),
        Arc::clone(&wake_disp),
        shutdown_rx.clone(),
    );
    let digest_enqueued = digest
        .enqueue_digest_for_slot("2026-12-15", 9)
        .await
        .unwrap();
    assert!(!digest_enqueued);
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 0);

    // 5. BlockReconciler skips eth_getLogs while stopped and advances block cursor to tip (1050)
    let reconciler = BlockReconciler::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&http_pool),
        Arc::clone(&processor),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&reconcile_notify),
        shutdown_rx.clone(),
    );
    reconciler.reconcile_once(true).await;
    assert_eq!(
        get_logs_calls.load(Ordering::SeqCst),
        0,
        "reconciler must not call eth_getLogs while stopped"
    );
    assert_eq!(
        db.get_last_processed_block().await.unwrap(),
        Some(1050),
        "reconciler must advance block cursor to chain tip while stopped"
    );

    // 6. NotificationDispatcher refuses to claim or send even if a row is injected directly into DB
    db.enqueue_notification("stray_while_stopped", "-100999", "SHOULD_NOT_SEND", 10)
        .await
        .unwrap();
    let (disp_tx, disp_rx) = watch::channel(false);
    let disp_handle = tokio::spawn(
        NotificationDispatcher::new(
            db.clone(),
            Arc::clone(&tg),
            Arc::clone(&monitor_state),
            Arc::clone(&wake_disp),
            10,
            3,
            true,
            disp_rx,
        )
        .run(),
    );
    wake_disp.notify_one();
    tokio::time::sleep(Duration::from_millis(250)).await;
    let _ = disp_tx.send(true);
    let _ = disp_handle.await;
    assert!(
        tg_payloads.lock().unwrap().is_empty(),
        "NotificationDispatcher must never send to Telegram while stopped"
    );
    assert_eq!(db.get_queue_counts().await.unwrap().sent, 0);
    // Clean up stray test row before resuming
    db.clear_pending_notifications().await.unwrap();

    // 7. Admin invokes `/resume` -> restores WS token subscription and unpauses cleanly
    cmd.handle_message(TgMessage {
        message_id: 11,
        from: Some(TgUser {
            id: 42,
            username: Some("admin".to_string()),
        }),
        chat: TgChat { id: 999 },
        text: Some("/resume".to_string()),
    })
    .await;
    assert!(!monitor_state.is_paused());
    assert!(!db.is_paused().await.unwrap());
    assert_eq!(tokens_rx.borrow().as_slice(), &[TOKEN_ADDR]);
    {
        let sent = tg_payloads.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let kb = sent[0]["reply_markup"]["inline_keyboard"].to_string();
        assert!(
            kb.contains("cmd:stop"),
            "resumed reply must offer one-click stop button"
        );
    }

    // 8. Web Console `POST /api/control/stop` purges pending queue and returns cleared_pending
    db.enqueue_notification("web_q1", "-100999", "msg1", 0)
        .await
        .unwrap();
    db.enqueue_notification("web_q2", "-100999", "msg2", 0)
        .await
        .unwrap();
    let app = build_health_router(HealthState {
        cfg: Arc::clone(&cfg),
        db: db.clone(),
        http_pool: Arc::clone(&http_pool),
        enrichment: Arc::clone(&enrichment),
        processor: Arc::clone(&processor),
        rpc_state: Arc::clone(&rpc_state),
        monitor_state: Arc::clone(&monitor_state),
        tg: Arc::clone(&tg),
        wake_dispatcher: Arc::clone(&wake_disp),
        started_at: Instant::now(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = reqwest::Client::new();
    let stop_resp = client
        .post(format!("http://{addr}/api/control/stop"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(stop_resp.status(), reqwest::StatusCode::OK);
    let body: Value = stop_resp.json().await.unwrap();
    assert_eq!(body["ok"], json!(true));
    assert_eq!(body["paused"], json!(true));
    assert_eq!(body["cleared_pending"], json!(2));
    assert!(monitor_state.is_paused());
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 0);

    let _ = shutdown_tx.send(true);
    srv.abort();
}

#[tokio::test]
async fn test_seamless_token_switch_small_amount_filter_and_env_sync() {
    let token3_addr = address!("bb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c");

    fn abi_str(s: &str) -> String {
        let mut hex_out =
            String::from("0x0000000000000000000000000000000000000000000000000000000000000020");
        hex_out.push_str(&format!("{:064x}", s.len()));
        let mut padded = s.as_bytes().to_vec();
        while !padded.len().is_multiple_of(32) {
            padded.push(0);
        }
        for b in padded {
            hex_out.push_str(&format!("{b:02x}"));
        }
        hex_out
    }

    let rpc_server = MockServer::start().await;
    let dex_server = MockServer::start().await;
    let tg_server = MockServer::start().await;

    let t1_hex = address_key(TOKEN_ADDR);
    let t2_hex = address_key(TOKEN2_ADDR);
    let t3_hex = address_key(token3_addr);

    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            let handle_one = |item: &Value| -> Value {
                let m = item.get("method").and_then(|v| v.as_str()).unwrap_or("");
                let id = item.get("id").cloned().unwrap_or(json!(1));
                match m {
                    "eth_blockNumber" => json!({"jsonrpc":"2.0","id":id,"result":"0x7d0"}), // 2000
                    "eth_getCode" => {
                        let target = item["params"][0]
                            .as_str()
                            .unwrap_or("")
                            .to_ascii_lowercase();
                        let code = if target == t1_hex || target == t2_hex || target == t3_hex {
                            "0x6080604052"
                        } else {
                            "0x"
                        };
                        json!({"jsonrpc":"2.0","id":id,"result":code})
                    }
                    "eth_call" => {
                        let to = item["params"][0]["to"]
                            .as_str()
                            .unwrap_or("")
                            .to_ascii_lowercase();
                        let data = item["params"][0]["data"]
                            .as_str()
                            .unwrap_or("")
                            .to_ascii_lowercase();
                        let (name, sym) = if to == t1_hex {
                            ("Predict Token", "PREDICT")
                        } else if to == t2_hex {
                            ("Tether USD", "USDT")
                        } else if to == t3_hex {
                            ("Wrapped BNB", "WBNB")
                        } else {
                            return json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":"execution reverted"}});
                        };
                        let res = if data.starts_with("0x06fdde03") {
                            abi_str(name)
                        } else if data.starts_with("0x95d89b41") {
                            abi_str(sym)
                        } else if data.starts_with("0x313ce567") {
                            "0x0000000000000000000000000000000000000000000000000000000000000012"
                                .to_string()
                        } else {
                            "0x0000000000000000000000000000000000000000000000000000000000000000"
                                .to_string()
                        };
                        json!({"jsonrpc":"2.0","id":id,"result":res})
                    }
                    _ => json!({"jsonrpc":"2.0","id":id,"result":null}),
                }
            };
            if let Some(arr) = body.as_array() {
                ResponseTemplate::new(200)
                    .set_body_json(Value::Array(arr.iter().map(handle_one).collect()))
            } else {
                ResponseTemplate::new(200).set_body_json(handle_one(&body))
            }
        })
        .mount(&rpc_server)
        .await;

    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"pairs": []})))
        .mount(&dex_server)
        .await;

    let tg_replies: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let tg_replies_c = Arc::clone(&tg_replies);
    Mock::given(method("POST"))
        .and(path("/bottest_token/sendMessage"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            if let Some(t) = body["text"].as_str() {
                tg_replies_c.lock().unwrap().push(t.to_string());
            }
            ResponseTemplate::new(200).set_body_json(json!({
                "ok": true,
                "result": { "message_id": 88 }
            }))
        })
        .mount(&tg_server)
        .await;

    let cfg = test_config(
        vec![rpc_server.uri()],
        vec![],
        tg_server.uri(),
        dex_server.uri(),
        "sqlite::memory:".to_string(),
    );
    let db = Database::connect(&cfg.database_url).await.unwrap();
    let tok1 = test_token(TOKEN_ADDR, "PREDICT", "Predict Token", 18);
    db.upsert_token(&tok1).await.unwrap();
    db.set_paused(true).await.unwrap();
    db.set_last_processed_block(1500).await.unwrap();
    db.enqueue_notification("old_tok1_a", "-100999", "old1", 0)
        .await
        .unwrap();
    db.enqueue_notification("old_tok1_b", "-100999", "old2", 0)
        .await
        .unwrap();

    // Start paused with TOKEN_ADDR
    let (monitor_state, tokens_rx) = MonitorState::new(vec![tok1], true, "0".to_string());
    assert!(tokens_rx.borrow().is_empty());

    let http_pool = HttpRpcPool::new(cfg.bsc_http_rpc_urls.clone()).unwrap();
    let rpc_state = Arc::new(RpcRuntimeState::new(false));
    rpc_state.set_last_processed_block(1500);
    let price_service = PriceService::new(cfg.dexscreener_api_base_url.clone(), 60, HashSet::new());
    let enrichment = EnrichmentService::new(Arc::clone(&http_pool), price_service, 800);
    let tg =
        TelegramClient::new(cfg.telegram_api_base_url.clone(), "test_token".to_string()).unwrap();
    let wake_disp = Arc::new(Notify::new());
    let reconcile_notify = Arc::new(Notify::new());
    let processor = EventProcessor::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&http_pool),
        Arc::clone(&enrichment),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake_disp),
        Arc::clone(&reconcile_notify),
    );
    let (_stx, srx) = watch::channel(false);
    let cmd = CommandHandler::new(
        Arc::clone(&cfg),
        db.clone(),
        Arc::clone(&tg),
        Arc::clone(&http_pool),
        Arc::clone(&enrichment),
        Arc::clone(&processor),
        Arc::clone(&monitor_state),
        Arc::clone(&rpc_state),
        Arc::clone(&wake_disp),
        Instant::now(),
        srx,
    );

    let mk_admin = |text: &str| TgMessage {
        message_id: 1,
        from: Some(TgUser {
            id: 42,
            username: Some("admin".to_string()),
        }),
        chat: TgChat { id: 999 },
        text: Some(text.to_string()),
    };

    // 1. `/switch` with a BscScan URL + Chinese shorthand `5万` (50,000) while stopped:
    //    atomically switches to USDT, clears old pending queue, advances cursor to 2000, auto-resumes!
    let bscscan_url = format!(
        "https://bscscan.com/token/{}",
        address_checksum(TOKEN2_ADDR)
    );
    cmd.handle_message(mk_admin(&format!("/switch {bscscan_url} 5万")))
        .await;

    assert!(
        !monitor_state.is_paused(),
        "/switch must auto-resume stopped monitor"
    );
    assert!(!db.is_paused().await.unwrap());
    assert_eq!(tokens_rx.borrow().as_slice(), &[TOKEN2_ADDR]);
    assert_eq!(db.get_queue_counts().await.unwrap().pending, 0);
    assert_eq!(db.get_last_processed_block().await.unwrap(), Some(2000));
    let active_usdt = monitor_state.get_token(&TOKEN2_ADDR).unwrap();
    assert_eq!(active_usdt.min_transfer_amount.as_deref(), Some("50000"));
    assert!(monitor_state.get_token(&TOKEN_ADDR).is_none());

    // 2. Small-transfer filtering: 49,999.99 USDT is filtered out; 50,000 USDT passes & queues!
    let now_s = Utc::now().timestamp();
    processor
        .process_log(ParsedTransferLog {
            token_address: TOKEN2_ADDR,
            from: USER_FROM,
            to: USER_TO,
            amount: parse_decimal_to_u256("49999.99", 18).unwrap(),
            tx_hash: B256::repeat_byte(0x11),
            log_index: 0,
            block_number: 2001,
            block_hash: B256::repeat_byte(0x12),
            block_timestamp: Some(now_s as u64),
            removed: false,
            detected_at_ms: now_s * 1000,
            source: EventSource::Ws,
        })
        .await;
    assert_eq!(
        db.get_queue_counts().await.unwrap().pending,
        0,
        "transfer below 50,000 USDT must be filtered out"
    );

    processor
        .process_log(ParsedTransferLog {
            token_address: TOKEN2_ADDR,
            from: USER_FROM,
            to: USER_TO,
            amount: parse_decimal_to_u256("50000", 18).unwrap(),
            tx_hash: B256::repeat_byte(0x13),
            log_index: 0,
            block_number: 2002,
            block_hash: B256::repeat_byte(0x14),
            block_timestamp: Some(now_s as u64),
            removed: false,
            detected_at_ms: now_s * 1000,
            source: EventSource::Ws,
        })
        .await;
    assert_eq!(
        db.get_queue_counts().await.unwrap().pending,
        1,
        "transfer at 50,000 USDT must pass filter and enqueue"
    );
    db.clear_pending_notifications().await.unwrap();

    // 3. Single-token `/min 1.5k` -> sets global = 1500 AND syncs/clears single token's old 50000 override
    cmd.handle_message(mk_admin("/min 1.5k")).await;
    assert_eq!(monitor_state.min_transfer_amount(), "1500");
    assert_eq!(
        monitor_state
            .get_token(&TOKEN2_ADDR)
            .unwrap()
            .min_transfer_amount,
        None
    );
    processor
        .process_log(ParsedTransferLog {
            token_address: TOKEN2_ADDR,
            from: USER_FROM,
            to: USER_TO,
            amount: parse_decimal_to_u256("2000", 18).unwrap(),
            tx_hash: B256::repeat_byte(0x15),
            log_index: 0,
            block_number: 2003,
            block_hash: B256::repeat_byte(0x16),
            block_timestamp: Some(now_s as u64),
            removed: false,
            detected_at_ms: now_s * 1000,
            source: EventSource::Ws,
        })
        .await;
    assert_eq!(
        db.get_queue_counts().await.unwrap().pending,
        1,
        "2,000 USDT must pass immediately after single-token /min 1.5k"
    );
    db.clear_pending_notifications().await.unwrap();

    // 4. `/add <TOKEN_ADDR> 2k`, `/min USDT 8k`, and `/min all 500`
    cmd.handle_message(mk_admin(&format!(
        "/add {} 2k",
        address_checksum(TOKEN_ADDR)
    )))
    .await;
    assert_eq!(
        monitor_state
            .get_token(&TOKEN_ADDR)
            .unwrap()
            .min_transfer_amount
            .as_deref(),
        Some("2000")
    );
    cmd.handle_message(mk_admin("/min USDT 8k")).await;
    assert_eq!(
        monitor_state
            .get_token(&TOKEN2_ADDR)
            .unwrap()
            .min_transfer_amount
            .as_deref(),
        Some("8000")
    );
    cmd.handle_message(mk_admin("/min all 500")).await;
    assert_eq!(monitor_state.min_transfer_amount(), "500");
    assert_eq!(
        monitor_state
            .get_token(&TOKEN_ADDR)
            .unwrap()
            .min_transfer_amount,
        None
    );
    assert_eq!(
        monitor_state
            .get_token(&TOKEN2_ADDR)
            .unwrap()
            .min_transfer_amount,
        None
    );

    // 5. Web Console `POST /api/control/tokens/switch` with DexScreener URL + "10万"
    let app = build_health_router(HealthState {
        cfg: Arc::clone(&cfg),
        db: db.clone(),
        http_pool: Arc::clone(&http_pool),
        enrichment: Arc::clone(&enrichment),
        processor: Arc::clone(&processor),
        rpc_state: Arc::clone(&rpc_state),
        monitor_state: Arc::clone(&monitor_state),
        tg: Arc::clone(&tg),
        wake_dispatcher: Arc::clone(&wake_disp),
        started_at: Instant::now(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = reqwest::Client::new();
    let sw_resp = client
        .post(format!("http://{addr}/api/control/tokens/switch"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({
            "address": format!("https://dexscreener.com/bsc/{}", address_checksum(TOKEN_ADDR)),
            "min_transfer_amount": "10万"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(sw_resp.status(), reqwest::StatusCode::OK);
    let sw_body: Value = sw_resp.json().await.unwrap();
    assert_eq!(sw_body["ok"], json!(true));
    assert_eq!(sw_body["symbol"], json!("PREDICT"));
    assert_eq!(sw_body["effective_min_transfer_amount"], json!("100000"));
    assert_eq!(tokens_rx.borrow().as_slice(), &[TOKEN_ADDR]);

    let toks_resp: Value = client
        .get(format!("http://{addr}/api/tokens"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let active_view = toks_resp
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["enabled"] == json!(true))
        .unwrap();
    assert_eq!(active_view["symbol"], json!("PREDICT"));
    assert_eq!(
        active_view["effective_min_transfer_amount"],
        json!("100000")
    );
    assert_eq!(active_view["uses_custom_min"], json!(true));

    // 5b. Web `POST /api/control/min` in single-token mode automatically clears the sole active
    //     token's stale per-token override (`synced_single_symbol == "PREDICT"`)
    let web_min_sync = client
        .post(format!("http://{addr}/api/control/min"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "amount": "2.5k" }))
        .send()
        .await
        .unwrap();
    assert_eq!(web_min_sync.status(), reqwest::StatusCode::OK);
    let min_body: Value = web_min_sync.json().await.unwrap();
    assert_eq!(min_body["min_transfer_amount"], json!("2500"));
    assert_eq!(min_body["synced_single_symbol"], json!("PREDICT"));
    assert_eq!(
        monitor_state
            .get_token(&TOKEN_ADDR)
            .unwrap()
            .min_transfer_amount,
        None
    );

    // 5c. Telegram `/switch USDT 0` when global min is 2500 resets global min to 0 so USDT is unfiltered
    cmd.handle_message(mk_admin("/switch USDT 0")).await;
    assert_eq!(monitor_state.min_transfer_amount(), "0");
    assert_eq!(
        monitor_state
            .get_token(&TOKEN2_ADDR)
            .unwrap()
            .min_transfer_amount,
        None
    );

    // 5d. Telegram spaced shorthand `/min 5 万` parses as 50000 (not 5!)
    cmd.handle_message(mk_admin("/min 5 万")).await;
    assert_eq!(monitor_state.min_transfer_amount(), "50000");

    // 5e. Atomic `advance_last_processed_block` never rewinds backwards
    db.advance_last_processed_block(1500).await.unwrap();
    assert_eq!(db.get_last_processed_block().await.unwrap(), Some(2000));

    // 5f. While stopped, Web dead-letter retry and notify=true backfill return 409 Conflict
    let stop_r = client
        .post(format!("http://{addr}/api/control/stop"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(stop_r.status(), reqwest::StatusCode::OK);
    let retry_while_stopped = client
        .post(format!("http://{addr}/api/control/queue/retry"))
        .header("X-Admin-Token", "secret_web_pass")
        .send()
        .await
        .unwrap();
    assert_eq!(retry_while_stopped.status(), reqwest::StatusCode::CONFLICT);
    let bf_notify_stopped = client
        .post(format!("http://{addr}/api/control/backfill"))
        .header("X-Admin-Token", "secret_web_pass")
        .json(&json!({ "blocks": 10, "notify": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(bf_notify_stopped.status(), reqwest::StatusCode::CONFLICT);
    srv.abort();

    // 6. Smart startup env sync (`sync_startup_tokens`):
    let sync_db = Database::connect("sqlite::memory:").await.unwrap();
    let mut env_cfg = (*cfg).clone();
    env_cfg.initial_token_addresses = vec![TOKEN_ADDR];
    env_cfg.token_address_from_env = true;

    // 6a. Fresh DB seeds TOKEN_ADDR -> returns Ok(false)
    let seeded_switch =
        bsc_token_monitor::monitor::sync_startup_tokens(&sync_db, &http_pool, &env_cfg)
            .await
            .unwrap();
    assert!(!seeded_switch);
    let enabled = sync_db.list_enabled_tokens().await.unwrap();
    assert_eq!(enabled.len(), 1);
    assert_eq!(enabled[0].address, address_key(TOKEN_ADDR));

    // 6b. User switches live to TOKEN2_ADDR, then restarts with UNCHANGED env TOKEN_ADDRESS=TOKEN_ADDR
    let tok2 = test_token(TOKEN2_ADDR, "USDT", "Tether USD", 18);
    sync_db.switch_to_single_token(&tok2, None).await.unwrap();
    let restart_switch =
        bsc_token_monitor::monitor::sync_startup_tokens(&sync_db, &http_pool, &env_cfg)
            .await
            .unwrap();
    assert!(!restart_switch);
    let enabled_after_restart = sync_db.list_enabled_tokens().await.unwrap();
    assert_eq!(enabled_after_restart.len(), 1);
    assert_eq!(
        enabled_after_restart[0].address,
        address_key(TOKEN2_ADDR),
        "restart with unchanged TOKEN_ADDRESS env must preserve live switched token"
    );

    // 6c. User explicitly changes Railway env TOKEN_ADDRESS=token3_addr and redeploys -> returns Ok(true)!
    env_cfg.initial_token_addresses = vec![token3_addr];
    let env_changed_switch =
        bsc_token_monitor::monitor::sync_startup_tokens(&sync_db, &http_pool, &env_cfg)
            .await
            .unwrap();
    assert!(
        env_changed_switch,
        "explicit TOKEN_ADDRESS env change must return true so main advances block cursor"
    );
    let enabled_after_env_change = sync_db.list_enabled_tokens().await.unwrap();
    assert_eq!(enabled_after_env_change.len(), 1);
    assert_eq!(
        enabled_after_env_change[0].address,
        address_key(token3_addr),
        "explicit TOKEN_ADDRESS env change must seamlessly switch active token"
    );
}
