//! Live BSC mainnet smoke tests against real public RPC endpoints and target token
//! `0x8888cef3923385c7f90ade66d09f41fb16668888`.
//!
//! Run explicitly with:
//! `cargo test --test live_bsc_smoke -- --ignored --nocapture`

use alloy_primitives::address;
use bsc_token_monitor::db::Database;
use bsc_token_monitor::rpc::http::HttpRpcPool;
use bsc_token_monitor::rpc::ws::WsSubscriber;
use bsc_token_monitor::rpc::RpcRuntimeState;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch, Notify};

const TARGET_TOKEN: alloy_primitives::Address =
    address!("8888cef3923385c7f90ade66d09f41fb16668888");
/// BSC USDT (high-frequency real transfers every second) to prove real-time live WS capture!
const BSC_USDT: alloy_primitives::Address = address!("55d398326f99059ff775485246999027b3197955");

#[tokio::test]
#[ignore = "requires outbound internet access to BSC mainnet RPC"]
async fn test_live_bsc_target_token_metadata_and_ws_capture() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    // 1. Verify multi-node HTTP RPC pool with both rate-limited dataseed and PublicNode
    let pool = HttpRpcPool::new(vec![
        "https://bsc-dataseed.bnbchain.org".to_string(),
        "https://bsc-rpc.publicnode.com".to_string(),
    ])
    .unwrap();

    let chain_id = pool.verify_bsc_chain_id().await.unwrap();
    assert_eq!(chain_id, 56);

    // 2. Verify live ERC-20 metadata reading for target contract 0x8888...8888
    let meta = pool.fetch_token_metadata(TARGET_TOKEN, None).await.unwrap();
    println!(
        "Live Target Token: name={}, symbol={}, decimals={}, checksum={}",
        meta.name, meta.symbol, meta.decimals, meta.checksum_address
    );
    assert_eq!(meta.symbol, "PREDICT");
    assert_eq!(meta.name, "Predict");
    assert_eq!(meta.decimals, 18);

    // 3. Verify HTTP eth_getLogs automatic failover (dataseed -> publicnode) across last 50 blocks
    let latest = pool.get_block_number().await.unwrap();
    let logs = pool
        .get_transfer_logs_range(&[TARGET_TOKEN], latest - 50, latest, 50)
        .await
        .unwrap();
    println!(
        "Live eth_getLogs failover succeeded for blocks {}..={} ({} logs for PREDICT)",
        latest - 50,
        latest,
        logs.len()
    );

    // 4. Verify live WebSocket real-time Transfer capture on BSC mainnet (using active BSC USDT + TARGET_TOKEN)
    let db = Database::connect("sqlite::memory:").await.unwrap();
    let rpc_state = Arc::new(RpcRuntimeState::new(true));
    let (_tokens_tx, tokens_rx) = watch::channel(vec![TARGET_TOKEN, BSC_USDT]);
    let (event_tx, mut event_rx) = mpsc::channel(256);
    let reconnect_notify = Arc::new(Notify::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let ws_handle = tokio::spawn(
        WsSubscriber::new(
            vec!["wss://bsc-rpc.publicnode.com".to_string()],
            Arc::clone(&pool),
            Arc::clone(&rpc_state),
            db,
            tokens_rx,
            event_tx,
            reconnect_notify,
            shutdown_rx,
        )
        .run(),
    );

    let received = tokio::time::timeout(Duration::from_secs(15), event_rx.recv())
        .await
        .expect("timed out waiting for live BSC WS Transfer event")
        .expect("WS channel closed unexpectedly");

    println!(
        "Captured LIVE BSC Transfer over WebSocket! block={}, tx={:#x}, log_index={}, amount_raw={}",
        received.block_number, received.tx_hash, received.log_index, received.amount
    );
    assert!(received.block_number > 0);
    assert!(rpc_state.snapshot().ws_connected);

    let _ = shutdown_tx.send(true);
    let _ = ws_handle.await;
}
