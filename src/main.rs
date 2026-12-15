use anyhow::{Context, Result};
use bsc_token_monitor::alerts::AlertManager;
use bsc_token_monitor::config::Config;
use bsc_token_monitor::db::Database;
use bsc_token_monitor::enrich::price::PriceService;
use bsc_token_monitor::enrich::EnrichmentService;
use bsc_token_monitor::health::{bind_health_listener, serve_health_server, HealthState};
use bsc_token_monitor::monitor::digest::DigestScheduler;
use bsc_token_monitor::monitor::reconciler::BlockReconciler;
use bsc_token_monitor::monitor::{EventProcessor, MonitorRuntimeConfig, MonitorState};
use bsc_token_monitor::rpc::http::HttpRpcPool;
use bsc_token_monitor::rpc::ws::WsSubscriber;
use bsc_token_monitor::rpc::RpcRuntimeState;
use bsc_token_monitor::telegram::commands::CommandHandler;
use bsc_token_monitor::telegram::dispatcher::NotificationDispatcher;
use bsc_token_monitor::telegram::formatter::format_startup_message;
use bsc_token_monitor::telegram::TelegramClient;
use bsc_token_monitor::types::{
    address_key, format_daily_report_hours, format_notify_types_csv, parse_daily_report_hours,
    parse_hex_u64, parse_notify_types, RecentBlockRecord,
};
use chrono::Utc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Notify};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

const WS_EVENT_CHANNEL_CAPACITY: usize = 4_096;

#[tokio::main]
async fn main() -> Result<()> {
    // Install rustls ring crypto provider before any TLS connections (portable, no CMake/C++ build dep)
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    init_tracing();

    let started_at = Instant::now();
    let cfg = Arc::new(Config::from_env().context("configuration validation failed")?);
    info!(config = ?cfg, "Loaded BSC token monitor configuration");

    // 1. Connect database & run migrations
    let db = Database::connect(&cfg.database_url)
        .await
        .context("database initialization failed")?;
    info!(
        backend = db.backend_name(),
        "Database connected and migrations applied"
    );

    // 2. Initialize multi-node HTTP RPC pool & verify BSC mainnet chain ID (56)
    let http_pool = HttpRpcPool::new(cfg.bsc_http_rpc_urls.clone())?;
    let chain_id = http_pool
        .verify_bsc_chain_id()
        .await
        .context("BSC chain ID verification failed")?;
    info!(
        chain_id,
        http_nodes = http_pool.total_count(),
        "Verified BSC RPC chain ID"
    );

    // 3. Seed initial configured token(s) without overwriting tokens explicitly disabled via /remove
    for &addr in &cfg.initial_token_addresses {
        let key = address_key(addr);
        if db.get_token(&key).await?.is_none() {
            info!(token = %addr.to_checksum(None), "Fetching initial ERC-20 metadata from BSC");
            let token = http_pool
                .fetch_token_metadata(addr, None)
                .await
                .with_context(|| {
                    format!(
                        "failed fetching ERC-20 metadata for initial token {}",
                        addr.to_checksum(None)
                    )
                })?;
            info!(
                symbol = %token.symbol,
                name = %token.name,
                decimals = token.decimals,
                address = %token.checksum_address,
                "Registered initial monitored token"
            );
            db.upsert_token(&token).await?;
        }
    }

    // 4. Load persisted state (paused, thresholds, type filter, digest schedule, address rules, tokens)
    let paused = db.is_paused().await?;
    let min_transfer_amount = match db.get_min_transfer_amount().await? {
        Some(saved) => saved,
        None => {
            db.set_min_transfer_amount(&cfg.min_transfer_amount).await?;
            cfg.min_transfer_amount.clone()
        }
    };
    let whale_threshold_usd = match db.get_whale_threshold_usd().await? {
        Some(saved) => saved,
        None => {
            db.set_whale_threshold_usd(cfg.whale_threshold_usd).await?;
            cfg.whale_threshold_usd
        }
    };
    let whale_threshold_amount = match db.get_whale_threshold_amount().await? {
        Some(saved) => saved,
        None => {
            db.set_whale_threshold_amount(cfg.whale_threshold_amount.as_deref())
                .await?;
            cfg.whale_threshold_amount.clone()
        }
    };
    let notify_types = match db.get_notify_types().await? {
        Some(saved) => {
            parse_notify_types(&saved).unwrap_or_else(|_| MonitorRuntimeConfig::default_all_types())
        }
        None => {
            let defaults = MonitorRuntimeConfig::default_all_types();
            db.set_notify_types(&format_notify_types_csv(&defaults))
                .await?;
            defaults
        }
    };
    let daily_report_hours = match db.get_daily_report_hours().await? {
        Some(saved) => parse_daily_report_hours(&saved).unwrap_or_default(),
        None => {
            db.set_daily_report_hours(&format_daily_report_hours(&cfg.daily_report_hours))
                .await?;
            cfg.daily_report_hours.clone()
        }
    };
    let address_rules = db.list_address_rules().await?;
    let enabled_tokens = db.list_enabled_tokens().await?;

    let latest_block = http_pool
        .get_block_number()
        .await
        .context("failed fetching current BSC latest block")?;

    let (start_block, is_resumed) = match db.get_last_processed_block().await? {
        Some(prev) => {
            info!(
                last_processed_block = prev,
                latest_block,
                gap = latest_block.saturating_sub(prev),
                "Resuming from persisted block cursor; reconciler will backfill missed blocks"
            );
            (prev, true)
        }
        None => {
            info!(
                start_block = latest_block,
                "First startup: initializing cursor at latest BSC block (skipping historical replay)"
            );
            db.set_last_processed_block(latest_block).await?;
            if let Ok(Some(header)) = http_pool.get_block_header_fresh(latest_block).await {
                let ts = parse_hex_u64(&header.timestamp).unwrap_or(0) as i64;
                let _ = db
                    .upsert_recent_block(&RecentBlockRecord {
                        block_number: latest_block as i64,
                        block_hash: header.hash.to_ascii_lowercase(),
                        parent_hash: header.parent_hash.to_ascii_lowercase(),
                        block_timestamp: ts,
                        processed_at: Utc::now().timestamp(),
                    })
                    .await;
            }
            (latest_block, false)
        }
    };

    // 5. Wire shared runtime states and notification channels
    let rpc_state = Arc::new(RpcRuntimeState::new(!cfg.bsc_ws_rpc_urls.is_empty()));
    rpc_state.update_latest_chain_block(latest_block);
    rpc_state.set_last_processed_block(start_block);

    let runtime_cfg = MonitorRuntimeConfig {
        paused,
        min_transfer_amount: min_transfer_amount.clone(),
        whale_threshold_usd,
        whale_threshold_amount,
        notify_types,
        daily_report_hours,
    };
    let (monitor_state, tokens_rx) =
        MonitorState::with_config(enabled_tokens.clone(), address_rules, runtime_cfg);

    let price_service = PriceService::new(
        cfg.dexscreener_api_base_url.clone(),
        cfg.price_cache_ttl_secs,
        cfg.known_dex_pools.clone(),
    );
    let enrichment = EnrichmentService::new(
        Arc::clone(&http_pool),
        Arc::clone(&price_service),
        cfg.enrichment_timeout_ms,
    );

    // Warm price & DEX pool cache for all active tokens in background
    for token in &enabled_tokens {
        if let Ok(addr) = token.parsed_address() {
            let ps = Arc::clone(&price_service);
            tokio::spawn(async move {
                let _ = ps.refresh_token(addr).await;
            });
        }
    }

    let tg_client = TelegramClient::new(
        cfg.telegram_api_base_url.clone(),
        cfg.telegram_bot_token.clone(),
    )?;

    let wake_dispatcher = Arc::new(Notify::new());
    let reconcile_notify = Arc::new(Notify::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (event_tx, event_rx) = mpsc::channel(WS_EVENT_CHANNEL_CAPACITY);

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

    let alert_manager = AlertManager::new(
        db.clone(),
        Arc::clone(&tg_client),
        Arc::clone(&monitor_state),
        cfg.telegram_chat_id.clone(),
        Arc::clone(&wake_dispatcher),
        cfg.alert_cooldown_secs,
    );

    // 6. Enqueue startup confirmation message ONLY when monitoring is active (not stopped/paused)
    if paused {
        info!("Monitor started in stopped/paused state; suppressing startup Telegram message");
    } else {
        let startup_html = format_startup_message(
            &enabled_tokens,
            start_block,
            is_resumed,
            &min_transfer_amount,
            cfg.bsc_ws_rpc_urls.len(),
            cfg.bsc_http_rpc_urls.len(),
            db.backend_name(),
            paused,
        );
        let startup_key = format!("startup:{}", Utc::now().timestamp_millis());
        if let Err(e) = db
            .enqueue_notification(&startup_key, &cfg.telegram_chat_id, &startup_html, 10)
            .await
        {
            warn!(error = %e, "Failed enqueueing startup notification");
        } else {
            wake_dispatcher.notify_one();
        }
    }

    // 7. Bind HTTP server early so port conflicts fail fast, then spawn background tasks
    let http_listener = bind_health_listener(cfg.port)
        .await
        .context("healthcheck/web HTTP server bind failed")?;
    let mut handles = Vec::new();

    // Healthcheck & Web Console HTTP server
    {
        let health_state = HealthState {
            cfg: Arc::clone(&cfg),
            db: db.clone(),
            http_pool: Arc::clone(&http_pool),
            enrichment: Arc::clone(&enrichment),
            processor: Arc::clone(&processor),
            rpc_state: Arc::clone(&rpc_state),
            monitor_state: Arc::clone(&monitor_state),
            tg: Arc::clone(&tg_client),
            wake_dispatcher: Arc::clone(&wake_dispatcher),
            started_at,
        };
        let srx = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            serve_health_server(http_listener, health_state, srx).await;
        }));
    }

    // Persistent Telegram notification dispatcher
    {
        let dispatcher = NotificationDispatcher::new(
            db.clone(),
            Arc::clone(&tg_client),
            Arc::clone(&monitor_state),
            Arc::clone(&wake_dispatcher),
            cfg.telegram_min_interval_ms,
            cfg.max_retry_attempts,
            cfg.retry_on_ambiguous_send,
            shutdown_rx.clone(),
        );
        handles.push(tokio::spawn(async move {
            dispatcher.run().await;
        }));
    }

    // Real-time event consumer
    {
        let proc = Arc::clone(&processor);
        let srx = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            proc.run_ws_consumer(event_rx, srx).await;
        }));
    }

    // WebSocket subscriber
    {
        let ws = WsSubscriber::new(
            cfg.bsc_ws_rpc_urls.clone(),
            Arc::clone(&http_pool),
            Arc::clone(&rpc_state),
            db.clone(),
            tokens_rx,
            event_tx,
            Arc::clone(&reconcile_notify),
            shutdown_rx.clone(),
        );
        handles.push(tokio::spawn(async move {
            ws.run().await;
        }));
    }

    // HTTP block reconciler + reorg verifier
    {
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
        handles.push(tokio::spawn(async move {
            reconciler.run().await;
        }));
    }

    // Scheduled Beijing-time daily 24h flow digest
    {
        let digest = DigestScheduler::new(
            Arc::clone(&cfg),
            db.clone(),
            Arc::clone(&monitor_state),
            Arc::clone(&wake_dispatcher),
            shutdown_rx.clone(),
        );
        handles.push(tokio::spawn(async move {
            digest.run().await;
        }));
    }

    // Telegram admin command handler
    {
        let cmd_handler = CommandHandler::new(
            Arc::clone(&cfg),
            db.clone(),
            Arc::clone(&tg_client),
            Arc::clone(&http_pool),
            Arc::clone(&enrichment),
            Arc::clone(&processor),
            Arc::clone(&monitor_state),
            Arc::clone(&rpc_state),
            Arc::clone(&wake_dispatcher),
            started_at,
            shutdown_rx.clone(),
        );
        handles.push(tokio::spawn(async move {
            cmd_handler.run().await;
        }));
    }

    // Operational anomaly & recovery watchdog
    {
        let am = Arc::clone(&alert_manager);
        let c = Arc::clone(&cfg);
        let hp = Arc::clone(&http_pool);
        let rs = Arc::clone(&rpc_state);
        let srx = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            am.run_watchdog(c, hp, rs, srx).await;
        }));
    }

    info!("All BSC monitor tasks running; awaiting shutdown signal");

    // 8. Graceful shutdown on SIGINT / SIGTERM
    wait_for_shutdown_signal().await;
    info!("Shutdown signal received; stopping tasks gracefully");
    let _ = shutdown_tx.send(true);
    wake_dispatcher.notify_waiters();
    reconcile_notify.notify_waiters();

    let drain = tokio::time::timeout(Duration::from_secs(10), async {
        for h in handles {
            if let Err(e) = h.await {
                error!(error = %e, "Background task join error during shutdown");
            }
        }
    })
    .await;

    if drain.is_err() {
        warn!("Graceful shutdown timed out after 10s; exiting");
    } else {
        info!("Graceful shutdown completed cleanly");
    }

    Ok(())
}

fn init_tracing() {
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("bsc_token_monitor=info,warn"));
    let use_json = std::env::var("LOG_FORMAT")
        .map(|v| v.eq_ignore_ascii_case("json"))
        .unwrap_or(false);

    if use_json {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .json()
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_target(false)
            .compact()
            .init();
    }
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
