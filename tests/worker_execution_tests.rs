use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tower::ServiceExt;

use cex_arbitrage_worker::agent::lease_fencer::LeaseFencer;
use cex_arbitrage_worker::config::SystemConfig;
use cex_arbitrage_worker::http_probe::{build_worker_probe_router, WorkerHttpState};
use cex_arbitrage_worker::node::WorkerExecutionNode;
use cex_arbitrage_worker::runtime::{
    consistent_shard_for_symbol, ConflatingShardMailbox, StrategySandboxSupervisor,
};
use cex_arbitrage_worker::types::{
    ExchangeId, FeedSource, InstrumentType, OrderBookSnapshot, PriceLevel, SandboxStatus,
};

fn make_book(
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
    bids: Vec<(Decimal, Decimal)>,
    asks: Vec<(Decimal, Decimal)>,
    ts_ms: i64,
) -> OrderBookSnapshot {
    OrderBookSnapshot {
        exchange,
        symbol: symbol.to_string(),
        instrument,
        bids: bids
            .into_iter()
            .map(|(p, q)| PriceLevel::new(p, q))
            .collect(),
        asks: asks
            .into_iter()
            .map(|(p, q)| PriceLevel::new(p, q))
            .collect(),
        timestamp_ms: ts_ms,
        sequence: 1,
        source: FeedSource::Simulated,
    }
}

#[test]
fn test_base_asset_consistent_hashing_and_latest_tick_conflation() {
    // ETH/USDT and ETH/BTC share base asset "ETH" -> MUST hash to the exact same shard!
    let s1 = consistent_shard_for_symbol("ETH/USDT", 8);
    let s2 = consistent_shard_for_symbol("ETH/BTC", 8);
    assert_eq!(s1, s2);

    // 250 rapid ticks on BTC/USDT before worker drains must coalesce 249 intermediate ticks in O(1)
    let mb = ConflatingShardMailbox::new(0, 128);
    for _ in 0..250 {
        mb.push_dirty_symbol("BTC/USDT");
    }
    let drained = mb.try_drain_batch(16);
    assert_eq!(drained, vec!["BTC/USDT".to_string()]);
}

#[test]
fn test_strategy_sandbox_catch_unwind_quarantines_panicking_strategy() {
    let sup = StrategySandboxSupervisor::new(8_000);
    let res: Result<Option<usize>, String> =
        sup.execute_isolated("strat-bad", "Faulty Strategy", || {
            panic!("simulated zero-division in custom strategy");
        });
    assert!(res.is_err());

    let ok_res = sup.execute_isolated("strat-good", "Healthy Spatial Strategy", || 42usize);
    assert_eq!(ok_res.unwrap(), Some(42));

    let snaps = sup.snapshots();
    let bad = snaps.iter().find(|s| s.strategy_id == "strat-bad").unwrap();
    let good = snaps
        .iter()
        .find(|s| s.strategy_id == "strat-good")
        .unwrap();
    assert_eq!(bad.status, SandboxStatus::QuarantinedPanic);
    assert_eq!(good.status, SandboxStatus::Healthy);
}

#[test]
fn test_split_brain_lease_fencer_autonomous_ttl_safe_hold() {
    let fencer = LeaseFencer::new();
    // Starts fenced before registration
    assert!(!fencer.is_lease_valid(1_000));

    // Acquire lease epoch #3 expiring at t=10_000
    fencer.acquire_or_renew(3, 10_000);
    assert_eq!(fencer.current_epoch(), 3);
    assert!(fencer.is_lease_valid(9_500));

    // Past t=10_000 without heartbeat renewal -> autonomously trips Safe-Hold fence!
    assert!(!fencer.is_lease_valid(10_001));
    assert!(!fencer.is_lease_valid(9_999)); // Remains fenced until explicitly renewed!
}

#[tokio::test]
async fn test_worker_execution_node_sharded_arbitrage_and_single_leg_rollback() {
    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    let now = Utc::now().timestamp_millis();

    node.store.update_book(make_book(
        ExchangeId::Binance,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3398), dec!(30))],
        vec![(dec!(3400), dec!(30))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Okx,
        "ETH/USDT",
        InstrumentType::Spot,
        vec![(dec!(3418), dec!(30))],
        vec![(dec!(3420), dec!(30))],
        now,
    ));

    // 1. Normal dual-leg spatial execution fills cleanly & queues into ResilientOutbox
    node.evaluate_dirty_batch(&["ETH/USDT".to_string()]).await;
    assert_eq!(node.fills_total(), 1);
    assert!(node.cumulative_pnl_usd() > Decimal::ZERO);
    assert!(!node.outbox.is_empty());

    // 2. Arm single-leg failure drill -> ExecutionCoordinator automatically unwinds leg 0!
    node.risk_engine.clear_cooldown();
    node.arm_rollback_drill();
    node.evaluate_dirty_batch(&["ETH/USDT".to_string()]).await;
    assert_eq!(node.rollbacks_total(), 1);
}

#[tokio::test]
async fn test_headless_worker_probe_router_exposes_only_health_and_metrics() {
    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    let app = build_worker_probe_router(WorkerHttpState {
        node_id: "worker-tokyo-01".to_string(),
        region: "ap-northeast-1".to_string(),
        node,
    });

    let health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/worker/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    let unmounted = app
        .oneshot(
            Request::builder()
                .uri("/api/admin/accounts")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unmounted.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        unmounted
            .headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
}

#[test]
fn test_control_plane_runtime_config_credential_and_venue_isolation_hot_sync() {
    use cex_arbitrage_worker::agent::apply_control_plane_sync;
    use cex_arbitrage_worker::config::{ExecutionMode, FeedMode};
    use cex_arbitrage_worker::types::{
        NodeRiskQuota, PlacementPolicy, StrategyAssignmentLease, WorkerCommandSyncResponse,
        WorkerNodeStatus, WorkerRuntimeConfigSync,
    };

    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    let sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-tokyo-01".to_string(),
        status: WorkerNodeStatus::Online,
        config_version: 9,
        node_lease_epoch: 4,
        lease_expires_at_ms: Utc::now().timestamp_millis() + 10_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota {
            max_order_notional_usd: dec!(12500),
            allocated_exposure_quota_usd: dec!(40000),
            allocated_drawdown_budget_usd: dec!(800),
            global_trading_paused: false,
            global_kill_switch: false,
            global_kill_reason: None,
        },
        assigned_leases: vec![StrategyAssignmentLease {
            instance_id: "inst-spatial-bn-byb".to_string(),
            strategy_name: "Tokyo Spatial".to_string(),
            archetype_key: "spatial_taker_taker".to_string(),
            stage_key: "production_live".to_string(),
            assigned_node_id: Some("worker-tokyo-01".to_string()),
            pinned_node_id: None,
            placement_policy: PlacementPolicy::LatencyAffinity,
            primary_venue_affinity: ExchangeId::Binance,
            lease_epoch: 4,
            lease_expires_at_ms: Utc::now().timestamp_millis() + 10_000,
            symbols: vec!["BTC/USDT".to_string(), "SOL/USDT".to_string()],
            account_ids: vec!["bn-main".to_string(), "bybit-uta-01".to_string()],
            allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Bybit],
            primary_exchange: Some(ExchangeId::Binance),
            target_exchanges: vec![ExchangeId::Bybit],
            depth_tier_key: "l2_20".to_string(),
            min_net_spread_bps: dec!(11.5),
            order_notional_usd: dec!(9000),
            enabled: true,
        }],
        pending_sim_scenarios: Vec::new(),
        runtime_config: Some(WorkerRuntimeConfigSync {
            execution_mode: "live".to_string(),
            feed_mode: "live".to_string(),
            spatial_min_net_spread_bps: dec!(14.2),
            spatial_target_notional_usd: dec!(9500),
            spatial_slippage_buffer_bps: dec!(2.5),
            enable_maker_taker: true,
            enable_perp_basis: true,
            funding_min_rate_bps: dec!(3.5),
            funding_min_apr_pct: dec!(18.0),
            funding_target_notional_usd: dec!(5000),
            triangular_min_net_profit_bps: dec!(4.0),
            triangular_target_notional_usd: dec!(3000),
            dislocation_min_bps: dec!(180.0),
            dislocation_target_notional_usd: dec!(750),
            binance_spot_taker_bps: dec!(7.5),
            okx_spot_taker_bps: dec!(8.0),
            bybit_spot_taker_bps: dec!(8.0),
            astralx_spot_taker_bps: dec!(9.5),
            isolated_venues: vec![ExchangeId::Okx, ExchangeId::Astralx],
            wallet_overrides: vec![cex_arbitrage_worker::types::AssetWalletStatus {
                exchange: ExchangeId::Binance,
                asset: "USDT".to_string(),
                deposit_enabled: true,
                withdraw_enabled: false,
                open_chains: vec![],
            }],
            binance_key: Some("bn_live_key_123456".to_string()),
            binance_secret: Some("bn_live_sec_abcdef".to_string()),
            astralx_key: Some("ast_live_key_789012".to_string()),
            astralx_secret: Some("ast_live_sec_fedcba".to_string()),
            ..Default::default()
        }),
    };

    apply_control_plane_sync(&node, &sync);

    let updated = node.config_mgr.get();
    assert_eq!(updated.execution_mode, ExecutionMode::Live);
    assert_eq!(updated.feed_mode, FeedMode::Live);
    assert_eq!(updated.symbols, vec!["BTC/USDT", "SOL/USDT"]);
    assert_eq!(updated.strategies.spatial.min_net_spread_bps, dec!(14.2));
    assert_eq!(updated.exchanges.astralx.taker_fee_bps, dec!(9.5));
    assert_eq!(updated.risk.max_order_notional_usd, dec!(12500));
    let iso = node.risk_engine.status_snapshot().isolated_venues;
    assert!(iso.contains(&ExchangeId::Okx));
    assert!(iso.contains(&ExchangeId::Astralx));
    assert!(!node
        .catalog
        .is_wallet_healthy(ExchangeId::Binance, "BTC/USDT"));
    assert!(node
        .catalog
        .is_wallet_healthy(ExchangeId::Binance, "ETH/BTC"));
    let masked = node.credential_vault.masked_status();
    assert!(masked.binance_configured);
    assert!(masked.astralx_configured);
}

#[test]
fn test_astralx_v10_worker_signing_and_ws_parsing() {
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicU64;

    use cex_arbitrage_worker::execution::live::sign_astralx_query;
    use cex_arbitrage_worker::market::astralx::{parse_astralx_ws_frame, ParsedAstralxWsFrame};

    let mut params = BTreeMap::new();
    params.insert("symbol".to_string(), "BTCUSDT_PERP".to_string());
    params.insert("side".to_string(), "BUY_OPEN".to_string());
    params.insert("orderType".to_string(), "LIMIT".to_string());
    params.insert("quantity".to_string(), "2".to_string());
    params.insert("priceType".to_string(), "INPUT".to_string());
    params.insert("price".to_string(), "95000".to_string());
    params.insert("timeInForce".to_string(), "IOC".to_string());
    params.insert("isCross".to_string(), "true".to_string());
    params.insert("timestamp".to_string(), "1752974767759".to_string());

    let (query, sig) = sign_astralx_query(&params, "worker_astralx_secret");
    assert!(query.starts_with("isCross=true&orderType=LIMIT&price=95000&priceType=INPUT&quantity=2&side=BUY_OPEN&symbol=BTCUSDT_PERP&timeInForce=IOC&timestamp=1752974767759"));
    assert_eq!(sig.len(), 64);

    let known = vec!["BTC/USDT".to_string()];
    let seq = AtomicU64::new(1);
    let raw_depth = r#"{"code":0,"data":{"a":[["95010.5","3.20"]],"b":[["95009.0","2.50"]],"s":"BTCUSDT","t":1781778985472},"sendTime":1781778985472,"symbol":"BTCUSDT","topic":"depth_full"}"#;
    match parse_astralx_ws_frame(raw_depth, &known, InstrumentType::Spot, &seq) {
        Some(ParsedAstralxWsFrame::OrderBook(book)) => {
            assert_eq!(book.exchange, ExchangeId::Astralx);
            assert_eq!(book.symbol, "BTC/USDT");
            assert_eq!(book.best_bid().unwrap().price, dec!(95009.0));
            assert_eq!(book.best_ask().unwrap().price, dec!(95010.5));
        }
        other => panic!("Expected OrderBook frame, got {:?}", other),
    }
}

#[tokio::test]
async fn test_exchange_scoped_strategy_lease_isolation_on_same_symbol() {
    use cex_arbitrage_worker::agent::apply_control_plane_sync;
    use cex_arbitrage_worker::types::{
        FeedSource, FundingRateTick, NodeRiskQuota, PlacementPolicy, StrategyAssignmentLease,
        WorkerCommandSyncResponse, WorkerNodeStatus,
    };

    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    let now = Utc::now().timestamp_millis();

    // Lease ONLY OKX BTC/USDT FundingRate (`allowed_exchanges = [Okx]`) onto this worker node
    let sync = WorkerCommandSyncResponse {
        ok: true,
        node_id: "worker-hk-02".to_string(),
        status: WorkerNodeStatus::Online,
        config_version: 10,
        node_lease_epoch: 1,
        lease_expires_at_ms: now + 30_000,
        drain_requested: false,
        risk_quota: NodeRiskQuota::default(),
        assigned_leases: vec![StrategyAssignmentLease {
            instance_id: "inst-okx-btc-funding".to_string(),
            strategy_name: "OKX BTC Funding".to_string(),
            archetype_key: "derivatives_funding_lifecycle".to_string(),
            stage_key: "production_live".to_string(),
            assigned_node_id: Some("worker-hk-02".to_string()),
            pinned_node_id: None,
            placement_policy: PlacementPolicy::LatencyAffinity,
            primary_venue_affinity: ExchangeId::Okx,
            lease_epoch: 1,
            lease_expires_at_ms: now + 30_000,
            symbols: vec!["BTC/USDT".to_string()],
            account_ids: vec!["okx-uta-01".to_string()],
            allowed_exchanges: vec![ExchangeId::Okx],
            primary_exchange: None,
            target_exchanges: vec![],
            depth_tier_key: "l2_top5".to_string(),
            min_net_spread_bps: dec!(2.0),
            order_notional_usd: dec!(1000),
            enabled: true,
        }],
        pending_sim_scenarios: vec![],
        runtime_config: None,
    };
    apply_control_plane_sync(&node, &sync);

    // Seed lucrative FundingRate on Binance BTC/USDT (12 bps) AND OKX BTC/USDT (8 bps)
    for (ex, rate) in [
        (ExchangeId::Binance, dec!(0.0012)),
        (ExchangeId::Okx, dec!(0.0008)),
    ] {
        node.store.update_book(make_book(
            ex,
            "BTC/USDT",
            InstrumentType::Spot,
            vec![(dec!(94990), dec!(5))],
            vec![(dec!(95000), dec!(5))],
            now,
        ));
        node.store.update_book(make_book(
            ex,
            "BTC/USDT",
            InstrumentType::Perp,
            vec![(dec!(95160), dec!(5))],
            vec![(dec!(95180), dec!(5))],
            now,
        ));
        node.store.update_funding(FundingRateTick {
            exchange: ex,
            symbol: "BTC/USDT".to_string(),
            funding_rate: rate,
            mark_price: dec!(95160),
            index_price: dec!(95000),
            next_funding_time_ms: now + 3_600_000,
            timestamp_ms: now,
            source: FeedSource::Simulated,
        });
    }

    node.evaluate_dirty_batch(&["BTC/USDT".to_string()]).await;
    assert_eq!(node.fills_total(), 1);
    assert!(node
        .position_mgr
        .has_open_position(ExchangeId::Okx, "BTC/USDT"));
    assert!(
        !node
            .position_mgr
            .has_open_position(ExchangeId::Binance, "BTC/USDT"),
        "Worker leased exclusively for OKX BTC/USDT must never execute Binance BTC/USDT"
    );
}

#[tokio::test]
async fn test_hotcoin_worker_ws_tuple_funding_and_stale_book_rejection() {
    use std::sync::atomic::AtomicU64;

    use cex_arbitrage_worker::market::hotcoin::{parse_hotcoin_ws_frame, ParsedHotcoinWsFrame};

    let known = vec!["BTC/USDT".to_string()];
    let seq = AtomicU64::new(1);
    let raw_fund =
        r#"{"data":[["btcusdt","71150.20","71145.10","0.000125","0.000100",14400000,"0.000125"]]}"#;
    match parse_hotcoin_ws_frame(raw_fund, &known, InstrumentType::Perp, &seq) {
        Some(ParsedHotcoinWsFrame::Funding(items)) => {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].symbol, "BTC/USDT");
            assert_eq!(items[0].funding_rate, dec!(0.000125));
            assert_eq!(items[0].mark_price, Some(dec!(71150.20)));
        }
        other => panic!("Expected Hotcoin tuple Funding frame, got {:?}", other),
    }

    // 验证盘口过期 (>12s) 时执行节点绝不产生虚假跨所套利信号
    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    let now = Utc::now().timestamp_millis();
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95000), dec!(5))],
        vec![(dec!(95010), dec!(5))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Hotcoin,
        "BTC/USDT",
        InstrumentType::Spot,
        vec![(dec!(95500), dec!(5))],
        vec![(dec!(95520), dec!(5))],
        now - 20_000,
    ));
    node.evaluate_dirty_batch(&["BTC/USDT".to_string()]).await;
    assert_eq!(node.opportunities_total(), 0);
}

#[test]
fn test_zero_copy_bbo_monotonic_merge_and_direct_shard_routing() {
    use std::collections::HashMap;

    use cex_arbitrage_worker::market::binance::{
        build_binance_symbol_lookup, ingest_binance_combined_frame,
    };
    use cex_arbitrage_worker::market::bybit::{
        build_bybit_symbol_lookup, ingest_bybit_ws_frame, BybitIngestContext, LocalBybitBook,
    };
    use cex_arbitrage_worker::market::okx::{build_okx_inst_lookup, ingest_okx_ws_frame};

    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    let now = Utc::now().timestamp_millis();
    let syms = vec!["BTC/USDT".to_string()];

    // 1. Binance 0ms @bookTicker arrives first with newer updateId=505
    let bn_map = build_binance_symbol_lookup(&syms, InstrumentType::Spot);
    let bt_raw = r#"{"stream":"btcusdt@bookTicker","data":{"u":505,"s":"BTCUSDT","b":"95020.00","B":"1.80","a":"95025.00","A":"2.10"}}"#;
    assert!(ingest_binance_combined_frame(
        bt_raw,
        InstrumentType::Spot,
        &bn_map,
        &node.store,
        now,
    ));

    // Delayed 100ms @depth5 snapshot arrives later with older lastUpdateId=502:
    // Top-of-book MUST stay at 95020 / 95025 (seq=505) while L2..L3 deeper levels are backfilled!
    let stale_depth_raw = r#"{"stream":"btcusdt@depth5@100ms","data":{"lastUpdateId":502,"bids":[["95000.00","1.0"],["94990.00","3.5"]],"asks":[["95010.00","1.0"],["95035.00","4.0"]]}}"#;
    assert!(ingest_binance_combined_frame(
        stale_depth_raw,
        InstrumentType::Spot,
        &bn_map,
        &node.store,
        now + 5,
    ));

    let bn_book = node
        .store
        .get_book(ExchangeId::Binance, "BTC/USDT", InstrumentType::Spot)
        .expect("Binance book should exist");
    assert_eq!(bn_book.sequence, 505);
    assert_eq!(bn_book.best_bid().unwrap().price, dec!(95020.00));
    assert_eq!(bn_book.best_ask().unwrap().price, dec!(95025.00));
    assert_eq!(bn_book.bids.len(), 3);
    assert_eq!(bn_book.asks.len(), 2);

    // 2. OKX 10ms bbo-tbt Perp SWAP frame converts contract face value (BTC ctVal=0.01) zero-copy
    let okx_map = build_okx_inst_lookup(&[], &syms);
    let okx_bbo = r#"{"arg":{"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"},"data":[{"asks":[["95030.5","120","0","4"]],"bids":[["95028.0","150","0","6"]],"ts":"1752974767759","seqId":8810}]}"#;
    assert!(ingest_okx_ws_frame(okx_bbo, &okx_map, &node.store, now));
    let okx_perp = node
        .store
        .get_book(ExchangeId::Okx, "BTC/USDT", InstrumentType::Perp)
        .expect("OKX Perp BBO book should exist");
    assert_eq!(okx_perp.best_bid().unwrap().price, dec!(95028.0));
    assert_eq!(okx_perp.best_bid().unwrap().quantity, dec!(1.50));

    // 3. Bybit 10ms orderbook.1 L1 snapshot
    let byb_map = build_bybit_symbol_lookup(&syms, InstrumentType::Spot);
    let mut byb_books: HashMap<String, LocalBybitBook> = HashMap::new();
    let byb_ctx = BybitIngestContext {
        instrument: InstrumentType::Spot,
        symbol_map: &byb_map,
        store: &node.store,
        now_ms: now,
    };
    let byb_l1 = r#"{"topic":"orderbook.1.BTCUSDT","type":"snapshot","ts":1752974767759,"data":{"s":"BTCUSDT","b":[["95021.0","0.95"]],"a":[["95024.0","1.15"]],"u":19,"seq":9901}}"#;
    assert!(ingest_bybit_ws_frame(byb_l1, &byb_ctx, &mut byb_books));
    let byb_book = node
        .store
        .get_book(ExchangeId::Bybit, "BTC/USDT", InstrumentType::Spot)
        .expect("Bybit L1 book should exist");
    assert_eq!(byb_book.best_bid().unwrap().price, dec!(95021.0));
    assert_eq!(byb_book.sequence, 9901);

    // Direct-to-shard router dispatched ticks straight into mailbox without any broadcast loop!
    assert_eq!(node.processed_ticks_total(), 3);
    let shard_id = node.cluster.symbol_index.shard_for("BTC/USDT");
    let drained = node.cluster.mailboxes()[shard_id].try_drain_batch(8);
    assert_eq!(drained, vec!["BTC/USDT".to_string()]);
}

#[test]
fn test_ws_symbol_sharding_fast_lane_and_chunk_cap() {
    use cex_arbitrage_worker::market::{partition_ws_symbol_shards, MAX_SYMBOLS_PER_WS_SHARD};

    let mut symbols = vec![
        "BTC/USDT".to_string(),
        "ETH/USDT".to_string(),
        "SOL/USDT".to_string(),
    ];
    for idx in 0..55 {
        symbols.push(format!("ALT{}/USDT", idx));
    }

    let shards = partition_ws_symbol_shards(&symbols);
    assert_eq!(shards.len(), 3);
    assert_eq!(
        shards[0],
        vec!["BTC/USDT", "ETH/USDT", "SOL/USDT"],
        "Core high-liquidity pairs must be isolated on dedicated fast-lane shard 0"
    );
    assert_eq!(shards[1].len(), MAX_SYMBOLS_PER_WS_SHARD);
    assert_eq!(shards[2].len(), 15);
}

#[test]
fn test_non_vip_ws_trade_frames_and_http_prewarm_targets() {
    use cex_arbitrage_worker::config::FeedMode;
    use cex_arbitrage_worker::execution::live::sign_binance_query;
    use cex_arbitrage_worker::execution::ws_trade::{
        build_binance_ws_order_frame, build_bybit_ws_auth_frame, build_bybit_ws_order_frame,
        build_okx_ws_login_frame, build_okx_ws_order_frame,
    };
    use cex_arbitrage_worker::types::{OrderRequest, OrderType, Side};

    let req_spot = OrderRequest {
        client_order_id: "arb-test-0001".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT".to_string(),
        instrument: InstrumentType::Spot,
        side: Side::Buy,
        order_type: OrderType::Market,
        quantity: dec!(0.05),
        limit_price: Some(dec!(95000)),
        is_rollback: false,
    };

    let bn_frame =
        build_binance_ws_order_frame("req-bn-1", &req_spot, "bn_key", "bn_sec", 1752974767000);
    assert_eq!(bn_frame["method"], "order.place");
    let expected_sorted = "apiKey=bn_key&newClientOrderId=arb-test-0001&newOrderRespType=RESULT&quantity=0.05&recvWindow=5000&side=BUY&symbol=BTCUSDT&timestamp=1752974767000&type=MARKET";
    assert_eq!(
        bn_frame["params"]["signature"].as_str().unwrap(),
        sign_binance_query("bn_sec", expected_sorted)
    );

    let okx_login = build_okx_ws_login_frame("okx_k", "okx_s", "okx_p", 1752974767);
    assert_eq!(okx_login["op"], "login");
    let mut req_okx_perp = req_spot.clone();
    req_okx_perp.exchange = ExchangeId::Okx;
    req_okx_perp.instrument = InstrumentType::Perp;
    let okx_perp_frame = build_okx_ws_order_frame("req-okx-2", &req_okx_perp);
    assert_eq!(okx_perp_frame["op"], "order");
    // 0.05 BTC / 0.01 BTC ctVal = 5 contracts on BTC-USDT-SWAP
    assert_eq!(okx_perp_frame["args"][0]["sz"], "5");
    assert!(okx_perp_frame["args"][0].get("tgtCcy").is_none());

    let byb_auth = build_bybit_ws_auth_frame("byb_k", "byb_s", 1752974777000);
    assert_eq!(byb_auth["op"], "auth");
    let mut req_byb = req_spot;
    req_byb.exchange = ExchangeId::Bybit;
    let byb_order = build_bybit_ws_order_frame("req-byb-3", &req_byb, 1752974767000);
    assert_eq!(byb_order["op"], "order.create");
    assert_eq!(byb_order["args"][0]["marketUnit"], "baseCoin");

    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.feed_mode = FeedMode::Live;
    let node = WorkerExecutionNode::from_system_config(cfg);
    let prewarm_urls = node.live_executor.active_prewarm_urls();
    assert!(prewarm_urls.iter().any(|u| u.ends_with("/api/v3/ping")));
    assert!(prewarm_urls
        .iter()
        .any(|u| u.ends_with("/api/v5/public/time")));
    assert!(prewarm_urls.iter().any(|u| u.ends_with("/v5/market/time")));
}

#[test]
fn test_expanded_non_vip_algorithms_perp_spatial_maker_taker_zscore_funding_and_stable_bridge() {
    use cex_arbitrage_worker::market::store::MarketStore;
    use cex_arbitrage_worker::node::lease_matches_opportunity;
    use cex_arbitrage_worker::strategy::funding::FundingRateStrategy;
    use cex_arbitrage_worker::strategy::spatial::SpatialArbitrageStrategy;
    use cex_arbitrage_worker::strategy::triangular::{
        discover_cycles_from_symbols, TriangularArbitrageStrategy,
    };
    use cex_arbitrage_worker::types::{
        FeedSource, FundingRateTick, OrderBookSnapshot, PlacementPolicy, PriceLevel,
        StrategyAssignmentLease,
    };

    SpatialArbitrageStrategy::clear_perp_spread_history();
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.strategies.spatial.min_net_spread_bps = dec!(1.8);
    cfg.strategies.spatial.target_notional_usd = dec!(500);
    cfg.strategies.spatial.symbols = vec!["ARB/USDT".to_string()];
    let store = MarketStore::new();
    let now = 1_752_975_000_000i64;

    let mk_book = |ex, sym: &str, inst, bid, ask| OrderBookSnapshot {
        exchange: ex,
        symbol: sym.to_string(),
        instrument: inst,
        bids: vec![PriceLevel::new(bid, dec!(5000))],
        asks: vec![PriceLevel::new(ask, dec!(5000))],
        timestamp_ms: now,
        sequence: 1,
        source: FeedSource::Simulated,
    };

    // 1. Sub-Spot-Taker spread (~16 bps): Spot Taker-Taker (10+20=30 bps fees) CANNOT profit,
    //    but Dual-Perp Spatial (5+6=11 bps) AND Lead-Lag Post-Only Maker-Taker (2+5+1.8=8.8 bps) DO!
    store.update_book(mk_book(
        ExchangeId::Binance,
        "ARB/USDT",
        InstrumentType::Perp,
        dec!(1.0015),
        dec!(1.0017),
    ));
    store.update_book(mk_book(
        ExchangeId::Hotcoin,
        "ARB/USDT",
        InstrumentType::Perp,
        dec!(0.9999),
        dec!(1.0001),
    ));

    // Pre-warm rolling spread history around -4 bps so +14 bps spread triggers Z-Score >= 2.2
    let baseline: Vec<rust_decimal::Decimal> = (0..16)
        .map(|i| if i % 2 == 0 { dec!(-5.0) } else { dec!(-3.0) })
        .collect();
    SpatialArbitrageStrategy::seed_perp_spread_history(
        ExchangeId::Hotcoin,
        ExchangeId::Binance,
        "ARB/USDT",
        &baseline,
        now - 60_000,
    );

    let spatial_opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now,
    );
    assert!(
        spatial_opps.iter().any(|o| o
            .route_key
            .starts_with("perp_spatial:ARB/USDT:hotcoin:binance")),
        "Dual-Perp Spatial must capture 14 bps Perp spread where Spot Taker fails"
    );
    assert!(
        spatial_opps.iter().any(|o| o
            .route_key
            .starts_with("maker_taker:ARB/USDT:hotcoin:binance")),
        "Lead-Lag Maker-Taker must capture follower lag hedged on Binance Perp"
    );
    assert!(
        spatial_opps
            .iter()
            .any(|o| o.route_key.starts_with("basis_mr:ARB/USDT:hotcoin:binance")),
        "Perp Basis Z-Score Mean-Reversion must trigger when spread diverges >2.2 sigma from -4 bps mean"
    );

    // Verify 4D lease isolation routes perp_spatial strictly to perp_spatial_taker lease
    let perp_lease = StrategyAssignmentLease {
        instance_id: "obs-perp".to_string(),
        strategy_name: "Perp Spatial".to_string(),
        archetype_key: "perp_spatial_taker".to_string(),
        stage_key: "shadow_paper".to_string(),
        assigned_node_id: Some("w1".to_string()),
        pinned_node_id: None,
        placement_policy: PlacementPolicy::LatencyAffinity,
        primary_venue_affinity: ExchangeId::Binance,
        lease_epoch: 1,
        lease_expires_at_ms: now + 30_000,
        symbols: vec!["ARB/USDT".to_string()],
        account_ids: Vec::new(),
        primary_exchange: None,
        target_exchanges: Vec::new(),
        allowed_exchanges: vec![ExchangeId::Binance, ExchangeId::Hotcoin],
        depth_tier_key: "l2_top5".to_string(),
        min_net_spread_bps: dec!(1.5),
        order_notional_usd: dec!(500),
        enabled: true,
    };
    let perp_opp = spatial_opps
        .iter()
        .find(|o| o.route_key.starts_with("perp_spatial:"))
        .unwrap();
    let maker_opp = spatial_opps
        .iter()
        .find(|o| o.route_key.starts_with("maker_taker:"))
        .unwrap();
    assert!(lease_matches_opportunity(&perp_lease, perp_opp));
    assert!(!lease_matches_opportunity(&perp_lease, maker_opp));

    // 2. Cross-Venue Perp-Perp Funding Differential: Bybit -3.20 bps + Hotcoin +2.40 bps = +5.60 bps/8h (clears 2x round-trip fees)
    store.update_book(mk_book(
        ExchangeId::Bybit,
        "ARB/USDT",
        InstrumentType::Perp,
        dec!(1.0000),
        dec!(1.0002),
    ));
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Bybit,
        symbol: "ARB/USDT".to_string(),
        funding_rate: dec!(-0.000320),
        mark_price: dec!(1.0001),
        index_price: dec!(1.0000),
        next_funding_time_ms: now + 3_600_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hotcoin,
        symbol: "ARB/USDT".to_string(),
        funding_rate: dec!(0.000240),
        mark_price: dec!(1.0000),
        index_price: dec!(1.0000),
        next_funding_time_ms: now + 3_600_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    let mut f_cfg = cfg.strategies.funding.clone();
    f_cfg.symbols = vec!["ARB/USDT".to_string()];
    let f_opps = FundingRateStrategy::evaluate_with_config(&f_cfg, &store, &cfg.exchanges, now);
    let cross_f = f_opps
        .iter()
        .find(|o| o.route_key == "cross_funding:ARB/USDT:bybit:hotcoin")
        .expect("Cross-Perp Funding must detect Bybit (-2.16bps) vs Hotcoin (+1.71bps) spread");
    assert!(cross_f.annualized_yield_pct.unwrap() > dec!(40.0));

    // 3. Zero/Low-Fee Stablecoin Bridge Implied FX: USDT -> USDC -> SOL -> USDT on Binance
    let syms = vec![
        "USDC/USDT".to_string(),
        "SOL/USDC".to_string(),
        "SOL/USDT".to_string(),
    ];
    let cycles = discover_cycles_from_symbols(&syms, &["USDT"]);
    assert_eq!(cycles.len(), 1);
    store.update_book(mk_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        dec!(0.9999),
        dec!(1.0000),
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDC",
        InstrumentType::Spot,
        dec!(149.40),
        dec!(149.50),
    ));
    store.update_book(mk_book(
        ExchangeId::Binance,
        "SOL/USDT",
        InstrumentType::Spot,
        dec!(150.00),
        dec!(150.10),
    ));
    let mut tri_cfg = cfg.strategies.triangular.clone();
    tri_cfg.cycles = cycles;
    tri_cfg.min_net_profit_bps = dec!(2.0);
    let tri_opps =
        TriangularArbitrageStrategy::evaluate_with_config(&tri_cfg, &store, &cfg.exchanges, now);
    assert!(
        tri_opps
            .iter()
            .any(|o| o.route_key.starts_with("stable_bridge:binance:")),
        "Stablecoin Bridge FX must detect SOL/USDC vs SOL/USDT lag using 1 bps USDC/USDT leg fee"
    );
    SpatialArbitrageStrategy::clear_perp_spread_history();
}

#[test]
fn test_worker_astralx_usdt_filter_and_zero_hop_multi_algo_decay_probe() {
    use cex_arbitrage_worker::agent::outbox::{
        measure_opportunity_current_net_bps, AlphaDecaySample, ResilientOutbox,
    };
    use cex_arbitrage_worker::catalog::InstrumentCatalog;
    use cex_arbitrage_worker::market::store::MarketStore;
    use cex_arbitrage_worker::types::{ArbitrageOpportunity, PlannedLeg, Side, StrategyKind};
    use uuid::Uuid;

    // 1. AstralX catalog skips cross/stablecoin pairs while keeping all /USDT pairs
    let cat = InstrumentCatalog::new();
    let pairs = vec![
        "BTC/USDT".to_string(),
        "BCH/USDT".to_string(),
        "SOL/BTC".to_string(),
        "SOL/USDC".to_string(),
        "SOL/FDUSD".to_string(),
        "XRP/BTC".to_string(),
    ];
    assert_eq!(
        cat.filter_listed_symbols(ExchangeId::Astralx, &pairs, InstrumentType::Spot),
        vec!["BTC/USDT".to_string(), "BCH/USDT".to_string()]
    );
    assert_eq!(
        cat.filter_listed_symbols(ExchangeId::Astralx, &pairs, InstrumentType::Perp),
        vec!["BTC/USDT".to_string(), "BCH/USDT".to_string()]
    );

    // 2. Worker zero-hop decay evaluator handles Maker-Taker, Basis-MR, and 3-leg Stablecoin Bridge
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();
    store.update_book(make_book(
        ExchangeId::Hotcoin,
        "BNB/USDT",
        InstrumentType::Perp,
        vec![(dec!(600.00), dec!(10.0))],
        vec![(dec!(600.12), dec!(10.0))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Binance,
        "BNB/USDT",
        InstrumentType::Perp,
        vec![(dec!(600.90), dec!(10.0))],
        vec![(dec!(601.00), dec!(10.0))],
        now,
    ));
    let maker_taker_opp = ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        route_key: "maker_taker:BNB/USDT:hotcoin:binance".to_string(),
        summary: "BNB Maker-Taker".to_string(),
        gross_edge_bps: dec!(15.0),
        estimated_fees_bps: dec!(8.8),
        net_edge_bps: dec!(6.2),
        notional_usd: dec!(1200),
        expected_profit_usd: dec!(0.74),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Hotcoin,
                symbol: "BNB/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(600.00),
                quantity: dec!(2.0),
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "BNB/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(600.90),
                quantity: dec!(2.0),
            },
        ],
        detected_at_ms: now,
    };
    let mt_net = measure_opportunity_current_net_bps(&store, &maker_taker_opp).unwrap();
    assert_eq!(mt_net.round_dp(2), dec!(6.20));

    // Partial count pop preserves in-flight decay samples
    let outbox = ResilientOutbox::new(32);
    outbox.enqueue_decay_sample(AlphaDecaySample {
        opportunity_id: maker_taker_opp.id,
        symbol: "BNB/USDT".to_string(),
        route_key: maker_taker_opp.route_key.clone(),
        initial_net_edge_bps: dec!(6.20),
        edge_after_50ms_bps: dec!(6.20),
        edge_after_150ms_bps: dec!(5.90),
        survived_50ms: true,
        timestamp_ms: now,
    });
    outbox.enqueue_decay_sample(AlphaDecaySample {
        opportunity_id: Uuid::new_v4(),
        symbol: "SOL/USDT".to_string(),
        route_key: "perp_spatial:SOL/USDT:okx:bybit".to_string(),
        initial_net_edge_bps: dec!(7.10),
        edge_after_50ms_bps: dec!(6.80),
        edge_after_150ms_bps: dec!(6.40),
        survived_50ms: true,
        timestamp_ms: now,
    });
    outbox.clear_flushed_counts(0, 0, 1);
    assert_eq!(outbox.pending_decay_samples().len(), 1);
    assert_eq!(outbox.pending_decay_samples()[0].symbol, "SOL/USDT");
}

#[test]
fn test_worker_quant_strategies_and_snappy_parquet_feature_alignment() {
    use cex_arbitrage_worker::market::store::MarketStore;
    use cex_arbitrage_worker::quant::feature_store::QuantFeatureCollector;
    use cex_arbitrage_worker::quant::parquet_writer::inspect_parquet_file_rows;
    use cex_arbitrage_worker::quant::strategy::QuantAlphaEngine;
    use uuid::Uuid;

    let tmp_dir = std::env::temp_dir().join(format!("worker_pq_{}", Uuid::new_v4()));
    let collector = QuantFeatureCollector::new_with_options(tmp_dir.clone(), true, 7, 2, 15_000);
    let quant = QuantAlphaEngine::new_with_horizons(15_000, 15_000);
    let store = MarketStore::new();
    let cfg = SystemConfig::default();
    let syms = vec!["SOL/USDT".to_string(), "ETH/USDT".to_string()];
    let t0 = Utc::now().timestamp_millis() - 60_000;

    // Step 0..3 normal baseline, Step 4 sharp oversold dip on SOL with thick L2 bid wall -> triggers quant_obi reversal!
    let mut obi_triggered = false;
    for step in 0..5 {
        let ts = t0 + (step as i64) * 15_500;
        let sol_px = if step < 4 { dec!(150.00) } else { dec!(149.10) };
        let (bid_q, ask_q) = if step < 4 {
            (dec!(100), dec!(100))
        } else {
            (dec!(950), dec!(120))
        };
        store.update_book(make_book(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(sol_px - dec!(0.02), bid_q)],
            vec![(sol_px + dec!(0.02), ask_q)],
            ts,
        ));
        store.update_book(make_book(
            ExchangeId::Binance,
            "ETH/USDT",
            InstrumentType::Perp,
            vec![(dec!(3400.0), dec!(50))],
            vec![(dec!(3400.4), dec!(50))],
            ts,
        ));
        if let Some((snaps, sigs)) = quant.poll_cycle(&syms, &store, &cfg.exchanges, ts) {
            collector.ingest_snapshots(&snaps, ts);
            if sigs
                .iter()
                .any(|o| o.route_key.starts_with("quant_obi:SOL/USDT:"))
            {
                obi_triggered = true;
            }
        }
    }
    assert!(
        obi_triggered,
        "OBI + Z-Score oversold reversal must trigger on sharp dip with bid absorption"
    );

    let _ = collector.force_flush(t0 + 80_000);
    let st = collector.status_snapshot(2, Vec::new());
    assert!(st.matured_rows_flushed_total >= 4);
    assert_eq!(st.parquet_files_count, 1);
    let (rows, rgs) = inspect_parquet_file_rows(&tmp_dir.join(&st.files[0].file_name)).unwrap();
    assert_eq!(rows, st.matured_rows_flushed_total);
    assert!(
        rgs >= 2,
        "Multiple incremental flushes must append RowGroups cleanly"
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_asymmetric_book_staleness_and_toxic_anchor_jump_shield() {
    use cex_arbitrage_worker::market::store::{BboUpdate, MarketStore};
    use cex_arbitrage_worker::strategy::spatial::SpatialArbitrageStrategy;
    use cex_arbitrage_worker::types::Side;

    let store = MarketStore::new();
    let cfg = SystemConfig::paper_sandbox_default();
    let now = 1_760_000_000_000i64;

    // 1. LiveWs asymmetric clock: Tier-2 Hotcoin resting book at 2,800ms (with fresh WS heartbeat) is valid,
    //    whereas Tier-1 Binance BTC/USDT book stalled for 700ms (>450ms) MUST be rejected as ghost liquidity!
    let mut hc_live = make_book(
        ExchangeId::Hotcoin,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(94950), dec!(5))],
        vec![(dec!(94960), dec!(5))],
        now - 2_800,
    );
    hc_live.source = FeedSource::LiveWs;
    store.update_book(hc_live);
    store.record_ws_heartbeat(ExchangeId::Hotcoin, InstrumentType::Perp, now - 200);

    let mut bn_stale = make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(95200), dec!(5))],
        vec![(dec!(95210), dec!(5))],
        now - 700,
    );
    bn_stale.source = FeedSource::LiveWs;
    store.update_book(bn_stale);

    let stale_opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now,
    );
    assert!(
        stale_opps.is_empty(),
        "Stalled 700ms Binance BTC/USDT LiveWs book must never trigger ghost arbitrage"
    );

    // Refresh Binance to now -> signal appears; then inject -10 bps waterfall drop in 120ms -> toxic shield blocks!
    store.update_bbo(BboUpdate {
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT",
        instrument: InstrumentType::Perp,
        best_bid: PriceLevel::new(dec!(95200), dec!(8)),
        best_ask: PriceLevel::new(dec!(95210), dec!(8)),
        timestamp_ms: now,
        sequence: 10,
    });
    let clean_opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now + 20,
    );
    assert!(!clean_opps.is_empty());

    // 120ms later Binance dumps -10.5 bps (95205 -> 95105) with heavy ask pressure
    store.update_bbo(BboUpdate {
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT",
        instrument: InstrumentType::Perp,
        best_bid: PriceLevel::new(dec!(95100), dec!(1)),
        best_ask: PriceLevel::new(dec!(95110), dec!(12)),
        timestamp_ms: now + 120,
        sequence: 11,
    });
    assert!(store
        .detect_adverse_toxic_jump(ExchangeId::Binance, "BTC/USDT", Side::Sell, now + 130)
        .is_some());
    let blocked_opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now + 130,
    );
    assert!(
        blocked_opps
            .iter()
            .all(|o| !o.route_key.contains(":hotcoin:binance")),
        "Toxic waterfall on Binance must block buying follower & selling Binance"
    );
}

#[tokio::test]
async fn test_maker_first_post_only_cancel_on_anchor_move_and_partial_fill_hedge() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use async_trait::async_trait;
    use cex_arbitrage_worker::execution::coordinator::ExecutionCoordinator;
    use cex_arbitrage_worker::execution::ws_trade::{
        build_binance_ws_order_frame, build_bybit_ws_order_frame, build_okx_ws_order_frame,
    };
    use cex_arbitrage_worker::execution::ExchangeExecutor;
    use cex_arbitrage_worker::market::store::MarketStore;
    use cex_arbitrage_worker::risk::RiskEngine;
    use cex_arbitrage_worker::strategy::spatial::SpatialArbitrageStrategy;
    use cex_arbitrage_worker::types::{
        ArbitrageOpportunity, ExecutionStatus, LegExecutionResult, MakerOrderProgress,
        OrderRequest, OrderType, PlannedLeg, Side, StrategyKind,
    };
    use uuid::Uuid;

    // 1. Verify WS Post-Only & IOC frame encoding across Binance, OKX, Bybit
    let po_perp = OrderRequest {
        client_order_id: "mkr-001".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "ARB/USDT".to_string(),
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        order_type: OrderType::PostOnly,
        quantity: dec!(200),
        limit_price: Some(dec!(1.0000)),
        is_rollback: false,
    };
    let bn_gtx = build_binance_ws_order_frame("r1", &po_perp, "k", "s", 1760000000000);
    assert_eq!(bn_gtx["params"]["type"], "LIMIT");
    assert_eq!(bn_gtx["params"]["timeInForce"], "GTX");

    let mut okx_po = po_perp.clone();
    okx_po.exchange = ExchangeId::Okx;
    let okx_f = build_okx_ws_order_frame("r2", &okx_po);
    assert_eq!(okx_f["args"][0]["ordType"], "post_only");

    let mut byb_po = po_perp.clone();
    byb_po.exchange = ExchangeId::Bybit;
    let byb_f = build_bybit_ws_order_frame("r3", &byb_po, 1760000000000);
    assert_eq!(byb_f["args"][0]["orderType"], "Limit");
    assert_eq!(byb_f["args"][0]["timeInForce"], "PostOnly");

    // 2. Verify bidirectional Sell Post-Only Maker -> Buy Anchor Perp detection
    let mut cfg = SystemConfig::paper_sandbox_default();
    cfg.strategies.spatial.symbols = vec!["ARB/USDT".to_string()];
    cfg.strategies.spatial.min_net_spread_bps = dec!(1.8);
    let store = MarketStore::new();
    let now = Utc::now().timestamp_millis();
    store.update_book(make_book(
        ExchangeId::Binance,
        "ARB/USDT",
        InstrumentType::Perp,
        vec![(dec!(0.9982), dec!(5000))],
        vec![(dec!(0.9984), dec!(5000))],
        now,
    ));
    store.update_book(make_book(
        ExchangeId::Hotcoin,
        "ARB/USDT",
        InstrumentType::Perp,
        vec![(dec!(0.9999), dec!(5000))],
        vec![(dec!(1.0001), dec!(5000))],
        now,
    ));
    let opps = SpatialArbitrageStrategy::evaluate_with_config(
        &cfg.strategies.spatial,
        &store,
        &cfg.exchanges,
        None,
        now,
    );
    assert!(
        opps.iter()
            .any(|o| o.route_key == "maker_taker:ARB/USDT:sell-hotcoin:buy-binance"),
        "Overpriced lagging follower ask must generate Sell Post-Only Maker -> Buy Anchor Perp signal"
    );

    // 3. Mock resting executor: Scenario A (anchor crashes before fill -> cancels cleanly with 0 hedge & 0 fee);
    //    Scenario B (partial fill 40 ARB before cancel -> hedges exact 40 ARB on Binance!)
    struct RestingMakerMock {
        partial_fill_on_cancel: Decimal,
        cancel_calls: AtomicUsize,
        hedge_calls: AtomicUsize,
        last_hedge_qty: parking_lot::Mutex<Decimal>,
    }

    #[async_trait]
    impl ExchangeExecutor for RestingMakerMock {
        async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
            if leg_index == 0 {
                assert_eq!(req.order_type, OrderType::PostOnly);
                return LegExecutionResult {
                    leg_index: 0,
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty: Decimal::ZERO,
                    avg_fill_price: req.limit_price.unwrap_or(dec!(1)),
                    fee_usd: Decimal::ZERO,
                    success: true,
                    is_rollback: false,
                    exchange_order_id: Some("rest-ord-1".to_string()),
                    error: None,
                    latency_us: 120,
                };
            }
            self.hedge_calls.fetch_add(1, Ordering::SeqCst);
            *self.last_hedge_qty.lock() = req.quantity;
            LegExecutionResult {
                leg_index: 1,
                exchange: req.exchange,
                symbol: req.symbol,
                instrument: req.instrument,
                side: req.side,
                requested_qty: req.quantity,
                filled_qty: req.quantity,
                avg_fill_price: dec!(1.0016),
                fee_usd: dec!(0.02),
                success: true,
                is_rollback: false,
                exchange_order_id: Some("bn-hedge-1".to_string()),
                error: None,
                latency_us: 90,
            }
        }

        async fn cancel_maker_order(
            &self,
            req: &OrderRequest,
            exchange_order_id: &str,
        ) -> Option<MakerOrderProgress> {
            self.cancel_calls.fetch_add(1, Ordering::SeqCst);
            Some(MakerOrderProgress {
                exchange_order_id: exchange_order_id.to_string(),
                filled_qty: self.partial_fill_on_cancel,
                avg_fill_price: req.limit_price.unwrap_or(dec!(1.0)),
                is_terminal: true,
            })
        }
    }

    let opp = ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        route_key: "maker_taker:ARB/USDT:hotcoin:binance".to_string(),
        summary: "Test Maker-First".to_string(),
        gross_edge_bps: dec!(16.0),
        estimated_fees_bps: dec!(8.8),
        net_edge_bps: dec!(7.2),
        notional_usd: dec!(100),
        expected_profit_usd: dec!(0.072),
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: ExchangeId::Hotcoin,
                symbol: "ARB/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: dec!(1.0000),
                quantity: dec!(100),
            },
            PlannedLeg {
                leg_index: 1,
                exchange: ExchangeId::Binance,
                symbol: "ARB/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: dec!(1.0016),
                quantity: dec!(100),
            },
        ],
        detected_at_ms: now,
    };

    // Anchor already moved down to 0.9990 -> immediate cancel, 0 fill, 0 hedge!
    store.update_book(make_book(
        ExchangeId::Binance,
        "ARB/USDT",
        InstrumentType::Perp,
        vec![(dec!(0.9990), dec!(5000))],
        vec![(dec!(0.9992), dec!(5000))],
        now + 5,
    ));
    let mock_zero = Arc::new(RestingMakerMock {
        partial_fill_on_cancel: Decimal::ZERO,
        cancel_calls: AtomicUsize::new(0),
        hedge_calls: AtomicUsize::new(0),
        last_hedge_qty: parking_lot::Mutex::new(Decimal::ZERO),
    });
    let risk = RiskEngine::new(cfg.risk.clone(), cfg.execution_mode);
    let coord_zero = ExecutionCoordinator::new(
        mock_zero.clone(),
        risk.clone(),
        store.clone(),
        cfg.exchanges.clone(),
    );
    let rep_zero = coord_zero.execute_opportunity(&opp).await;
    assert_eq!(rep_zero.status, ExecutionStatus::RejectedByRisk);
    assert_eq!(mock_zero.cancel_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mock_zero.hedge_calls.load(Ordering::SeqCst), 0);
    assert_eq!(rep_zero.total_fees_usd, Decimal::ZERO);

    // Partial fill (40 ARB) discovered upon cancel -> hedges EXACT 40 ARB on Binance!
    let mock_partial = Arc::new(RestingMakerMock {
        partial_fill_on_cancel: dec!(40),
        cancel_calls: AtomicUsize::new(0),
        hedge_calls: AtomicUsize::new(0),
        last_hedge_qty: parking_lot::Mutex::new(Decimal::ZERO),
    });
    let coord_partial =
        ExecutionCoordinator::new(mock_partial.clone(), risk, store, cfg.exchanges.clone());
    let rep_partial = coord_partial.execute_opportunity(&opp).await;
    assert_eq!(rep_partial.status, ExecutionStatus::Filled);
    assert_eq!(mock_partial.cancel_calls.load(Ordering::SeqCst), 1);
    assert_eq!(mock_partial.hedge_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*mock_partial.last_hedge_qty.lock(), dec!(40));
}

#[tokio::test]
async fn test_dynamic_1h_cross_perp_funding_basis_mr_exit_and_wallet_gate() {
    use std::sync::Arc;

    use cex_arbitrage_worker::strategy::funding::FundingRateStrategy;
    use cex_arbitrage_worker::types::{AssetWalletStatus, FundingRateTick};

    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    let now = Utc::now().timestamp_millis();

    // 1. Dynamic 1h funding on Binance (+4 bps/1h = 96 bps/day = 350.4% APR) vs 8h Bybit (+1 bps/8h = 3 bps/day = 10.95% APR)
    node.store
        .set_funding_interval_hours(ExchangeId::Binance, "SOL/USDT", 1);
    node.store
        .set_funding_interval_hours(ExchangeId::Bybit, "SOL/USDT", 8);
    for ex in [ExchangeId::Binance, ExchangeId::Bybit] {
        node.store.update_book(make_book(
            ex,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(dec!(150.00), dec!(100))],
            vec![(dec!(150.03), dec!(100))],
            now,
        ));
    }
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(0.0004),
        mark_price: dec!(150.01),
        index_price: dec!(150.00),
        next_funding_time_ms: now + 1_800_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Bybit,
        symbol: "SOL/USDT".to_string(),
        funding_rate: dec!(0.0001),
        mark_price: dec!(150.01),
        index_price: dec!(150.00),
        next_funding_time_ms: now + 14_400_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });

    let cfg = node.config_mgr.get();
    let f_opps = FundingRateStrategy::evaluate_for_symbols(
        &cfg.strategies.funding,
        &["SOL/USDT".to_string()],
        &node.store,
        &cfg.exchanges,
        now,
    );
    let cross_1h = f_opps
        .iter()
        .find(|o| o.route_key == "cross_funding:SOL/USDT:bybit:binance")
        .expect("1h Binance vs 8h Bybit cross-perp carry must trigger");
    assert!(
        cross_1h.annualized_yield_pct.unwrap() > dec!(300.0),
        "1h 4bps vs 8h 1bps must yield >300% APR, got {:?}",
        cross_1h.annualized_yield_pct
    );

    // Execute Cross-Perp entry -> recorded in PositionManager -> simulate -25% crash triggering Long-Leg <15% Liq Shield!
    let rep = node.coordinator.execute_opportunity(cross_1h).await;
    node.position_mgr
        .record_hedged_opportunity_entry(cross_1h, &rep, &node.store);
    assert_eq!(node.position_mgr.open_count(), 1);

    for ex in [ExchangeId::Binance, ExchangeId::Bybit] {
        node.store.update_book(make_book(
            ex,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(dec!(112.00), dec!(100))],
            vec![(dec!(112.05), dec!(100))],
            now + 5_000,
        ));
    }
    let to_close = node.position_mgr.mark_to_market(&node.store, dec!(5.0));
    assert_eq!(
        to_close.len(),
        1,
        "Long Perp leg approaching liquidation (<15% dist) must trigger dual-leg protective exit"
    );
    let closed = node
        .position_mgr
        .close_position(
            to_close[0],
            Arc::new(node.paper_executor.clone()),
            "Long Perp Margin Shield",
        )
        .await
        .unwrap();
    assert_eq!(
        closed.status,
        cex_arbitrage_worker::positions::PositionStatus::Closed
    );

    // 2. Verify RiskEngine wallet gate blocks Spot spatial arb when Hotcoin ARB wallet is suspended
    node.catalog.apply_wallet_overrides(&[AssetWalletStatus {
        exchange: ExchangeId::Hotcoin,
        asset: "ARB".to_string(),
        deposit_enabled: false,
        withdraw_enabled: false,
        open_chains: Vec::new(),
    }]);
    node.store.update_book(make_book(
        ExchangeId::Hotcoin,
        "ARB/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9800), dec!(5000))],
        vec![(dec!(0.9810), dec!(5000))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "ARB/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9900), dec!(5000))],
        vec![(dec!(0.9910), dec!(5000))],
        now,
    ));
    let spot_opps = cex_arbitrage_worker::strategy::spatial::SpatialArbitrageStrategy::evaluate_for_symbols(
        &cfg,
        &["ARB/USDT".to_string()],
        &node.store,
        None,
        now,
    );
    let frozen_spot = spot_opps
        .iter()
        .find(|o| o.route_key == "spatial:ARB/USDT:hotcoin:binance")
        .unwrap();
    assert!(
        node.risk_engine
            .validate_opportunity(frozen_spot, &node.store, &node.portfolio, now)
            .is_err(),
        "RiskEngine wired with InstrumentCatalog must block Spot arbitrage on suspended wallet coin"
    );
}

/// 验证 Worker 数据面 Hyperliquid EIP-712 离线签名、USDC/USDT 汇率折算与 1 小时资金费套利。
#[test]
fn test_worker_hyperliquid_eip712_fx_and_1h_funding() {
    use cex_arbitrage_worker::execution::hyperliquid_signer::{
        format_hl_wire_decimal, HyperliquidEip712Signer, HyperliquidOrderWire,
    };
    use cex_arbitrage_worker::strategy::funding::FundingRateStrategy;
    use cex_arbitrage_worker::strategy::spatial::SpatialArbitrageStrategy;
    use cex_arbitrage_worker::types::FundingRateTick;

    let key = "0x0123456789012345678901234567890123456789012345678901234567890123";
    let signer = HyperliquidEip712Signer::from_private_key_hex(key).unwrap();
    assert_eq!(signer.address_hex().len(), 42);
    assert_eq!(format_hl_wire_decimal(dec!(95124.000)), "95124");
    let wire = HyperliquidOrderWire {
        asset_id: 0,
        is_buy: true,
        limit_px: "95124".to_string(),
        sz: "0.05".to_string(),
        reduce_only: false,
        tif: "Alo",
        cloid_hex: None,
    };
    let signed = signer.sign_order_action(&wire, 1_735_000_000_000, None, true).unwrap();
    assert!(matches!(signed.signature.v, 27 | 28));

    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    let now = Utc::now().timestamp_millis();
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(1.0039), dec!(50_000))],
        vec![(dec!(1.0041), dec!(50_000))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(99_990), dec!(5))],
        vec![(dec!(100_000), dec!(5))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "BTC/USDT",
        InstrumentType::Perp,
        vec![(dec!(100_250), dec!(5))],
        vec![(dec!(100_260), dec!(5))],
        now,
    ));

    let cfg = node.config_mgr.get();
    let opps = SpatialArbitrageStrategy::evaluate_for_symbols(
        &cfg,
        &["BTC/USDT".to_string()],
        &node.store,
        None,
        now,
    );
    assert!(
        !opps.iter().any(|o| o.route_key == "perp_spatial:BTC/USDT:hyperliquid:binance"),
        "USDC/USDT=1.0040 FX normalization must block illusory USDC<USDT spread"
    );

    node.store
        .set_funding_interval_hours(ExchangeId::Hyperliquid, "BTC/USDT", 1);
    node.store
        .set_funding_interval_hours(ExchangeId::Binance, "BTC/USDT", 8);
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Hyperliquid,
        symbol: "BTC/USDT".to_string(),
        funding_rate: dec!(0.00025),
        mark_price: dec!(100_000),
        index_price: dec!(99_950),
        next_funding_time_ms: now + 1_800_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    node.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT".to_string(),
        funding_rate: dec!(0.0001),
        mark_price: dec!(100_255),
        index_price: dec!(100_250),
        next_funding_time_ms: now + 14_400_000,
        timestamp_ms: now,
        source: FeedSource::Simulated,
    });
    let f_opps = FundingRateStrategy::evaluate_for_symbols(
        &cfg.strategies.funding,
        &["BTC/USDT".to_string()],
        &node.store,
        &cfg.exchanges,
        now,
    );
    let hl_carry = f_opps
        .iter()
        .find(|o| o.route_key == "cross_funding:BTC/USDT:binance:hyperliquid")
        .expect("1h Hyperliquid vs 8h Binance funding carry must trigger");
    assert!(hl_carry.annualized_yield_pct.unwrap() > dec!(200));
}

/// 验证 Worker 数据面 Hyperliquid 链上 OI 强平瀑布反转信号触发。
#[test]
fn test_worker_hyperliquid_onchain_liquidation_cascade() {
    use cex_arbitrage_worker::types::OnchainPerpTelemetry;

    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    let cfg = node.config_mgr.get();
    let symbols = vec!["SOL/USDT".to_string()];
    let base_ts = Utc::now().timestamp_millis() - 150_000;
    for step in 0..6 {
        let ts = base_ts + step * 16_000;
        let px = dec!(150.00);
        node.store.update_onchain_telemetry(OnchainPerpTelemetry {
            exchange: ExchangeId::Hyperliquid,
            symbol: "SOL/USDT".to_string(),
            open_interest_base: dec!(680_000),
            day_notional_volume_usd: dec!(850_000_000),
            oracle_price: px,
            mark_price: px,
            oracle_premium_bps: dec!(18.5),
            impact_bid_price: px - dec!(0.02),
            impact_ask_price: px + dec!(0.02),
            hourly_funding_bps: dec!(2.8),
            funding_interval_hours: 1,
            timestamp_ms: ts,
        });
        for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
            node.store.update_book(make_book(
                ex,
                "SOL/USDT",
                InstrumentType::Perp,
                vec![(px - dec!(0.02), dec!(500))],
                vec![(px + dec!(0.02), dec!(500))],
                ts,
            ));
        }
        let _ = node
            .quant_engine
            .poll_cycle(&symbols, &node.store, &cfg.exchanges, ts);
    }

    let flush_ts = base_ts + 6 * 16_000;
    let flush_px = dec!(146.20);
    node.store.update_onchain_telemetry(OnchainPerpTelemetry {
        exchange: ExchangeId::Hyperliquid,
        symbol: "SOL/USDT".to_string(),
        open_interest_base: dec!(650_000),
        day_notional_volume_usd: dec!(910_000_000),
        oracle_price: flush_px,
        mark_price: flush_px,
        oracle_premium_bps: dec!(-12.0),
        impact_bid_price: flush_px - dec!(0.02),
        impact_ask_price: flush_px + dec!(0.02),
        hourly_funding_bps: dec!(-0.5),
        funding_interval_hours: 1,
        timestamp_ms: flush_ts,
    });
    for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
        node.store.update_book(make_book(
            ex,
            "SOL/USDT",
            InstrumentType::Perp,
            vec![(flush_px - dec!(0.02), dec!(900))],
            vec![(flush_px + dec!(0.02), dec!(250))],
            flush_ts,
        ));
    }
    let (_, quant_opps) = node
        .quant_engine
        .poll_cycle(&symbols, &node.store, &cfg.exchanges, flush_ts)
        .expect("16s elapsed poll_cycle must evaluate");
    assert!(
        quant_opps
            .iter()
            .any(|o| o.route_key.starts_with("quant_hl_cascade:SOL/USDT")),
        "Worker QuantAlphaEngine must emit quant_hl_cascade signal after OI cascade flush, got {:?}",
        quant_opps.iter().map(|o| &o.route_key).collect::<Vec<_>>()
    );
}

#[test]
fn test_worker_per_lease_loss_budget_parsing_and_sub_heartbeat_cutoff() {
    use cex_arbitrage_worker::agent::parse_sync_response_and_loss_budgets;

    let raw = serde_json::json!({
        "ok": true,
        "node_id": "worker-tyo-prod-01",
        "status": "online",
        "config_version": 1,
        "node_lease_epoch": 7,
        "lease_expires_at_ms": Utc::now().timestamp_millis() + 10_000,
        "drain_requested": false,
        "assigned_leases": [
            {
                "instance_id": "strat-a-guarded",
                "strategy_name": "Guarded Live Strategy A",
                "archetype_key": "perp_spatial_taker",
                "stage_key": "production_live",
                "assigned_node_id": "worker-tyo-prod-01",
                "pinned_node_id": null,
                "placement_policy": "latency_affinity",
                "primary_venue_affinity": "binance",
                "lease_epoch": 7,
                "lease_expires_at_ms": Utc::now().timestamp_millis() + 10_000,
                "symbols": ["ETH/USDT"],
                "allowed_exchanges": ["binance", "hyperliquid"],
                "depth_tier_key": "l2_top5",
                "min_net_spread_bps": "6.0",
                "order_notional_usd": "50.0",
                "enabled": true,
                "max_loss_usd": "12.00",
                "remaining_loss_budget_usd": "5.00"
            },
            {
                "instance_id": "strat-b-unlimited",
                "strategy_name": "Unlimited Live Strategy B",
                "archetype_key": "perp_spatial_taker",
                "stage_key": "production_live",
                "assigned_node_id": "worker-tyo-prod-01",
                "pinned_node_id": null,
                "placement_policy": "latency_affinity",
                "primary_venue_affinity": "binance",
                "lease_epoch": 7,
                "lease_expires_at_ms": Utc::now().timestamp_millis() + 10_000,
                "symbols": ["BTC/USDT"],
                "allowed_exchanges": ["binance", "okx"],
                "depth_tier_key": "l2_top5",
                "min_net_spread_bps": "6.0",
                "order_notional_usd": "50.0",
                "enabled": true,
                "max_loss_usd": "0",
                "remaining_loss_budget_usd": null
            }
        ],
        "risk_quota": {
            "max_order_notional_usd": "500.0",
            "allocated_exposure_quota_usd": "2000.0",
            "allocated_drawdown_budget_usd": "100.0",
            "global_trading_paused": false,
            "global_kill_switch": false,
            "global_kill_reason": null
        }
    });

    let (sync, budgets) =
        parse_sync_response_and_loss_budgets(raw).expect("parse sync response and budgets");
    assert_eq!(sync.assigned_leases.len(), 2);
    assert_eq!(budgets.get("strat-a-guarded"), Some(&dec!(5.00)));
    assert!(!budgets.contains_key("strat-b-unlimited"));

    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    node.sync_lease_loss_budgets(budgets, true);
    assert!(!node.is_lease_loss_budget_exhausted("strat-a-guarded"));
    assert!(!node.is_lease_loss_budget_exhausted("strat-b-unlimited"));

    // Strategy A loses $3.20 -> remaining $1.80 -> still allowed
    node.record_lease_window_pnl("strat-a-guarded", dec!(-3.20));
    assert!(!node.is_lease_loss_budget_exhausted("strat-a-guarded"));

    // Strategy A loses another $2.00 -> total window loss -$5.20 >= $5.00 budget -> immediately cut off!
    node.record_lease_window_pnl("strat-a-guarded", dec!(-2.00));
    assert!(node.is_lease_loss_budget_exhausted("strat-a-guarded"));
    // Strategy B remains unaffected!
    assert!(!node.is_lease_loss_budget_exhausted("strat-b-unlimited"));

    // Control-plane re-arm sync resets window PnL when outbox is flushed
    let mut rearmed = std::collections::HashMap::new();
    rearmed.insert("strat-a-guarded".to_string(), dec!(12.00));
    node.sync_lease_loss_budgets(rearmed, true);
    assert!(!node.is_lease_loss_budget_exhausted("strat-a-guarded"));
}

#[test]
fn test_live_observation_fixes_hl_order_status_capital_cap_restart_rehydration_and_cex_hl_maker_taker()
{
    use cex_arbitrage_worker::agent::parse_sync_response_metadata;
    use cex_arbitrage_worker::execution::live::parse_hyperliquid_order_status_progress;
    use cex_arbitrage_worker::execution::ws_trade::build_binance_ws_order_frame;
    use cex_arbitrage_worker::strategy::spatial::SpatialArbitrageStrategy;
    use cex_arbitrage_worker::types::{OrderRequest, OrderType, Side};

    let now = Utc::now().timestamp_millis();

    // 1. Hyperliquid `unknownOid` & `resting` MUST return 0 filled_qty (never 100% false fill!)
    let hl_req = OrderRequest {
        client_order_id: "mkr-etc-1".to_string(),
        exchange: ExchangeId::Hyperliquid,
        symbol: "ETC/USDT".to_string(),
        instrument: InstrumentType::Perp,
        side: Side::Sell,
        order_type: OrderType::PostOnly,
        quantity: dec!(5.41),
        limit_price: Some(dec!(4.6132)),
        is_rollback: false,
    };
    let unknown_prog = parse_hyperliquid_order_status_progress(
        &serde_json::json!({ "status": "unknownOid" }),
        &hl_req,
        "633054989185",
        false,
    );
    assert_eq!(unknown_prog.filled_qty, Decimal::ZERO);
    assert!(!unknown_prog.is_terminal);

    let open_prog = parse_hyperliquid_order_status_progress(
        &serde_json::json!({
            "status": "order",
            "order": {
                "status": "open",
                "order": { "origSz": "5.41", "sz": "5.41", "limitPx": "4.6132" }
            }
        }),
        &hl_req,
        "633054989185",
        false,
    );
    assert_eq!(open_prog.filled_qty, Decimal::ZERO);
    assert!(!open_prog.is_terminal);

    let partial_prog = parse_hyperliquid_order_status_progress(
        &serde_json::json!({
            "status": "order",
            "order": {
                "status": "open",
                "order": { "origSz": "5.41", "sz": "2.00", "limitPx": "4.6132" }
            }
        }),
        &hl_req,
        "633054989185",
        true,
    );
    assert_eq!(partial_prog.filled_qty, dec!(3.41));
    assert!(partial_prog.is_terminal);

    // 2. Binance Perp rollback WS frame carries reduceOnly=true
    let rb_req = OrderRequest {
        client_order_id: "rb-bn-1".to_string(),
        exchange: ExchangeId::Binance,
        symbol: "ETC/USDT".to_string(),
        instrument: InstrumentType::Perp,
        side: Side::Sell,
        order_type: OrderType::Market,
        quantity: dec!(5.41),
        limit_price: None,
        is_rollback: true,
    };
    let rb_frame = build_binance_ws_order_frame("req-rb", &rb_req, "k", "s", 1752974767000);
    assert_eq!(rb_frame["params"]["reduceOnly"], serde_json::json!(true));

    // 3. Restart position rehydration + per-strategy allocated_capital_usd ($60) enforcement
    let raw_sync = serde_json::json!({
        "ok": true,
        "node_id": "worker-tyo-prod-01",
        "status": "online",
        "config_version": 4,
        "node_lease_epoch": 2,
        "lease_expires_at_ms": now + 10_000,
        "drain_requested": false,
        "assigned_leases": [{
            "instance_id": "live-tyo-hl-bn-cross-funding",
            "strategy_name": "Live Cross Funding",
            "archetype_key": "cross_perp_funding_arb",
            "stage_key": "production_live",
            "assigned_node_id": "worker-tyo-prod-01",
            "pinned_node_id": null,
            "placement_policy": "latency_affinity",
            "primary_venue_affinity": "binance",
            "lease_epoch": 2,
            "lease_expires_at_ms": now + 10_000,
            "symbols": ["ATOM/USDT", "ADA/USDT", "OP/USDT"],
            "allowed_exchanges": ["binance", "hyperliquid"],
            "depth_tier_key": "l2_top5",
            "min_net_spread_bps": "8.0",
            "order_notional_usd": "25.0",
            "allocated_capital_usd": "60.0",
            "enabled": true
        }],
        "risk_quota": {
            "max_order_notional_usd": "500.0",
            "allocated_exposure_quota_usd": "5000.0",
            "allocated_drawdown_budget_usd": "200.0",
            "global_trading_paused": false,
            "global_kill_switch": false,
            "global_kill_reason": null
        },
        "runtime_config": {
            "execution_mode": "live",
            "feed_mode": "live",
            "spatial_min_net_spread_bps": "5.0",
            "spatial_target_notional_usd": "25.0",
            "spatial_slippage_buffer_bps": "1.0",
            "enable_maker_taker": true,
            "enable_perp_basis": true,
            "funding_min_rate_bps": "1.5",
            "funding_min_apr_pct": "15.0",
            "funding_target_notional_usd": "25.0",
            "triangular_min_net_profit_bps": "3.0",
            "triangular_target_notional_usd": "100.0",
            "dislocation_min_bps": "120.0",
            "dislocation_target_notional_usd": "100.0",
            "binance_spot_taker_bps": "7.5",
            "okx_spot_taker_bps": "8.0",
            "bybit_spot_taker_bps": "10.0",
            "live_perp_positions": [
                ["hyperliquid", "ATOM/USDT", "25.0"],
                ["binance", "ATOM/USDT", "-25.0"],
                ["hyperliquid", "ADA/USDT", "200.0"],
                ["binance", "ADA/USDT", "-200.0"]
            ]
        }
    });
    let (sync, meta) = parse_sync_response_metadata(raw_sync).expect("parse sync metadata");
    let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
    for (sym, px) in [("ATOM/USDT", dec!(1.00)), ("ADA/USDT", dec!(0.125))] {
        for ex in [ExchangeId::Binance, ExchangeId::Hyperliquid] {
            node.store.update_book(make_book(
                ex,
                sym,
                InstrumentType::Perp,
                vec![(px, dec!(1000))],
                vec![(px + dec!(0.0002), dec!(1000))],
                now,
            ));
        }
    }
    node.sync_lease_capital_limits(meta.capital_limits);
    let pos_list = meta.live_perp_positions.expect("live_perp_positions");
    node.portfolio.sync_live_perp_positions(&pos_list);
    node.position_mgr
        .reconcile_from_live_perp_positions(&pos_list, &node.store);
    assert_eq!(
        node.position_mgr.open_count(),
        2,
        "Restarted worker must reconstruct 2 open cross-perp hedged positions"
    );
    let lease = &sync.assigned_leases[0];
    let overflow = node.check_lease_capital_overflow(lease, dec!(25.0));
    assert!(
        overflow.is_some(),
        "Used ~$50 + new $25 = $75 must exceed $60 allocated_capital_usd cap"
    );

    // 4. Tier-1 CEX (Binance) Post-Only Maker -> Hyperliquid IOC Taker hedge is generated
    let mut sys_cfg = SystemConfig::paper_sandbox_default();
    sys_cfg.exchanges.hyperliquid.enabled = true;
    sys_cfg.strategies.spatial.symbols = vec!["LINK/USDT".to_string()];
    sys_cfg.strategies.spatial.min_net_spread_bps = dec!(4.0);
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "LINK/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(50000))],
        vec![(dec!(1.0001), dec!(50000))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(0.9999), dec!(50000))],
        vec![(dec!(1.0001), dec!(50000))],
        now,
    ));
    // Hotcoin has outlier 1.050 USDC/USDT -> must NOT trip depeg shield!
    node.store.update_book(make_book(
        ExchangeId::Hotcoin,
        "USDC/USDT",
        InstrumentType::Spot,
        vec![(dec!(1.049), dec!(10))],
        vec![(dec!(1.051), dec!(10))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Binance,
        "LINK/USDT",
        InstrumentType::Perp,
        vec![(dec!(10.000), dec!(800))],
        vec![(dec!(10.002), dec!(800))],
        now,
    ));
    node.store.update_book(make_book(
        ExchangeId::Hyperliquid,
        "LINK/USDT",
        InstrumentType::Perp,
        vec![(dec!(10.018), dec!(800))],
        vec![(dec!(10.020), dec!(800))],
        now,
    ));
    let opps = SpatialArbitrageStrategy::evaluate_with_config(
        &sys_cfg.strategies.spatial,
        &node.store,
        &sys_cfg.exchanges,
        Some(&node.portfolio),
        now,
    );
    let bn_mkr_hl_tkr = opps
        .iter()
        .find(|o| o.route_key == "maker_taker:LINK/USDT:binance:hyperliquid")
        .expect("Must generate Binance Post-Only Maker -> Hyperliquid Perp Taker hedge");
    assert!(node
        .risk_engine
        .validate_opportunity(bn_mkr_hl_tkr, &node.store, &node.portfolio, now)
        .is_ok());
}
