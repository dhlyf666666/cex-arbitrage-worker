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
