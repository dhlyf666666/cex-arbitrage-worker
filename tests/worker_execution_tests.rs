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
    let node = WorkerExecutionNode::from_system_config(SystemConfig::default());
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
    let node = WorkerExecutionNode::from_system_config(SystemConfig::default());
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
}
