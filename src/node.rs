use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::agent::lease_fencer::LeaseFencer;
use crate::agent::outbox::{spawn_worker_decay_probe, ResilientOutbox};
use crate::catalog::InstrumentCatalog;
use crate::config::SystemConfig;
use crate::execution::coordinator::ExecutionCoordinator;
use crate::execution::live::{CredentialVault, LiveRestExecutor};
use crate::execution::paper::PaperExecutor;
use crate::execution::portfolio::AccountPortfolio;
use crate::execution::DynamicModeExecutor;
use crate::market::simulator::SimulationController;
use crate::market::store::MarketStore;
use crate::oms::OmsAccountingEngine;
use crate::persistence::ConfigManager;
use crate::positions::PositionManager;
use crate::quant::feature_store::QuantFeatureCollector;
use crate::quant::strategy::QuantAlphaEngine;
use crate::quant::FeatureStoreStatusSnapshot;
use crate::risk::RiskEngine;
use crate::runtime::ClusterRuntime;
use crate::strategy::StrategyEngine;
use crate::types::{
    cross_exchange_legs_match_roles, ArbitrageOpportunity, ExecutionStatus, NodeRole,
    StrategyAssignmentLease, StrategyKind,
};

/// 校验分布式租约是否与候选套利信号在「具体算法前缀 × 交易币对 × 交易所角色 × 净利门槛」四维完全匹配。
pub fn lease_matches_opportunity(
    lease: &StrategyAssignmentLease,
    opp: &ArbitrageOpportunity,
) -> bool {
    if !lease.enabled {
        return false;
    }
    let rk = opp.route_key.as_str();
    let arch_matches = match opp.strategy {
        StrategyKind::Spatial => match lease.archetype_key.as_str() {
            "spatial_taker_taker" => {
                !rk.starts_with("maker_taker:")
                    && !rk.starts_with("perp_spatial:")
                    && !rk.starts_with("basis_mr:")
                    && !rk.starts_with("quant_")
            }
            "spatial_maker_taker" => rk.starts_with("maker_taker:"),
            "perp_spatial_taker" => rk.starts_with("perp_spatial:"),
            "perp_basis_mean_reversion" => rk.starts_with("basis_mr:"),
            "quant_xs_momentum" => rk.starts_with("quant_xs:"),
            "quant_ml_gbdt" => rk.starts_with("quant_ml:"),
            "vip_volume_rebalance_assist" => {
                !rk.starts_with("maker_taker:")
                    && !rk.starts_with("basis_mr:")
                    && !rk.starts_with("quant_")
            }
            _ => false,
        },
        StrategyKind::FundingRate => match lease.archetype_key.as_str() {
            "derivatives_funding_lifecycle" => !rk.starts_with("cross_funding:"),
            "cross_perp_funding_arb" => rk.starts_with("cross_funding:"),
            _ => false,
        },
        StrategyKind::Triangular => match lease.archetype_key.as_str() {
            "auto_graph_triangular" => !rk.starts_with("stable_bridge:"),
            "stablecoin_bridge_fx" => rk.starts_with("stable_bridge:"),
            _ => false,
        },
        StrategyKind::Dislocation => match lease.archetype_key.as_str() {
            "dislocation_wick_sniper" => !rk.starts_with("quant_"),
            "quant_obi_reversal" => rk.starts_with("quant_obi:"),
            "quant_vol_breakout" => rk.starts_with("quant_breakout:"),
            "quant_hl_cascade" => rk.starts_with("quant_hl_cascade:"),
            _ => false,
        },
    };
    if !arch_matches {
        return false;
    }

    let sym_matches = if opp.strategy == StrategyKind::Triangular {
        opp.legs.iter().any(|l| lease.symbols.contains(&l.symbol))
    } else {
        opp.legs
            .first()
            .is_some_and(|l| lease.symbols.contains(&l.symbol))
    };
    if !sym_matches {
        return false;
    }

    if let Some(primary_ex) = lease.primary_exchange {
        let enforce_roles = !lease.target_exchanges.is_empty()
            && matches!(
                lease.archetype_key.as_str(),
                "spatial_taker_taker"
                    | "spatial_maker_taker"
                    | "vip_volume_rebalance_assist"
                    | "dislocation_wick_sniper"
            );
        if enforce_roles
            && !cross_exchange_legs_match_roles(
                &lease.archetype_key,
                opp,
                primary_ex,
                &lease.target_exchanges,
            )
        {
            return false;
        }
    }

    if !lease.allowed_exchanges.is_empty()
        && !opp
            .legs
            .iter()
            .all(|leg| lease.allowed_exchanges.contains(&leg.exchange))
    {
        return false;
    }

    // 所有策略（含 FundingRate）均严格校验租约配置的最小净利门槛，防止极薄费率差绕过门槛进场
    opp.net_edge_bps >= lease.min_net_spread_bps
}

/// High-Frequency Multi-Shard Execution Node (`arb-worker`).
/// Runs direct exchange WebSocket feeds -> O(1) InvertedSymbolIndex -> ConflatingShardMailboxes
/// -> catch_unwind Strategy Sandboxes -> Concurrent Dual-Leg OMS & Auto-Rollback in ~0.1µs in-memory.
#[derive(Clone)]
pub struct WorkerExecutionNode {
    pub config_mgr: ConfigManager,
    pub credential_vault: CredentialVault,
    pub store: MarketStore,
    pub portfolio: AccountPortfolio,
    pub catalog: InstrumentCatalog,
    pub risk_engine: RiskEngine,
    pub strategy_engine: StrategyEngine,
    pub coordinator: ExecutionCoordinator,
    pub paper_executor: PaperExecutor,
    pub live_executor: LiveRestExecutor,
    pub position_mgr: PositionManager,
    pub oms: OmsAccountingEngine,
    pub sim_controller: SimulationController,
    pub quant_engine: QuantAlphaEngine,
    pub feature_collector: QuantFeatureCollector,
    pub cluster: ClusterRuntime,
    pub fencer: LeaseFencer,
    pub outbox: ResilientOutbox,
    pub observability: crate::observability::WorkerObservability,
    leased_instances: Arc<RwLock<Option<Vec<StrategyAssignmentLease>>>>,
    paused: Arc<AtomicBool>,
    active_ws_streams: Arc<AtomicUsize>,
    ticks_processed: Arc<AtomicU64>,
    opportunities_detected: Arc<AtomicU64>,
    fills_total: Arc<AtomicU64>,
    rollbacks_total: Arc<AtomicU64>,
    realized_pnl_usd: Arc<RwLock<Decimal>>,
    signal_dedup: Arc<Mutex<HashMap<String, (i64, Decimal)>>>,
    shard_handles: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl WorkerExecutionNode {
    pub fn new(config_mgr: ConfigManager) -> Self {
        let cfg = config_mgr.get();
        let credential_vault = CredentialVault::from_env();
        let store = MarketStore::new();
        let enabled_ex = cfg.exchanges.enabled_exchanges();
        let portfolio = AccountPortfolio::new_paper(&cfg.paper, &enabled_ex);
        let catalog = InstrumentCatalog::new();
        let risk_engine =
            RiskEngine::new_with_manager_and_catalog(config_mgr.clone(), Some(catalog.clone()));
        let strategy_engine = StrategyEngine::new(config_mgr.clone());

        let paper_executor =
            PaperExecutor::new_with_manager(store.clone(), config_mgr.clone(), portfolio.clone());
        let live_executor = LiveRestExecutor::new(
            config_mgr.clone(),
            credential_vault.clone(),
            store.clone(),
            portfolio.clone(),
        );
        let dynamic_exec = DynamicModeExecutor::new(
            config_mgr.clone(),
            paper_executor.clone(),
            live_executor.clone(),
        );
        let coordinator = ExecutionCoordinator::new_with_manager(
            Arc::new(dynamic_exec),
            risk_engine.clone(),
            store.clone(),
            config_mgr.clone(),
        );

        let cluster = ClusterRuntime::new(NodeRole::StrategyShard, cfg.cluster.worker_shards);
        let triangles: Vec<(String, String, String)> = cfg
            .strategies
            .triangular
            .cycles
            .iter()
            .map(|c| {
                (
                    c.leg1_symbol.clone(),
                    c.leg2_symbol.clone(),
                    c.leg3_symbol.clone(),
                )
            })
            .collect();
        let default_bindings = vec![
            ("core-spatial".to_string(), cfg.symbols.clone()),
            ("core-funding".to_string(), cfg.symbols.clone()),
            ("core-triangular".to_string(), cfg.symbols.clone()),
            ("core-dislocation".to_string(), cfg.symbols.clone()),
        ];
        cluster.symbol_index.rebuild(
            &cfg.symbols,
            &default_bindings,
            &triangles,
            cfg.cluster.worker_shards,
        );

        let active_streams_init = cfg.symbols.len() * enabled_ex.len();
        let ticks_processed = Arc::new(AtomicU64::new(0));
        store.attach_direct_router(cluster.clone(), Arc::clone(&ticks_processed));

        let quant_engine = QuantAlphaEngine::new();
        let feature_collector = QuantFeatureCollector::from_env();
        quant_engine.bind_auto_trainer(feature_collector.auto_trainer().clone());

        let node = Self {
            config_mgr,
            credential_vault,
            store,
            portfolio,
            catalog,
            risk_engine,
            strategy_engine,
            coordinator,
            paper_executor,
            live_executor,
            position_mgr: PositionManager::new_in_memory(),
            oms: OmsAccountingEngine::new(),
            sim_controller: SimulationController::new(),
            quant_engine,
            feature_collector,
            cluster,
            fencer: LeaseFencer::new(),
            outbox: ResilientOutbox::new(512),
            observability: crate::observability::WorkerObservability::new(),
            leased_instances: Arc::new(RwLock::new(None)),
            paused: Arc::new(AtomicBool::new(false)),
            active_ws_streams: Arc::new(AtomicUsize::new(active_streams_init)),
            ticks_processed,
            opportunities_detected: Arc::new(AtomicU64::new(0)),
            fills_total: Arc::new(AtomicU64::new(0)),
            rollbacks_total: Arc::new(AtomicU64::new(0)),
            realized_pnl_usd: Arc::new(RwLock::new(Decimal::ZERO)),
            signal_dedup: Arc::new(Mutex::new(HashMap::new())),
            shard_handles: Arc::new(Mutex::new(Vec::new())),
        };
        node.sync_catalog_funding_intervals_to_store();
        node
    }

    /// 将合约目录同步到的真实资金费率结算周期（1h / 2h / 4h / 8h）镜像写入 `MarketStore`，供费率扫描与盯市实时折算。
    pub fn sync_catalog_funding_intervals_to_store(&self) {
        for sp in self.catalog.list_specs() {
            if sp.instrument == crate::types::InstrumentType::Perp && sp.funding_interval_hours > 0
            {
                self.store.set_funding_interval_hours(
                    sp.exchange,
                    &sp.symbol,
                    sp.funding_interval_hours,
                );
            }
        }
    }

    pub fn from_system_config(cfg: SystemConfig) -> Self {
        Self::new(ConfigManager::new_in_memory(cfg))
    }

    pub fn set_leased_instances(&self, leases: Vec<StrategyAssignmentLease>) {
        *self.leased_instances.write() = Some(leases);
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::SeqCst);
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }

    pub fn arm_rollback_drill(&self) {
        self.paper_executor.arm_one_shot_leg_failure(1);
    }

    pub fn processed_ticks_total(&self) -> u64 {
        self.ticks_processed.load(Ordering::Relaxed)
    }

    pub fn opportunities_total(&self) -> u64 {
        self.opportunities_detected.load(Ordering::Relaxed)
    }

    pub fn fills_total(&self) -> u64 {
        self.fills_total.load(Ordering::Relaxed)
    }

    pub fn rollbacks_total(&self) -> u64 {
        self.rollbacks_total.load(Ordering::Relaxed)
    }

    pub fn cumulative_pnl_usd(&self) -> Decimal {
        *self.realized_pnl_usd.read()
    }

    pub fn active_ws_streams_count(&self) -> usize {
        self.active_ws_streams.load(Ordering::Relaxed)
    }

    /// 返回当前嵌入式列式 Parquet 特征库落盘状态、GBDT 自动训练状态与四套量化策略实盘模拟验真战绩。
    pub fn feature_store_status(&self) -> FeatureStoreStatusSnapshot {
        let now_ms = Utc::now().timestamp_millis();
        let (tracked, paper_stats) = self
            .quant_engine
            .paper_verification_snapshot(&self.store, now_ms);
        self.feature_collector.status_snapshot(tracked, paper_stats)
    }

    /// 在后台独立低优线程立即强制刷盘并执行一次 GBDT 模型训练与样本外门禁热加载。
    pub fn spawn_manual_quant_retrain(&self) {
        let collector = self.feature_collector.clone();
        let now_ms = Utc::now().timestamp_millis();
        let _ = std::thread::Builder::new()
            .name("worker-manual-gbdt".to_string())
            .spawn(move || {
                if let Err(err) = collector.trigger_manual_retrain(now_ms) {
                    tracing::warn!(error = %err, "工作节点手动触发 GBDT 重训未完成");
                }
            });
    }

    pub fn rebuild_shard_index(
        &self,
        leased_symbols: &[String],
        strategy_bindings: &[(String, Vec<String>)],
    ) {
        let cfg = self.config_mgr.get();
        let triangles: Vec<(String, String, String)> = cfg
            .strategies
            .triangular
            .cycles
            .iter()
            .map(|c| {
                (
                    c.leg1_symbol.clone(),
                    c.leg2_symbol.clone(),
                    c.leg3_symbol.clone(),
                )
            })
            .collect();
        self.cluster.symbol_index.rebuild(
            leased_symbols,
            strategy_bindings,
            &triangles,
            self.cluster.shard_count(),
        );
        let venue_cnt = cfg.exchanges.enabled_exchanges().len().max(1);
        self.active_ws_streams
            .store(leased_symbols.len() * venue_cnt, Ordering::Relaxed);
    }

    /// Evaluates a dirty symbol batch drained from a single consistent-hash `ConflatingShardMailbox`.
    pub async fn evaluate_dirty_batch(&self, dirty_symbols: &[String]) {
        if dirty_symbols.is_empty() {
            return;
        }
        let now_ms = Utc::now().timestamp_millis();
        let cfg = self.config_mgr.get_arc();
        let (mut opps, _panics) = self.strategy_engine.scan_dirty_batch_sandboxed(
            dirty_symbols,
            &self.cluster,
            &cfg.strategies.triangular.cycles,
            &self.store,
            Some(&self.portfolio),
            now_ms,
        );

        let active_leases_opt = self.leased_instances.read().clone();
        let quant_universe: Vec<String> = match active_leases_opt.as_ref() {
            Some(leases) if !leases.is_empty() => {
                let mut syms = Vec::new();
                for l in leases.iter().filter(|l| l.enabled) {
                    for s in &l.symbols {
                        if s.ends_with("/USDT") && !syms.contains(s) {
                            syms.push(s.clone());
                        }
                    }
                }
                syms
            }
            _ => cfg.symbols.clone(),
        };
        if let Some((feature_snaps, quant_signals)) =
            self.quant_engine
                .poll_cycle(&quant_universe, &self.store, &cfg.exchanges, now_ms)
        {
            self.feature_collector
                .ingest_snapshots(&feature_snaps, now_ms);
            opps.extend(quant_signals);
        }

        if let Some(ref leases) = active_leases_opt {
            opps.retain(|o| leases.iter().any(|l| lease_matches_opportunity(l, o)));
        }

        // 在分布式集群租约模式下，按策略时间尺度去重：价差类 1.5s，资金费率 120s，量化截面 180s，量化突破 60s，量化微观反转 20s
        if active_leases_opt.is_some() {
            let mut dedup = self.signal_dedup.lock();
            opps.retain(|o| {
                let (win_ms, jump_bps) = if o.route_key.starts_with("quant_xs:") {
                    (180_000i64, dec!(4.0))
                } else if o.route_key.starts_with("quant_breakout:")
                    || o.route_key.starts_with("quant_ml:")
                {
                    (60_000i64, dec!(3.5))
                } else if o.route_key.starts_with("quant_hl_cascade:") {
                    (45_000i64, dec!(3.0))
                } else if o.route_key.starts_with("quant_obi:") {
                    (20_000i64, dec!(2.5))
                } else if o.strategy == StrategyKind::FundingRate {
                    (120_000i64, dec!(3.0))
                } else {
                    (1_500i64, dec!(0.5))
                };
                if let Some(&(prev_ms, prev_bps)) = dedup.get(&o.route_key) {
                    if now_ms.saturating_sub(prev_ms) < win_ms
                        && (o.net_edge_bps - prev_bps) < jump_bps
                    {
                        return false;
                    }
                }
                dedup.insert(o.route_key.clone(), (now_ms, o.net_edge_bps));
                true
            });
        }

        if opps.is_empty() {
            return;
        }

        self.opportunities_detected
            .fetch_add(opps.len() as u64, Ordering::Relaxed);
        for opp in opps.iter().take(8) {
            info!(
                strategy = ?opp.strategy,
                route = %opp.route_key,
                net_edge_bps = %opp.net_edge_bps,
                expected_profit_usd = %opp.expected_profit_usd,
                "arb-worker 捕获到符合租约条件的实时套利/量化信号"
            );
            self.quant_engine.record_accepted_quant_signal(opp);
            if self.outbox.enqueue_opportunity(opp.clone())
                && tokio::runtime::Handle::try_current().is_ok()
            {
                spawn_worker_decay_probe(self.outbox.clone(), opp.clone(), self.store.clone());
            }
        }

        if self.is_paused() {
            return;
        }

        // 遍历全部候选信号并优先匹配实盘租约，避免同 tick 中多个影子观察信号占满前 2 个名额导致实盘信号被丢弃
        let mut live_exec_attempts: usize = 0;
        for mut opp in opps {
            if live_exec_attempts >= 2 {
                break;
            }
            let matched_live_id: Option<String> = if let Some(ref leases) = active_leases_opt {
                let live_lease = leases.iter().find(|l| {
                    lease_matches_opportunity(l, &opp)
                        && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
                });
                let Some(lease) = live_lease else {
                    // ShadowPaper / Backtest lease: signal recorded in telemetry outbox, 0 orders placed
                    continue;
                };
                let cap_250 = Decimal::new(250, 0);
                let target_usd = if lease.stage_key == "canary_live" {
                    if lease.order_notional_usd > Decimal::ZERO {
                        lease.order_notional_usd.min(cap_250)
                    } else {
                        cap_250
                    }
                } else if lease.order_notional_usd > Decimal::ZERO {
                    lease.order_notional_usd
                } else {
                    opp.notional_usd
                };
                if target_usd > Decimal::ZERO && opp.notional_usd > Decimal::ZERO {
                    let scale = target_usd / opp.notional_usd;
                    opp.notional_usd = target_usd.round_dp(2);
                    opp.expected_profit_usd = (opp.expected_profit_usd * scale).round_dp(4);
                    for leg in &mut opp.legs {
                        leg.quantity = (leg.quantity * scale).round_dp(6);
                    }
                }
                Some(lease.instance_id.clone())
            } else {
                None
            };

            let live_tag = matched_live_id.as_deref().unwrap_or("unleased");
            // 实盘安全保护：禁止将链上高延迟交易所（Hyperliquid ~600ms）作为 Maker 被动挂单腿，避免被快所（Binance）持续逆向选择（毒流）反杀
            if cfg.execution_mode == crate::config::ExecutionMode::Live
                && opp.route_key.starts_with("maker_taker:")
                && opp
                    .legs
                    .first()
                    .is_some_and(|l| l.exchange == crate::types::ExchangeId::Hyperliquid)
            {
                warn!(
                    instance = live_tag,
                    route = %opp.route_key,
                    net_edge_bps = %opp.net_edge_bps,
                    "实盘信号被拦截：Hyperliquid 链上回报延迟高，禁止作为 Maker 被动挂单腿防逆向选择亏损"
                );
                continue;
            }
            let is_lifecycle_pos = opp.strategy == StrategyKind::FundingRate
                || opp.route_key.starts_with("basis_mr:");
            if is_lifecycle_pos && self.position_mgr.has_open_opportunity_position(&opp) {
                warn!(
                    instance = live_tag,
                    route = %opp.route_key,
                    net_edge_bps = %opp.net_edge_bps,
                    "实盘信号被拦截：该币对已存在持仓（防重复开仓）"
                );
                continue;
            }
            if self.quant_engine.is_adverse_for_arbitrage(&opp, now_ms) {
                warn!(
                    instance = live_tag,
                    route = %opp.route_key,
                    net_edge_bps = %opp.net_edge_bps,
                    "实盘信号被拦截：GBDT 毒流保护判定逆向行情"
                );
                continue;
            }
            if let Err(reason) = self
                .risk_engine
                .validate_opportunity(&opp, &self.store, &self.portfolio, now_ms)
            {
                warn!(
                    instance = live_tag,
                    route = %opp.route_key,
                    net_edge_bps = %opp.net_edge_bps,
                    reason = %reason,
                    "实盘信号被风控引擎拦截"
                );
                continue;
            }
            if cfg.execution_mode == crate::config::ExecutionMode::Live
                && !self.live_executor.align_live_opportunity_lots(&mut opp).await
            {
                warn!(
                    instance = live_tag,
                    route = %opp.route_key,
                    notional_usd = %opp.notional_usd,
                    "实盘信号被拦截：双边最小下单步长或最小名义金额对齐失败"
                );
                continue;
            }

            live_exec_attempts += 1;
            info!(
                instance = live_tag,
                route = %opp.route_key,
                net_edge_bps = %opp.net_edge_bps,
                notional_usd = %opp.notional_usd,
                "实盘信号通过全部门禁，开始下发真实订单"
            );
            let report = self.coordinator.execute_opportunity(&opp).await;
            match report.status {
                ExecutionStatus::Filled => {
                    self.fills_total.fetch_add(1, Ordering::Relaxed);
                    *self.realized_pnl_usd.write() += report.realized_pnl_usd;
                    if is_lifecycle_pos {
                        self.position_mgr
                            .record_hedged_opportunity_entry(&opp, &report, &self.store);
                    }
                }
                ExecutionStatus::RolledBack => {
                    self.rollbacks_total.fetch_add(1, Ordering::Relaxed);
                    *self.realized_pnl_usd.write() += report.realized_pnl_usd;
                }
                _ => {}
            }
            if report.status != ExecutionStatus::RejectedByRisk {
                self.oms.record_execution_attribution(&report);
                self.outbox.enqueue_execution(report);
            }
        }
    }

    fn spawn_shard_workers(&self) {
        let mut guard = self.shard_handles.lock();
        for h in guard.drain(..) {
            h.abort();
        }
        for mailbox in self.cluster.mailboxes() {
            let node = self.clone();
            let mb = Arc::clone(&mailbox);
            guard.push(tokio::spawn(async move {
                loop {
                    let dirty_batch = mb.wait_for_dirty_batch(24).await;
                    let t0 = Instant::now();
                    node.evaluate_dirty_batch(&dirty_batch).await;
                    mb.record_batch_evaluated(
                        dirty_batch.len() as u64,
                        t0.elapsed().as_micros() as u64,
                    );
                }
            }));
        }
    }

    /// 启动实盘执行引擎后台守护任务（含 `20s` TLS 连接池保活预热器与三大所常驻鉴权 WebSocket 交易专线）。
    pub fn spawn_execution_daemons(&self, shutdown: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
        self.live_executor.spawn_low_latency_daemons(shutdown)
    }

    /// 启动分片执行工作池与后台盯市/健康脉冲守护协程（行情帧已由 `MarketStore` 直通推入分片邮箱，零中间广播队列）。
    pub fn spawn_runtime_loop(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        self.spawn_shard_workers();
        let node = self.clone();
        tokio::spawn(async move {
            info!(
                shards = node.cluster.shard_count(),
                "arb-worker 4-Plane Sharded Execution Loop started (Direct-to-Shard Zero-Copy Router)"
            );
            let mut pulse_ticks = 0u64;
            let mut pulse_interval = tokio::time::interval(Duration::from_secs(2));
            pulse_interval.tick().await;
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        let mut guard = node.shard_handles.lock();
                        for h in guard.drain(..) {
                            h.abort();
                        }
                        break;
                    }
                    _ = pulse_interval.tick() => {
                        pulse_ticks += 1;
                        let auto_exit_ids = node.position_mgr.mark_to_market(
                            &node.store,
                            node.config_mgr.get().strategies.funding.auto_exit_annualized_yield_pct,
                        );
                        if !auto_exit_ids.is_empty() && !node.is_paused() {
                            let dyn_exec: Arc<dyn crate::execution::ExchangeExecutor> =
                                Arc::new(DynamicModeExecutor::new(
                                    node.config_mgr.clone(),
                                    node.paper_executor.clone(),
                                    node.live_executor.clone(),
                                ));
                            for pos_id in auto_exit_ids {
                                if let Ok(closed) = node
                                    .position_mgr
                                    .close_position(
                                        pos_id,
                                        Arc::clone(&dyn_exec),
                                        "Auto-lifecycle exit: basis converged, APR collapsed, or Perp Margin Shield (<15% dist)",
                                    )
                                    .await
                                {
                                    info!(
                                        position_id = %closed.id,
                                        symbol = %closed.symbol,
                                        archetype = %closed.position_archetype,
                                        net_pnl_usd = %closed.net_pnl_usd,
                                        "arb-worker 自动完成对冲持仓收敛/风控平仓闭环"
                                    );
                                }
                            }
                        }
                        if pulse_ticks.is_multiple_of(30) {
                            node.emit_health_pulse_log();
                        }
                    }
                }
            }
        })
    }

    fn emit_health_pulse_log(&self) {
        let leased_cnt = self.leased_instances.read().as_ref().map_or(0, Vec::len);
        let hp = self.observability.sample_host_perf();
        let c_snap = self.cluster.snapshot();
        let max_eval_us = c_snap
            .sandboxes
            .iter()
            .map(|s| s.max_eval_us)
            .max()
            .unwrap_or(0);
        let sla_breaches: u64 = c_snap.sandboxes.iter().map(|s| s.sla_breaches_total).sum();
        let sb_panics: u64 = c_snap.sandboxes.iter().map(|s| s.panics_caught_total).sum();
        info!(
            ticks_processed = self.processed_ticks_total(),
            live_books = self.store.all_books().len(),
            live_funding = self.store.all_funding().len(),
            leased_strategies = leased_cnt,
            opportunities_detected = self.opportunities_total(),
            fills_total = self.fills_total(),
            cpu_pct = hp.cpu_load_per_core_pct,
            mem_pct = hp.host_mem_used_pct,
            swap_mb = hp.host_swap_used_mb,
            rss_mb = hp.process_rss_mb,
            fds = hp.open_fds_count,
            max_eval_us = max_eval_us,
            sla_breaches = sla_breaches,
            panics = self.observability.runtime_panics_total() + sb_panics,
            lagged = self.observability.broadcast_lagged_total(),
            paused = self.is_paused(),
            "arb-worker 执行节点运行健康与性能脉冲"
        );
    }

    pub fn export_prometheus_metrics(&self, node_id: &str, region: &str) -> String {
        let hp = self.observability.sample_host_perf();
        let sb_panics: u64 = self
            .cluster
            .snapshot()
            .sandboxes
            .iter()
            .map(|s| s.panics_caught_total)
            .sum();
        format!(
            "# TYPE arb_worker_shards gauge\n\
             arb_worker_shards{{node_id=\"{node_id}\",region=\"{region}\"}} {shards}\n\
             # TYPE arb_worker_lease_epoch gauge\n\
             arb_worker_lease_epoch{{node_id=\"{node_id}\"}} {epoch}\n\
             # TYPE arb_worker_ticks_processed_total counter\n\
             arb_worker_ticks_processed_total{{node_id=\"{node_id}\"}} {ticks}\n\
             # TYPE arb_worker_opportunities_total counter\n\
             arb_worker_opportunities_total{{node_id=\"{node_id}\"}} {opps}\n\
             # TYPE arb_worker_fills_total counter\n\
             arb_worker_fills_total{{node_id=\"{node_id}\"}} {fills}\n\
             # TYPE arb_worker_realized_pnl_usd gauge\n\
             arb_worker_realized_pnl_usd{{node_id=\"{node_id}\"}} {pnl}\n\
             # TYPE arb_worker_process_rss_mb gauge\n\
             arb_worker_process_rss_mb{{node_id=\"{node_id}\"}} {rss}\n\
             # TYPE arb_worker_host_memory_used_pct gauge\n\
             arb_worker_host_memory_used_pct{{node_id=\"{node_id}\"}} {mem_pct}\n\
             # TYPE arb_worker_panics_total counter\n\
             arb_worker_panics_total{{node_id=\"{node_id}\"}} {panics}\n\
             # TYPE arb_worker_broadcast_lagged_total counter\n\
             arb_worker_broadcast_lagged_total{{node_id=\"{node_id}\"}} {lagged}\n",
            node_id = node_id,
            region = region,
            shards = self.cluster.shard_count(),
            epoch = self.fencer.current_epoch(),
            ticks = self.processed_ticks_total(),
            opps = self.opportunities_total(),
            fills = self.fills_total(),
            pnl = self.cumulative_pnl_usd(),
            rss = hp.process_rss_mb,
            mem_pct = hp.host_mem_used_pct,
            panics = self.observability.runtime_panics_total() + sb_panics,
            lagged = self.observability.broadcast_lagged_total(),
        )
    }
}
