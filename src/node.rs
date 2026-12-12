use std::collections::{HashMap, HashSet};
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
    ExchangeId, InstrumentType, StrategyAssignmentLease, StrategyKind,
};

const DEDUP_WINDOW_QUANT_XS_MS: i64 = 180_000;
const DEDUP_WINDOW_QUANT_BREAKOUT_MS: i64 = 60_000;
const DEDUP_WINDOW_QUANT_HL_CASCADE_MS: i64 = 45_000;
const DEDUP_WINDOW_QUANT_OBI_MS: i64 = 20_000;
const DEDUP_WINDOW_FUNDING_MS: i64 = 120_000;
const DEDUP_WINDOW_SPATIAL_MS: i64 = 1_500;
const DEDUP_STATIC_SPREAD_SUPPRESS_MS: i64 = 60_000;
const CANARY_LIVE_MAX_NOTIONAL_USD: i64 = 250;
const MAX_LIVE_EXECUTIONS_PER_BATCH: usize = 2;
const MAX_OUTBOX_LOGGED_OPPS_PER_BATCH: usize = 8;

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
            "quant_xs_momentum" | "quant_cross_sectional_momentum" => rk.starts_with("quant_xs:"),
            "quant_ml_gbdt" | "quant_self_evolving_ml" => rk.starts_with("quant_ml:"),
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
            "quant_obi_reversal" | "quant_micro_obi_reversal" => rk.starts_with("quant_obi:"),
            "quant_vol_breakout" | "quant_volatility_breakout" => rk.starts_with("quant_breakout:"),
            "quant_hl_cascade" | "quant_onchain_liquidation_cascade" => {
                rk.starts_with("quant_hl_cascade:")
            }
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

/// 实盘合约开仓授权索引，按策略、交易所、币对逐级匹配。
type VerifiedPerps = HashMap<String, HashMap<ExchangeId, HashSet<String>>>;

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
    verified_perps: Arc<RwLock<VerifiedPerps>>,
    paused_new_order_instances: Arc<RwLock<HashSet<String>>>,
    lease_claimed_accounts: Arc<RwLock<HashMap<String, HashMap<String, String>>>>,
    lease_loss_budgets: Arc<RwLock<HashMap<String, Decimal>>>,
    lease_capital_limits: Arc<RwLock<HashMap<String, Decimal>>>,
    lease_window_pnl: Arc<RwLock<HashMap<String, Decimal>>>,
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
            verified_perps: Arc::default(),
            paused_new_order_instances: Arc::new(RwLock::new(HashSet::new())),
            lease_claimed_accounts: Arc::new(RwLock::new(HashMap::new())),
            lease_loss_budgets: Arc::new(RwLock::new(HashMap::new())),
            lease_capital_limits: Arc::new(RwLock::new(HashMap::new())),
            lease_window_pnl: Arc::new(RwLock::new(HashMap::new())),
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

    /// 按最新核验清单整体替换开仓授权，移除已停用、核验失败或被删除的币对。
    pub(crate) fn sync_verified_perps(&self, verified: Vec<(String, ExchangeId, String)>) {
        let mut index = VerifiedPerps::new();
        for (instance, exchange, symbol) in verified {
            index.entry(instance).or_default().entry(exchange).or_default().insert(symbol);
        }
        *self.verified_perps.write() = index;
    }

    /// 同步处于「暂停新单 · 仅维护存量」模式的策略实例集合。
    pub fn sync_paused_new_order_instances(&self, paused_ids: HashSet<String>) {
        *self.paused_new_order_instances.write() = paused_ids;
    }

    /// 判断指定策略租约是否已开启「暂停新单 · 仅维护存量」开关。
    pub fn is_lease_new_orders_paused(&self, instance_id: &str) -> bool {
        self.paused_new_order_instances.read().contains(instance_id)
    }

    /// 同步控制面账户池为各策略分配的 `"exchange:symbol" -> "account_id"` 路由映射。
    pub fn sync_lease_claimed_accounts(
        &self,
        claimed: HashMap<String, HashMap<String, String>>,
    ) {
        *self.lease_claimed_accounts.write() = claimed;
    }

    fn resolve_scoped_accounts_for_opp(
        &self,
        instance_id: &str,
        opp: &ArbitrageOpportunity,
    ) -> HashMap<ExchangeId, String> {
        let guard = self.lease_claimed_accounts.read();
        let Some(map) = guard.get(instance_id) else {
            return HashMap::new();
        };
        let mut out = HashMap::new();
        for leg in &opp.legs {
            let exact_key = format!("{}:{}", leg.exchange.as_str(), leg.symbol);
            let wildcard_key = format!("{}:*", leg.exchange.as_str());
            if let Some(acc_id) = map.get(&exact_key).or_else(|| map.get(&wildcard_key)) {
                out.insert(leg.exchange, acc_id.clone());
            }
        }
        out
    }

    /// 对整组新订单逐腿核验，跨币对或跨所的任一永续腿缺失授权时拦截整组。
    fn permits_perp_entry(&self, instance: &str, opp: &ArbitrageOpportunity) -> bool {
        if opp.legs.iter().all(|leg| leg.instrument == InstrumentType::Spot) {
            return true;
        }
        if !self.fencer.is_lease_valid(Utc::now().timestamp_millis()) {
            return false;
        }
        let index = self.verified_perps.read();
        let venues = index.get(instance);
        opp.legs.iter().filter(|leg| leg.instrument == InstrumentType::Perp).all(|leg| {
            venues.and_then(|v| v.get(&leg.exchange)).is_some_and(|symbols| symbols.contains(&leg.symbol))
        })
    }

    /// 替换策略租约，切换凭据和配置期间撤销上一轮合约授权。
    pub fn set_leased_instances(&self, leases: Vec<StrategyAssignmentLease>) {
        self.verified_perps.write().clear();
        if leases.is_empty() {
            self.paused_new_order_instances.write().clear();
            self.lease_claimed_accounts.write().clear();
            self.lease_loss_budgets.write().clear();
            self.lease_capital_limits.write().clear();
            self.lease_window_pnl.write().clear();
        }
        *self.leased_instances.write() = Some(leases);
    }

    /// 同步控制面下发的各策略单边总分配资金上限（`allocated_capital_usd`）。
    pub fn sync_lease_capital_limits(&self, limits: HashMap<String, Decimal>) {
        *self.lease_capital_limits.write() = limits;
    }

    /// 校验生命周期持仓型策略（费率套利 / 基差回归）当前已占用单边资金叠加本笔是否超出 `allocated_capital_usd`。
    pub fn check_lease_capital_overflow(
        &self,
        lease: &StrategyAssignmentLease,
        order_notional_usd: Decimal,
    ) -> Option<(Decimal, Decimal)> {
        let cap = self
            .lease_capital_limits
            .read()
            .get(&lease.instance_id)
            .copied()
            .unwrap_or(Decimal::ZERO);
        if cap <= Decimal::ZERO {
            return None;
        }
        let used = self.portfolio.single_side_perp_exposure_for_scope(
            &lease.allowed_exchanges,
            &lease.symbols,
            &self.store,
        );
        (used + order_notional_usd > cap).then_some((used.round_dp(2), cap.round_dp(2)))
    }

    /// 同步控制面下发的各策略剩余亏损保护预算；若本地遥测发件箱已清空，则一并重置心跳窗口内累计盈亏。
    pub fn sync_lease_loss_budgets(
        &self,
        budgets: HashMap<String, Decimal>,
        reset_window_pnl: bool,
    ) {
        *self.lease_loss_budgets.write() = budgets;
        if reset_window_pnl {
            self.lease_window_pnl.write().clear();
        }
    }

    /// 判断指定策略实例在当前心跳窗口内的剩余亏损保护预算是否已耗尽（未开启保护的策略返回 `false`）。
    pub fn is_lease_loss_budget_exhausted(&self, instance_id: &str) -> bool {
        let Some(&budget) = self.lease_loss_budgets.read().get(instance_id) else {
            return false;
        };
        let window_pnl = self
            .lease_window_pnl
            .read()
            .get(instance_id)
            .copied()
            .unwrap_or(Decimal::ZERO);
        (budget + window_pnl) <= Decimal::ZERO
    }

    /// 记录指定策略在当前心跳周期内的本地成交盈亏增量，用于亚秒级单策略亏损熔断拦截。
    pub fn record_lease_window_pnl(&self, instance_id: &str, pnl_delta: Decimal) {
        let mut guard = self.lease_window_pnl.write();
        let entry = guard
            .entry(instance_id.to_string())
            .or_insert(Decimal::ZERO);
        *entry += pnl_delta;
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

    /// 评估单个一致性哈希分片邮箱排出的脏币对批次，在通过租约与单策略亏损预算门禁后并发执行套利订单。
    pub async fn evaluate_dirty_batch(&self, dirty_symbols: &[String]) {
        if dirty_symbols.is_empty() {
            return;
        }
        let now_ms = Utc::now().timestamp_millis();
        let active_leases_opt = self.leased_instances.read().clone();
        let opps =
            self.collect_candidate_opportunities(dirty_symbols, &active_leases_opt, now_ms);
        if opps.is_empty() {
            return;
        }

        self.enqueue_detected_opportunities(&opps);
        if self.is_paused() {
            return;
        }

        let mut live_exec_attempts: usize = 0;
        for mut opp in opps {
            if live_exec_attempts >= MAX_LIVE_EXECUTIONS_PER_BATCH {
                break;
            }
            let Ok(matched_live_id) =
                self.resolve_live_lease_and_scale(&mut opp, &active_leases_opt)
            else {
                continue;
            };
            let live_tag = matched_live_id.as_deref().unwrap_or("unleased");
            let is_lifecycle_pos = opp.strategy == StrategyKind::FundingRate
                || opp.route_key.starts_with("basis_mr:");
            if !self
                .validate_live_execution_gates(&mut opp, live_tag, is_lifecycle_pos, now_ms)
                .await
            {
                continue;
            }

            // 数量对齐可能等待交易所响应，发单前使用最新心跳授权重新确认所有永续腿。
            if self.config_mgr.get_arc().execution_mode == crate::config::ExecutionMode::Live && !self.permits_perp_entry(live_tag, &opp) {
                warn!(instance = live_tag, route = %opp.route_key, "实盘信号被拦截：合约杠杆尚未核验");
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
            let scoped_accounts = self.resolve_scoped_accounts_for_opp(live_tag, &opp);
            let report = self
                .credential_vault
                .with_scoped_accounts(scoped_accounts, self.coordinator.execute_opportunity(&opp))
                .await;
            self.record_executed_opportunity_outcome(
                &opp,
                report,
                matched_live_id.as_deref(),
                is_lifecycle_pos,
            );
        }
    }

    /// 扫描分片套利与量化信号，并按当前租约范围与策略时间窗口完成过滤去重。
    fn collect_candidate_opportunities(
        &self,
        dirty_symbols: &[String],
        active_leases_opt: &Option<Vec<StrategyAssignmentLease>>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cfg = self.config_mgr.get_arc();
        let (mut opps, _panics) = self.strategy_engine.scan_dirty_batch_sandboxed(
            dirty_symbols,
            &self.cluster,
            &cfg.strategies.triangular.cycles,
            &self.store,
            Some(&self.portfolio),
            now_ms,
        );
        let quant_universe = self.build_quant_universe(active_leases_opt, &cfg.symbols);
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
            self.retain_deduplicated_lease_signals(&mut opps, now_ms);
        }
        opps
    }

    /// 构造量化因子扫描的 USDT 计价币对集合，优先收敛到当前激活租约绑定的币对。
    fn build_quant_universe(
        &self,
        active_leases_opt: &Option<Vec<StrategyAssignmentLease>>,
        fallback_symbols: &[String],
    ) -> Vec<String> {
        let Some(leases) = active_leases_opt.as_ref().filter(|l| !l.is_empty()) else {
            return fallback_symbols.to_vec();
        };
        let mut syms = Vec::new();
        for lease in leases.iter().filter(|l| l.enabled) {
            for sym in &lease.symbols {
                if sym.ends_with("/USDT") && !syms.contains(sym) {
                    syms.push(sym.clone());
                }
            }
        }
        syms
    }

    /// 按策略时间尺度与净边际跳升幅度在集群租约模式下做滑窗去重；若盘口价差静止未变则静默抑制 60 秒防止固定 Tick 差刷屏。
    fn retain_deduplicated_lease_signals(
        &self,
        opps: &mut Vec<ArbitrageOpportunity>,
        now_ms: i64,
    ) {
        let mut dedup = self.signal_dedup.lock();
        opps.retain(|opp| {
            let (win_ms, jump_bps) = Self::dedup_window_for_opportunity(opp);
            if let Some(&(prev_ms, prev_bps)) = dedup.get(&opp.route_key) {
                let elapsed = now_ms.saturating_sub(prev_ms);
                let delta = opp.net_edge_bps - prev_bps;
                if elapsed < win_ms && delta < jump_bps {
                    return false;
                }
                let static_win = win_ms.max(DEDUP_STATIC_SPREAD_SUPPRESS_MS);
                if elapsed < static_win && delta.abs() < jump_bps {
                    return false;
                }
            }
            dedup.insert(opp.route_key.clone(), (now_ms, opp.net_edge_bps));
            true
        });
    }

    /// 根据机会路由前缀与策略类别返回去重滑窗毫秒数与最小边际跳变阈值（bps）。
    fn dedup_window_for_opportunity(opp: &ArbitrageOpportunity) -> (i64, Decimal) {
        if opp.route_key.starts_with("quant_xs:") {
            (DEDUP_WINDOW_QUANT_XS_MS, dec!(4.0))
        } else if opp.route_key.starts_with("quant_breakout:")
            || opp.route_key.starts_with("quant_ml:")
        {
            (DEDUP_WINDOW_QUANT_BREAKOUT_MS, dec!(3.5))
        } else if opp.route_key.starts_with("quant_hl_cascade:") {
            (DEDUP_WINDOW_QUANT_HL_CASCADE_MS, dec!(3.0))
        } else if opp.route_key.starts_with("quant_obi:") {
            (DEDUP_WINDOW_QUANT_OBI_MS, dec!(2.5))
        } else if opp.strategy == StrategyKind::FundingRate {
            (DEDUP_WINDOW_FUNDING_MS, dec!(3.0))
        } else {
            (DEDUP_WINDOW_SPATIAL_MS, dec!(0.5))
        }
    }

    /// 记录捕获到的候选机会计数，并将前若干条信号推入遥测发件箱及信号衰减探测器。
    fn enqueue_detected_opportunities(&self, opps: &[ArbitrageOpportunity]) {
        self.opportunities_detected
            .fetch_add(opps.len() as u64, Ordering::Relaxed);
        let has_rt = tokio::runtime::Handle::try_current().is_ok();
        for opp in opps.iter().take(MAX_OUTBOX_LOGGED_OPPS_PER_BATCH) {
            info!(
                strategy = ?opp.strategy,
                route = %opp.route_key,
                net_edge_bps = %opp.net_edge_bps,
                expected_profit_usd = %opp.expected_profit_usd,
                "arb-worker 捕获到符合租约条件的实时套利/量化信号"
            );
            self.quant_engine.record_accepted_quant_signal(opp);
            if self.outbox.enqueue_opportunity(opp.clone()) && has_rt {
                spawn_worker_decay_probe(self.outbox.clone(), opp.clone(), self.store.clone());
            }
        }
    }

    /// 匹配实盘租约、校验单策略剩余亏损保护预算，并按租约单笔名义金额缩放下单数量。
    fn resolve_live_lease_and_scale(
        &self,
        opp: &mut ArbitrageOpportunity,
        active_leases_opt: &Option<Vec<StrategyAssignmentLease>>,
    ) -> Result<Option<String>, ()> {
        let Some(ref leases) = active_leases_opt else {
            return Ok(None);
        };
        let Some(lease) = leases.iter().find(|l| {
            !self.is_lease_new_orders_paused(&l.instance_id)
                && lease_matches_opportunity(l, opp)
                && matches!(l.stage_key.as_str(), "canary_live" | "production_live")
        }) else {
            return Err(());
        };
        if self.is_lease_loss_budget_exhausted(&lease.instance_id) {
            warn!(
                instance = %lease.instance_id,
                route = %opp.route_key,
                "实盘信号被拦截：该策略本地剩余亏损保护预算已耗尽，等待控制面停机与止损收敛"
            );
            return Err(());
        }
        let canary_cap = Decimal::new(CANARY_LIVE_MAX_NOTIONAL_USD, 0);
        let target_usd = if lease.stage_key == "canary_live" {
            if lease.order_notional_usd > Decimal::ZERO {
                lease.order_notional_usd.min(canary_cap)
            } else {
                canary_cap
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
        let is_lifecycle =
            opp.strategy == StrategyKind::FundingRate || opp.route_key.starts_with("basis_mr:");
        if is_lifecycle {
            if let Some((used_usd, cap_usd)) =
                self.check_lease_capital_overflow(lease, opp.notional_usd)
            {
                warn!(
                    instance = %lease.instance_id,
                    route = %opp.route_key,
                    used_usd = %used_usd,
                    order_usd = %opp.notional_usd,
                    allocated_cap_usd = %cap_usd,
                    "实盘信号被拦截：该策略在途单边持仓叠加本笔已超出分配资金上限"
                );
                return Err(());
            }
        }
        Ok(Some(lease.instance_id.clone()))
    }

    /// 执行实盘下单前的毒流防护、防重复持仓、全局风控及双边最小步长对齐门禁。
    async fn validate_live_execution_gates(
        &self,
        opp: &mut ArbitrageOpportunity,
        live_tag: &str,
        is_lifecycle_pos: bool,
        now_ms: i64,
    ) -> bool {
        let exec_mode = self.config_mgr.get_arc().execution_mode;
        let is_hl_maker = exec_mode == crate::config::ExecutionMode::Live
            && opp.route_key.starts_with("maker_taker:")
            && opp
                .legs
                .first()
                .is_some_and(|l| l.exchange == crate::types::ExchangeId::Hyperliquid);
        if is_hl_maker {
            warn!(
                instance = live_tag,
                route = %opp.route_key,
                "实盘信号被拦截：Hyperliquid 链上回报延迟高，禁止作为 Maker 被动挂单腿防逆向选择亏损"
            );
            return false;
        }
        let has_live_exchange_pos = exec_mode == crate::config::ExecutionMode::Live
            && opp.legs.iter().any(|l| {
                l.instrument == crate::types::InstrumentType::Perp
                    && !self.portfolio.perp_position(l.exchange, &l.symbol).is_zero()
            });
        if is_lifecycle_pos
            && (self.position_mgr.has_open_opportunity_position(opp) || has_live_exchange_pos)
        {
            warn!(instance = live_tag, route = %opp.route_key, "实盘信号被拦截：该币对已存在持仓");
            return false;
        }
        if self.quant_engine.is_adverse_for_arbitrage(opp, now_ms) {
            warn!(instance = live_tag, route = %opp.route_key, "实盘信号被拦截：GBDT 毒流保护判定逆向行情");
            return false;
        }
        if let Err(reason) = self
            .risk_engine
            .validate_opportunity(opp, &self.store, &self.portfolio, now_ms)
        {
            warn!(instance = live_tag, route = %opp.route_key, reason = %reason, "实盘信号被风控引擎拦截");
            return false;
        }
        if exec_mode == crate::config::ExecutionMode::Live
            && !self.live_executor.align_live_opportunity_lots(opp).await
        {
            warn!(instance = live_tag, route = %opp.route_key, "实盘信号被拦截：双边最小步长或名义金额对齐失败");
            return false;
        }
        true
    }

    /// 汇总实盘执行回报，更新成交统计、单策略窗口亏损预算、对冲持仓登记与遥测发件箱。
    fn record_executed_opportunity_outcome(
        &self,
        opp: &ArbitrageOpportunity,
        report: crate::types::ExecutionReport,
        matched_live_id: Option<&str>,
        is_lifecycle_pos: bool,
    ) {
        match report.status {
            ExecutionStatus::Filled => {
                self.fills_total.fetch_add(1, Ordering::Relaxed);
                *self.realized_pnl_usd.write() += report.realized_pnl_usd;
                if let Some(inst_id) = matched_live_id {
                    self.record_lease_window_pnl(inst_id, report.realized_pnl_usd);
                }
                if is_lifecycle_pos {
                    self.position_mgr
                        .record_hedged_opportunity_entry(opp, &report, &self.store);
                }
            }
            ExecutionStatus::RolledBack | ExecutionStatus::RollbackFailed => {
                self.rollbacks_total.fetch_add(1, Ordering::Relaxed);
                *self.realized_pnl_usd.write() += report.realized_pnl_usd;
                if let Some(inst_id) = matched_live_id {
                    self.record_lease_window_pnl(inst_id, report.realized_pnl_usd);
                }
            }
            ExecutionStatus::RejectedByRisk => {}
        }
        if report.status != ExecutionStatus::RejectedByRisk {
            self.oms.record_execution_attribution(&report);
            self.outbox.enqueue_execution(report, matched_live_id);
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

#[cfg(test)]
mod leverage_tests {
    use super::*;
    use crate::types::{PlannedLeg, Side};

    /// 两腿必须同时命中策略、币对和交易所，租约撤销后拒绝旧合约授权，纯现货不受影响。
    #[test]
    fn all_perp_legs_require_current_grants() {
        let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
        node.fencer.acquire_or_renew(1, i64::MAX);
        let instance = "funding";
        let leg = |exchange, symbol: &str| PlannedLeg {
            exchange,
            symbol: symbol.into(),
            instrument: InstrumentType::Perp,
            leg_index: 0,
            side: Side::Buy,
            expected_price: Decimal::ONE,
            quantity: Decimal::ONE,
        };
        let mut opp = ArbitrageOpportunity {
            id: uuid::Uuid::new_v4(),
            strategy: StrategyKind::FundingRate,
            route_key: "cross_funding:ATOM".into(),
            summary: String::new(),
            gross_edge_bps: Decimal::ZERO,
            estimated_fees_bps: Decimal::ZERO,
            net_edge_bps: Decimal::ZERO,
            notional_usd: Decimal::ONE,
            expected_profit_usd: Decimal::ZERO,
            annualized_yield_pct: None,
            legs: vec![leg(ExchangeId::Binance, "ATOM/USDT"), leg(ExchangeId::Hyperliquid, "ATOM/USDT")],
            detected_at_ms: 0,
        };
        let first = (instance.into(), ExchangeId::Binance, "ATOM/USDT".into());
        let second = (instance.into(), ExchangeId::Hyperliquid, "ATOM/USDT".into());
        node.sync_verified_perps(vec![first.clone()]);
        assert!(!node.permits_perp_entry(instance, &opp));
        node.sync_verified_perps(vec![first, second]);
        assert!(node.permits_perp_entry(instance, &opp));
        assert!(!node.permits_perp_entry("other", &opp));
        opp.legs[1].symbol = "WIF/USDT".into();
        assert!(!node.permits_perp_entry(instance, &opp));
        opp.legs[1].instrument = InstrumentType::Spot;
        assert!(node.permits_perp_entry(instance, &opp));
        node.fencer.fence_immediately();
        assert!(!node.permits_perp_entry(instance, &opp));
        node.fencer.acquire_or_renew(2, i64::MAX);
        node.set_leased_instances(Vec::new());
        assert!(!node.permits_perp_entry(instance, &opp));
        opp.legs[0].instrument = InstrumentType::Spot;
        assert!(node.permits_perp_entry(instance, &opp));
    }

    /// 验证「暂停新单」拦截新开仓且子账户上下文按异步任务隔离路由凭据。
    #[tokio::test]
    async fn pause_new_orders_and_task_local_subaccount_routing_work() {
        let node = WorkerExecutionNode::from_system_config(SystemConfig::paper_sandbox_default());
        node.sync_paused_new_order_instances(HashSet::from(["funding".to_string()]));
        assert!(node.is_lease_new_orders_paused("funding"));
        assert!(!node.is_lease_new_orders_paused("maker"));

        node.credential_vault.sync_sub_accounts(HashMap::from([(
            "bn-sub1".to_string(),
            crate::execution::live::SubAccountCredential {
                account_id: "bn-sub1".to_string(),
                exchange: ExchangeId::Binance,
                is_testnet: false,
                api_key: "sub1-key".to_string(),
                api_secret: "sub1-sec".to_string(),
                passphrase: String::new(),
                clock_offset_ms: 0,
            },
        )]));
        let scoped = HashMap::from([(ExchangeId::Binance, "bn-sub1".to_string())]);
        let (k, is_sub) = node
            .credential_vault
            .with_scoped_accounts(scoped, async {
                (
                    node.credential_vault.get().binance_key,
                    node.credential_vault
                        .has_scoped_subaccount_override(ExchangeId::Binance),
                )
            })
            .await;
        assert_eq!(k.as_deref(), Some("sub1-key"));
        assert!(is_sub);
        assert!(!node
            .credential_vault
            .has_scoped_subaccount_override(ExchangeId::Binance));
    }
}
