pub mod dislocation;
pub mod funding;
pub mod spatial;
pub mod triangular;

use std::collections::HashSet;
use std::sync::Arc;

use crate::config::{SystemConfig, TriangularCycleConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::strategy::dislocation::DislocationWickSniperStrategy;
use crate::strategy::funding::FundingRateStrategy;
use crate::strategy::spatial::SpatialArbitrageStrategy;
use crate::strategy::triangular::TriangularArbitrageStrategy;
use crate::types::{ArbitrageOpportunity, StrategyKind};

pub trait ArbitrageStrategy: Send + Sync {
    fn kind(&self) -> StrategyKind;
    fn evaluate_dynamic(
        &self,
        store: &MarketStore,
        sys_cfg: &SystemConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity>;
}

#[derive(Clone)]
pub struct StrategyEngine {
    strategies: Arc<Vec<Box<dyn ArbitrageStrategy>>>,
    config_mgr: ConfigManager,
}

impl StrategyEngine {
    pub fn new(config_mgr: ConfigManager) -> Self {
        let strategies: Vec<Box<dyn ArbitrageStrategy>> = vec![
            Box::new(SpatialArbitrageStrategy::dynamic()),
            Box::new(FundingRateStrategy::dynamic()),
            Box::new(TriangularArbitrageStrategy::dynamic()),
            Box::new(DislocationWickSniperStrategy::dynamic()),
        ];

        Self {
            strategies: Arc::new(strategies),
            config_mgr,
        }
    }

    pub fn is_enabled(&self, kind: StrategyKind) -> bool {
        let cfg = self.config_mgr.get();
        match kind {
            StrategyKind::Spatial => cfg.strategies.spatial.enabled,
            StrategyKind::FundingRate => cfg.strategies.funding.enabled,
            StrategyKind::Triangular => cfg.strategies.triangular.enabled,
            StrategyKind::Dislocation => cfg.strategies.dislocation.enabled,
        }
    }

    pub fn set_enabled(&self, kind: StrategyKind, enabled: bool) {
        let _ = self.config_mgr.update_with(true, |cfg| {
            match kind {
                StrategyKind::Spatial => cfg.strategies.spatial.enabled = enabled,
                StrategyKind::FundingRate => cfg.strategies.funding.enabled = enabled,
                StrategyKind::Triangular => cfg.strategies.triangular.enabled = enabled,
                StrategyKind::Dislocation => cfg.strategies.dislocation.enabled = enabled,
            }
            Ok(())
        });
    }

    pub fn enabled_strategies(&self) -> Vec<StrategyKind> {
        let cfg = self.config_mgr.get();
        let mut out = Vec::with_capacity(4);
        if cfg.strategies.spatial.enabled {
            out.push(StrategyKind::Spatial);
        }
        if cfg.strategies.funding.enabled {
            out.push(StrategyKind::FundingRate);
        }
        if cfg.strategies.triangular.enabled {
            out.push(StrategyKind::Triangular);
        }
        if cfg.strategies.dislocation.enabled {
            out.push(StrategyKind::Dislocation);
        }
        out
    }

    pub fn scan_all(&self, store: &MarketStore, now_ms: i64) -> Vec<ArbitrageOpportunity> {
        self.scan_all_with_portfolio(store, None, now_ms)
    }

    pub fn scan_all_with_portfolio(
        &self,
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let sys_cfg = self.config_mgr.get();
        let mut all = Vec::new();
        for strat in self.strategies.iter() {
            let active = match strat.kind() {
                StrategyKind::Spatial => sys_cfg.strategies.spatial.enabled,
                StrategyKind::FundingRate => sys_cfg.strategies.funding.enabled,
                StrategyKind::Triangular => sys_cfg.strategies.triangular.enabled,
                StrategyKind::Dislocation => sys_cfg.strategies.dislocation.enabled,
            };
            if active {
                all.extend(strat.evaluate_dynamic(store, &sys_cfg, portfolio, now_ms));
            }
        }
        all.sort_by_key(|a| std::cmp::Reverse(a.net_edge_bps));
        all
    }

    /// Partitioned O(1) Dirty-Symbol Batch Scanner with `StrategySandboxSupervisor` panic & latency SLA isolation.
    /// Instead of scanning all 500 pairs × 60 strategies, evaluates ONLY the exact dirty symbols drained by this shard!
    pub fn scan_dirty_batch_sandboxed(
        &self,
        dirty_symbols: &[String],
        cluster: &crate::runtime::ClusterRuntime,
        discovered_cycles: &[TriangularCycleConfig],
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> (Vec<ArbitrageOpportunity>, Vec<(String, String)>) {
        let index = &cluster.symbol_index;
        let sandbox = &cluster.sandbox;
        let sys_cfg = self.config_mgr.get();
        let mut all_opps = Vec::new();
        let mut caught_panics: Vec<(String, String)> = Vec::new();
        let mut touched_triangle_indices: HashSet<usize> = HashSet::new();

        let usdt_dirty: Vec<String> = dirty_symbols
            .iter()
            .filter(|s| s.ends_with("/USDT"))
            .cloned()
            .collect();

        for sym in dirty_symbols {
            if let Some(route) = index.lookup(sym) {
                for &t_idx in &route.triangle_indices {
                    touched_triangle_indices.insert(t_idx);
                }
            }
        }

        if !usdt_dirty.is_empty() {
            if sys_cfg.strategies.spatial.enabled {
                let mut sub_cfg = sys_cfg.strategies.spatial.clone();
                sub_cfg.symbols = usdt_dirty.clone();
                match sandbox.execute_isolated("core-spatial", "Cross-CEX Spatial Engine", || {
                    SpatialArbitrageStrategy::evaluate_with_config(
                        &sub_cfg,
                        store,
                        &sys_cfg.exchanges,
                        portfolio,
                        now_ms,
                    )
                }) {
                    Ok(Some(v)) => all_opps.extend(v),
                    Ok(None) => {}
                    Err(e) => caught_panics.push(("core-spatial".to_string(), e)),
                }
            }

            if sys_cfg.strategies.funding.enabled {
                let mut sub_cfg = sys_cfg.strategies.funding.clone();
                sub_cfg.symbols = usdt_dirty.clone();
                match sandbox.execute_isolated("core-funding", "Spot-Perp Funding Engine", || {
                    FundingRateStrategy::evaluate_with_config(
                        &sub_cfg,
                        store,
                        &sys_cfg.exchanges,
                        now_ms,
                    )
                }) {
                    Ok(Some(v)) => all_opps.extend(v),
                    Ok(None) => {}
                    Err(e) => caught_panics.push(("core-funding".to_string(), e)),
                }
            }

            if sys_cfg.strategies.dislocation.enabled {
                match sandbox.execute_isolated(
                    "core-dislocation-sniper",
                    "Dislocation & Wick Sniper Engine",
                    || {
                        DislocationWickSniperStrategy::evaluate_for_symbols(
                            &sys_cfg.strategies.dislocation,
                            &usdt_dirty,
                            store,
                            &sys_cfg.exchanges,
                            portfolio,
                            now_ms,
                        )
                    },
                ) {
                    Ok(Some(v)) => all_opps.extend(v),
                    Ok(None) => {}
                    Err(e) => caught_panics.push(("core-dislocation-sniper".to_string(), e)),
                }
            }
        }

        if sys_cfg.strategies.triangular.enabled && !touched_triangle_indices.is_empty() {
            let active_cycles: Vec<TriangularCycleConfig> = touched_triangle_indices
                .into_iter()
                .filter_map(|idx| discovered_cycles.get(idx).cloned())
                .collect();
            if !active_cycles.is_empty() {
                let mut tri_cfg = sys_cfg.strategies.triangular.clone();
                tri_cfg.cycles = active_cycles;
                match sandbox.execute_isolated(
                    "core-triangular",
                    "Auto-Graph Triangular Engine",
                    || {
                        TriangularArbitrageStrategy::evaluate_with_config(
                            &tri_cfg,
                            store,
                            &sys_cfg.exchanges,
                            now_ms,
                        )
                    },
                ) {
                    Ok(Some(v)) => all_opps.extend(v),
                    Ok(None) => {}
                    Err(e) => caught_panics.push(("core-triangular".to_string(), e)),
                }
            }
        }

        all_opps.sort_by_key(|a| std::cmp::Reverse(a.net_edge_bps));
        (all_opps, caught_panics)
    }
}
