use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use anyhow::Result;
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::error;

/// 交易所返回 401 / -2015 等确定性鉴权或 IP 白名单拒绝后的自动冷却时长（5 分钟），避免单腿反复成交回滚白亏手续费。
const AUTH_ERROR_COOLDOWN_MS: i64 = 300_000;

use crate::catalog::InstrumentCatalog;
use crate::config::{ExecutionMode, RiskConfig, SystemConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{
    split_symbol, ArbitrageOpportunity, ExchangeId, InstrumentType, Side, StrategyKind,
};

#[derive(Debug, Error, Clone, Serialize, Deserialize)]
pub enum RiskRejectionReason {
    #[error("Circuit breaker active: {0}")]
    CircuitBreakerTripped(String),
    #[error("Venue '{0}' is isolated by Venue Isolation Shield")]
    VenueIsolated(String),
    #[error("Route '{0}' is in cooldown window")]
    RouteInCooldown(String),
    #[error("Order notional ${actual} exceeds limit ${limit}")]
    MaxNotionalExceeded { actual: Decimal, limit: Decimal },
    #[error("Total exposure ${projected} exceeds limit ${limit}")]
    MaxExposureExceeded { projected: Decimal, limit: Decimal },
    #[error("Orderbook stale on {exchange} {symbol} ({age_ms}ms > {max_ms}ms)")]
    StaleMarketData {
        exchange: String,
        symbol: String,
        age_ms: i64,
        max_ms: i64,
    },
    #[error(
        "Black-Swan Shield [Suspicious Spread / Frozen Wallet] on {symbol} ({spread_bps} bps): {reason}"
    )]
    SuspiciousSpreadTrap {
        symbol: String,
        spread_bps: Decimal,
        reason: String,
    },
    #[error(
        "Black-Swan Shield [Stablecoin Depeg] on {pair}: mid={mid_price} ({deviation_bps} bps > {max_bps} bps)"
    )]
    StablecoinDepegDetected {
        pair: String,
        mid_price: Decimal,
        deviation_bps: Decimal,
        max_bps: Decimal,
    },
    #[error(
        "Black-Swan Shield [Volatility Toxicity]: {current_bps_per_sec} bps/s exceeds {max_bps_per_sec} bps/s"
    )]
    VolatilityToxicityHigh {
        current_bps_per_sec: Decimal,
        max_bps_per_sec: Decimal,
    },
    #[error(
        "Insufficient {asset} balance on {exchange}: required {required}, available {available}"
    )]
    InsufficientBalance {
        exchange: String,
        asset: String,
        required: Decimal,
        available: Decimal,
    },
    #[error("Non-positive net expected profit (${0})")]
    NonPositiveProfit(Decimal),
}

/// Hard Risk Ceilings & Black-Swan Shield thresholds governed exclusively by `RiskOfficer` / `SuperAdmin`.
/// `QuantOperator` cannot raise operational `RiskConfig` values above these ceilings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MasterRiskCeiling {
    pub ceiling_max_order_usd: Decimal,
    pub ceiling_max_exposure_usd: Decimal,
    pub ceiling_max_daily_drawdown_usd: Decimal,
    /// Shield 1: Rejects spatial spreads wider than rational threshold (suspended-wallet trap protection)
    pub max_rational_spread_bps: Decimal,
    /// Shield 2: Blocks trading when USDC/USDT or FDUSD/USDT deviates from 1.0000 beyond threshold
    pub max_stablecoin_depeg_bps: Decimal,
    /// Shield 3: Cancels Maker orders & halts Taker entry during flash-crash volatility spikes
    pub max_volatility_bps_per_sec: Decimal,
}

impl Default for MasterRiskCeiling {
    fn default() -> Self {
        Self {
            ceiling_max_order_usd: dec!(25000),
            ceiling_max_exposure_usd: dec!(150000),
            ceiling_max_daily_drawdown_usd: dec!(2500),
            max_rational_spread_bps: dec!(150),
            max_stablecoin_depeg_bps: dec!(35),
            max_volatility_bps_per_sec: dec!(85),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskEventLog {
    pub timestamp_ms: i64,
    pub route_key: String,
    pub strategy: StrategyKind,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskStatusSnapshot {
    pub circuit_breaker_active: bool,
    pub circuit_breaker_reason: Option<String>,
    pub consecutive_failures: u32,
    pub max_consecutive_failures: u32,
    pub max_order_notional_usd: Decimal,
    pub max_total_exposure_usd: Decimal,
    pub max_book_staleness_ms: i64,
    pub cooldown_ms_per_route: i64,
    pub simulated_leg_failure_rate: f64,
    pub master_ceiling: MasterRiskCeiling,
    pub isolated_venues: Vec<ExchangeId>,
    pub stablecoin_peg_healthy: bool,
    pub usdc_usdt_peg: Decimal,
    pub fdusd_usdt_peg: Decimal,
    pub current_volatility_bps_per_sec: Decimal,
    pub total_rejected_count: u64,
    pub recent_rejections: Vec<RiskEventLog>,
}

struct RiskState {
    circuit_breaker_active: bool,
    circuit_breaker_reason: Option<String>,
    consecutive_failures: u32,
    route_last_exec_ms: HashMap<String, i64>,
    isolated_venues: BTreeSet<ExchangeId>,
    auth_cooldown_until_ms: HashMap<ExchangeId, i64>,
    current_volatility_bps_per_sec: Decimal,
    total_rejected_count: u64,
    recent_rejections: VecDeque<RiskEventLog>,
}

#[derive(Clone)]
pub struct RiskEngine {
    config_mgr: ConfigManager,
    catalog: Option<InstrumentCatalog>,
    master_ceiling: Arc<RwLock<MasterRiskCeiling>>,
    state: Arc<Mutex<RiskState>>,
}

impl RiskEngine {
    pub fn new_with_manager(config_mgr: ConfigManager) -> Self {
        Self::new_with_manager_and_catalog(config_mgr, None)
    }

    pub fn new_with_manager_and_catalog(
        config_mgr: ConfigManager,
        catalog: Option<InstrumentCatalog>,
    ) -> Self {
        Self {
            config_mgr,
            catalog,
            master_ceiling: Arc::new(RwLock::new(MasterRiskCeiling::default())),
            state: Arc::new(Mutex::new(RiskState {
                circuit_breaker_active: false,
                circuit_breaker_reason: None,
                consecutive_failures: 0,
                route_last_exec_ms: HashMap::new(),
                isolated_venues: BTreeSet::new(),
                auth_cooldown_until_ms: HashMap::new(),
                current_volatility_bps_per_sec: dec!(4.2),
                total_rejected_count: 0,
                recent_rejections: VecDeque::with_capacity(64),
            })),
        }
    }

    pub fn new(config: RiskConfig, execution_mode: ExecutionMode) -> Self {
        let sys = SystemConfig {
            risk: config,
            execution_mode,
            ..Default::default()
        };
        Self::new_with_manager(ConfigManager::new(sys, None))
    }

    pub fn master_ceiling(&self) -> MasterRiskCeiling {
        self.master_ceiling.read().clone()
    }

    pub fn update_master_ceiling(&self, next: MasterRiskCeiling) -> Result<MasterRiskCeiling> {
        if next.ceiling_max_order_usd <= Decimal::ZERO
            || next.ceiling_max_exposure_usd < next.ceiling_max_order_usd
            || next.ceiling_max_daily_drawdown_usd <= Decimal::ZERO
        {
            anyhow::bail!("Invalid MasterRiskCeiling bounds");
        }
        *self.master_ceiling.write() = next.clone();
        Ok(next)
    }

    /// Enforces that operational `RiskConfig` edits (e.g. by a `QuantOperator`) never exceed
    /// the hard ceilings established by the `RiskOfficer`.
    pub fn enforce_ceiling_on_risk_config(&self, candidate: &RiskConfig) -> Result<()> {
        let c = self.master_ceiling.read();
        if candidate.max_order_notional_usd > c.ceiling_max_order_usd {
            anyhow::bail!(
                "RBAC Risk Ceiling violation: max_order_notional_usd (${}) exceeds RiskOfficer ceiling (${})",
                candidate.max_order_notional_usd,
                c.ceiling_max_order_usd
            );
        }
        if candidate.max_total_exposure_usd > c.ceiling_max_exposure_usd {
            anyhow::bail!(
                "RBAC Risk Ceiling violation: max_total_exposure_usd (${}) exceeds RiskOfficer ceiling (${})",
                candidate.max_total_exposure_usd,
                c.ceiling_max_exposure_usd
            );
        }
        if candidate.max_daily_drawdown_usd > c.ceiling_max_daily_drawdown_usd {
            anyhow::bail!(
                "RBAC Risk Ceiling violation: max_daily_drawdown_usd (${}) exceeds RiskOfficer ceiling (${})",
                candidate.max_daily_drawdown_usd,
                c.ceiling_max_daily_drawdown_usd
            );
        }
        Ok(())
    }

    pub fn set_venue_isolated(&self, exchange: ExchangeId, isolated: bool) {
        let mut guard = self.state.lock();
        if isolated {
            guard.isolated_venues.insert(exchange);
        } else {
            guard.isolated_venues.remove(&exchange);
        }
    }

    pub fn set_volatility_bps_per_sec(&self, bps_per_sec: Decimal) {
        self.state.lock().current_volatility_bps_per_sec = bps_per_sec.max(Decimal::ZERO);
    }

    pub fn validate_opportunity(
        &self,
        opp: &ArbitrageOpportunity,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        let sys_cfg = self.config_mgr.get();
        let res = self.validate_inner(&sys_cfg, opp, store, portfolio, now_ms);
        if let Err(ref reason) = res {
            if !matches!(reason, RiskRejectionReason::RouteInCooldown(_)) {
                let mut guard = self.state.lock();
                guard.total_rejected_count += 1;
                if guard.recent_rejections.len() >= 50 {
                    guard.recent_rejections.pop_back();
                }
                guard.recent_rejections.push_front(RiskEventLog {
                    timestamp_ms: now_ms,
                    route_key: opp.route_key.clone(),
                    strategy: opp.strategy,
                    reason: reason.to_string(),
                });
            }
        }
        res
    }

    /// 计算一线主流交易所（Binance / OKX / Bybit）新鲜且点差健康的稳定币现货盘口中位数价格，过滤过期或流动性异常的孤立报价。
    fn compute_tier1_stablecoin_median(
        store: &MarketStore,
        pair: &str,
        now_ms: i64,
        max_staleness_ms: i64,
    ) -> Option<Decimal> {
        const PEG_ANCHOR_EXCHANGES: [ExchangeId; 3] =
            [ExchangeId::Binance, ExchangeId::Okx, ExchangeId::Bybit];
        const MAX_VALID_PEG_BOOK_SPREAD_BPS: Decimal = dec!(120);
        let mut mids = Vec::with_capacity(3);
        for ex in PEG_ANCHOR_EXCHANGES {
            let Some(book) = store.get_book(ex, pair, InstrumentType::Spot) else {
                continue;
            };
            let is_sim = book.source == crate::types::FeedSource::Simulated;
            if !is_sim && now_ms.saturating_sub(book.timestamp_ms) > max_staleness_ms {
                continue;
            }
            if book
                .spread_bps()
                .is_some_and(|sp| sp < Decimal::ZERO || sp > MAX_VALID_PEG_BOOK_SPREAD_BPS)
            {
                continue;
            }
            if let Some(mid) = book.mid_price().filter(|m| *m > Decimal::ZERO) {
                mids.push(mid);
            }
        }
        if mids.is_empty() {
            return None;
        }
        mids.sort();
        Some(mids[mids.len() / 2])
    }

    /// 仅基于头部主流交易所（Binance / OKX / Bybit）新鲜现货中位数校验稳定币锚定状态，杜绝单一小所或过期异常挂单（如 1.05）误触发全局黑天鹅拦截。
    fn check_stablecoin_pegs(
        &self,
        store: &MarketStore,
        max_depeg_bps: Decimal,
        now_ms: i64,
        max_staleness_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        for pair in ["USDC/USDT", "FDUSD/USDT"] {
            if let Some(mid) =
                Self::compute_tier1_stablecoin_median(store, pair, now_ms, max_staleness_ms)
            {
                let dev_bps = ((mid - dec!(1)).abs() * dec!(10000)).round_dp(2);
                if dev_bps > max_depeg_bps {
                    return Err(RiskRejectionReason::StablecoinDepegDetected {
                        pair: pair.to_string(),
                        mid_price: mid.round_dp(4),
                        deviation_bps: dev_bps,
                        max_bps: max_depeg_bps,
                    });
                }
            }
        }
        Ok(())
    }

    fn validate_inner(
        &self,
        sys_cfg: &SystemConfig,
        opp: &ArbitrageOpportunity,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
        now_ms: i64,
    ) -> Result<(), RiskRejectionReason> {
        let risk_cfg = &sys_cfg.risk;
        let ceiling = self.master_ceiling.read().clone();

        let manual_vol = {
            let guard = self.state.lock();
            if guard.circuit_breaker_active {
                return Err(RiskRejectionReason::CircuitBreakerTripped(
                    guard
                        .circuit_breaker_reason
                        .clone()
                        .unwrap_or_else(|| "Manual kill-switch".to_string()),
                ));
            }

            // Shield 4: Per-Venue Isolation & Auth/Whitelist Cooldown check
            for leg in &opp.legs {
                if guard.isolated_venues.contains(&leg.exchange) {
                    return Err(RiskRejectionReason::VenueIsolated(leg.exchange.to_string()));
                }
                if let Some(&until_ms) = guard.auth_cooldown_until_ms.get(&leg.exchange) {
                    if now_ms < until_ms {
                        let rem_secs = (until_ms - now_ms) / 1000;
                        return Err(RiskRejectionReason::VenueIsolated(format!(
                            "{} auth/whitelist cooldown ({}s left)",
                            leg.exchange, rem_secs
                        )));
                    }
                }
            }

            if let Some(&last_ms) = guard.route_last_exec_ms.get(&opp.route_key) {
                if now_ms - last_ms < risk_cfg.cooldown_ms_per_route {
                    return Err(RiskRejectionReason::RouteInCooldown(opp.route_key.clone()));
                }
            }
            guard.current_volatility_bps_per_sec
        };

        let live_vol = store
            .peak_anchor_velocity_bps_per_sec(now_ms)
            .unwrap_or(Decimal::ZERO);
        let current_vol = manual_vol.max(live_vol);
        if live_vol > Decimal::ZERO {
            self.state.lock().current_volatility_bps_per_sec = live_vol;
        }

        // Shield 3: Volatility & Adverse Toxic Flow Shield
        if current_vol > ceiling.max_volatility_bps_per_sec {
            return Err(RiskRejectionReason::VolatilityToxicityHigh {
                current_bps_per_sec: current_vol,
                max_bps_per_sec: ceiling.max_volatility_bps_per_sec,
            });
        }
        if matches!(opp.strategy, StrategyKind::Spatial | StrategyKind::Dislocation)
            && !opp.route_key.starts_with("quant_")
        {
            for leg in &opp.legs {
                if let Some(jump_bps) =
                    store.detect_adverse_toxic_jump(leg.exchange, &leg.symbol, leg.side, now_ms)
                {
                    return Err(RiskRejectionReason::VolatilityToxicityHigh {
                        current_bps_per_sec: (jump_bps * dec!(4)).max(ceiling.max_volatility_bps_per_sec + dec!(1)),
                        max_bps_per_sec: ceiling.max_volatility_bps_per_sec,
                    });
                }
            }
        }

        // Shield 2: Stablecoin Depeg Shield (USDC/USDT & FDUSD/USDT parity guard)
        self.check_stablecoin_pegs(
            store,
            ceiling.max_stablecoin_depeg_bps,
            now_ms,
            risk_cfg.max_book_staleness_ms,
        )?;

        // Shield 1: Suspended-Wallet & Rational Spread Ceiling Shield
        if opp.strategy == StrategyKind::Spatial {
            if opp.gross_edge_bps > ceiling.max_rational_spread_bps {
                let sym = opp
                    .legs
                    .first()
                    .map(|l| l.symbol.clone())
                    .unwrap_or_default();
                return Err(RiskRejectionReason::SuspiciousSpreadTrap {
                    symbol: sym,
                    spread_bps: opp.gross_edge_bps,
                    reason: format!(
                        "Gross spread {} bps exceeds rational CEX cap {} bps (likely frozen wallet or isolated ticker)",
                        opp.gross_edge_bps, ceiling.max_rational_spread_bps
                    ),
                });
            }
            if let Some(ref cat) = self.catalog {
                for leg in &opp.legs {
                    if let Some(diag) =
                        cat.leg_wallet_diagnosis(leg.exchange, &leg.symbol, leg.instrument)
                    {
                        return Err(RiskRejectionReason::SuspiciousSpreadTrap {
                            symbol: leg.symbol.clone(),
                            spread_bps: opp.gross_edge_bps,
                            reason: format!(
                                "Wallet transfer suspended on {} for {} ({})",
                                leg.exchange, leg.symbol, diag
                            ),
                        });
                    }
                }
            }
        } else if opp.strategy == StrategyKind::Dislocation {
            // Dedicated 6th-Strategy Dislocation Iron Rules:
            // 1) Block catastrophic >max_dislocation_bps drops (token mint exploit / venue insolvency trap)
            let max_disloc = sys_cfg.strategies.dislocation.max_dislocation_bps;
            if opp.gross_edge_bps > max_disloc {
                let sym = opp
                    .legs
                    .first()
                    .map(|l| l.symbol.clone())
                    .unwrap_or_default();
                return Err(RiskRejectionReason::SuspiciousSpreadTrap {
                    symbol: sym,
                    spread_bps: opp.gross_edge_bps,
                    reason: format!(
                        "Dislocation {} bps exceeds exploit safety cap {} bps (possible smart-contract exploit or insolvency)",
                        opp.gross_edge_bps, max_disloc
                    ),
                });
            }
            // 2) Mandatory Open-Wallet Check: NEVER snipe on a venue whose base/quote coin deposits/withdrawals are frozen!
            if let Some(ref cat) = self.catalog {
                for leg in &opp.legs {
                    if let Some(diag) =
                        cat.leg_wallet_diagnosis(leg.exchange, &leg.symbol, leg.instrument)
                    {
                        return Err(RiskRejectionReason::SuspiciousSpreadTrap {
                            symbol: leg.symbol.clone(),
                            spread_bps: opp.gross_edge_bps,
                            reason: format!(
                                "Dislocation Sniper blocked: Wallet transfer suspended on {} for {} ({})",
                                leg.exchange, leg.symbol, diag
                            ),
                        });
                    }
                }
            }
        } else if opp.strategy == StrategyKind::FundingRate {
            if let Some(ref cat) = self.catalog {
                for leg in &opp.legs {
                    if let Some(diag) =
                        cat.leg_wallet_diagnosis(leg.exchange, &leg.symbol, leg.instrument)
                    {
                        return Err(RiskRejectionReason::SuspiciousSpreadTrap {
                            symbol: leg.symbol.clone(),
                            spread_bps: opp.gross_edge_bps,
                            reason: format!(
                                "Funding Carry blocked: Wallet transfer suspended on {} for {} ({})",
                                leg.exchange, leg.symbol, diag
                            ),
                        });
                    }
                }
            }
        }

        if opp.expected_profit_usd <= Decimal::ZERO || opp.net_edge_bps <= Decimal::ZERO {
            return Err(RiskRejectionReason::NonPositiveProfit(
                opp.expected_profit_usd,
            ));
        }

        let effective_max_order = risk_cfg
            .max_order_notional_usd
            .min(ceiling.ceiling_max_order_usd);
        if opp.notional_usd > effective_max_order {
            return Err(RiskRejectionReason::MaxNotionalExceeded {
                actual: opp.notional_usd,
                limit: effective_max_order,
            });
        }

        let effective_max_exp = risk_cfg
            .max_total_exposure_usd
            .min(ceiling.ceiling_max_exposure_usd);
        let current_exposure = portfolio.total_perp_exposure_usd(store);
        let has_perp_leg = opp
            .legs
            .iter()
            .any(|l| l.instrument == InstrumentType::Perp);
        let added_exposure = if opp.strategy == StrategyKind::FundingRate || has_perp_leg {
            opp.notional_usd
        } else {
            Decimal::ZERO
        };
        if current_exposure + added_exposure > effective_max_exp {
            return Err(RiskRejectionReason::MaxExposureExceeded {
                projected: (current_exposure + added_exposure).round_dp(2),
                limit: effective_max_exp,
            });
        }

        let is_funding = opp.strategy == StrategyKind::FundingRate;
        for leg in &opp.legs {
            if let Err((age_ms, max_ms)) = store.validate_leg_freshness(
                leg.exchange,
                &leg.symbol,
                leg.instrument,
                now_ms,
                is_funding,
                risk_cfg.max_book_staleness_ms,
            ) {
                return Err(RiskRejectionReason::StaleMarketData {
                    exchange: leg.exchange.to_string(),
                    symbol: leg.symbol.clone(),
                    age_ms,
                    max_ms,
                });
            }
        }

        if sys_cfg.execution_mode == ExecutionMode::Paper {
            match opp.strategy {
                StrategyKind::Triangular => {
                    if let Some(first_leg) = opp.legs.first() {
                        if let Some((_, quote)) = split_symbol(&first_leg.symbol) {
                            let required =
                                (first_leg.quantity * first_leg.expected_price * dec!(1.005))
                                    .round_dp(4);
                            let avail = portfolio.spot_balance(first_leg.exchange, quote);
                            if avail < required {
                                return Err(RiskRejectionReason::InsufficientBalance {
                                    exchange: first_leg.exchange.to_string(),
                                    asset: quote.to_string(),
                                    required,
                                    available: avail.round_dp(4),
                                });
                            }
                        }
                    }
                }
                StrategyKind::Spatial | StrategyKind::FundingRate | StrategyKind::Dislocation => {
                    for leg in &opp.legs {
                        let Some((base, quote)) = split_symbol(&leg.symbol) else {
                            continue;
                        };
                        match (leg.instrument, leg.side) {
                            (InstrumentType::Spot, Side::Buy) => {
                                let required =
                                    (leg.quantity * leg.expected_price * dec!(1.005)).round_dp(4);
                                let avail = portfolio.spot_balance(leg.exchange, quote);
                                if avail < required {
                                    return Err(RiskRejectionReason::InsufficientBalance {
                                        exchange: leg.exchange.to_string(),
                                        asset: quote.to_string(),
                                        required,
                                        available: avail.round_dp(4),
                                    });
                                }
                            }
                            (InstrumentType::Spot, Side::Sell) => {
                                let required = leg.quantity;
                                let avail = portfolio.spot_balance(leg.exchange, base);
                                if avail < required {
                                    return Err(RiskRejectionReason::InsufficientBalance {
                                        exchange: leg.exchange.to_string(),
                                        asset: base.to_string(),
                                        required,
                                        available: avail.round_dp(6),
                                    });
                                }
                            }
                            (InstrumentType::Perp, _) => {
                                let required_margin =
                                    (leg.quantity * leg.expected_price * dec!(0.25)).round_dp(2);
                                let avail = portfolio.spot_balance(leg.exchange, "USDT");
                                if avail < required_margin {
                                    return Err(RiskRejectionReason::InsufficientBalance {
                                        exchange: leg.exchange.to_string(),
                                        asset: "USDT (Perp Margin)".to_string(),
                                        required: required_margin,
                                        available: avail.round_dp(2),
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }

        self.state
            .lock()
            .route_last_exec_ms
            .insert(opp.route_key.clone(), now_ms);

        Ok(())
    }

    pub fn record_execution_success(&self) {
        let mut guard = self.state.lock();
        guard.consecutive_failures = 0;
    }

    pub fn record_execution_failure(&self, reason: &str) {
        let max_fails = self.config_mgr.get().risk.max_consecutive_failures;
        let mut guard = self.state.lock();
        guard.consecutive_failures += 1;
        if guard.consecutive_failures >= max_fails {
            guard.circuit_breaker_active = true;
            guard.circuit_breaker_reason = Some(format!(
                "Auto-tripped after {} consecutive leg/rollback failures (last: {})",
                guard.consecutive_failures, reason
            ));
        }
    }

    pub fn trip_circuit_breaker(&self, reason: impl Into<String>) {
        let mut guard = self.state.lock();
        guard.circuit_breaker_active = true;
        guard.circuit_breaker_reason = Some(reason.into());
    }

    /// 检测到交易所返回 401 / -2015 / Unauthorized 等鉴权或 IP 白名单拒绝错误时，自动隔离该交易所 5 分钟，防止单腿反复成交回滚亏手续费。
    pub fn record_venue_auth_failure(&self, exchange: ExchangeId, err_msg: &str) {
        let lower = err_msg.to_lowercase();
        let is_auth_err = lower.contains("-2015")
            || lower.contains("401 unauthorized")
            || lower.contains("\"status\":401")
            || lower.contains("invalid api-key")
            || lower.contains("invalid signature")
            || lower.contains("403 forbidden");
        if !is_auth_err {
            return;
        }
        let until_ms = Utc::now().timestamp_millis() + AUTH_ERROR_COOLDOWN_MS;
        self.state
            .lock()
            .auth_cooldown_until_ms
            .insert(exchange, until_ms);
        error!(
            exchange = %exchange,
            cooldown_secs = AUTH_ERROR_COOLDOWN_MS / 1000,
            error = %err_msg,
            "触发交易所鉴权/白名单自动熔断：已暂停该交易所实盘下单，避免单腿回滚持续亏损手续费"
        );
    }

    pub fn reset_circuit_breaker(&self) {
        let mut guard = self.state.lock();
        guard.circuit_breaker_active = false;
        guard.circuit_breaker_reason = None;
        guard.consecutive_failures = 0;
        guard.auth_cooldown_until_ms.clear();
    }

    pub fn is_circuit_breaker_active(&self) -> bool {
        self.state.lock().circuit_breaker_active
    }

    pub fn status_snapshot(&self) -> RiskStatusSnapshot {
        self.status_snapshot_with_store(None)
    }

    pub fn status_snapshot_with_store(
        &self,
        store_opt: Option<&MarketStore>,
    ) -> RiskStatusSnapshot {
        let risk_cfg = self.config_mgr.get().risk;
        let ceiling = self.master_ceiling.read().clone();
        let guard = self.state.lock();

        let (usdc_peg, fdusd_peg, peg_ok) = if let Some(st) = store_opt {
            let now_ms = Self::now_ms();
            let usdc = Self::compute_tier1_stablecoin_median(
                st,
                "USDC/USDT",
                now_ms,
                risk_cfg.max_book_staleness_ms,
            )
            .unwrap_or(dec!(1.0000));
            let fdusd = Self::compute_tier1_stablecoin_median(
                st,
                "FDUSD/USDT",
                now_ms,
                risk_cfg.max_book_staleness_ms,
            )
            .unwrap_or(dec!(1.0000));
            let ok = ((usdc - dec!(1)).abs() * dec!(10000)) <= ceiling.max_stablecoin_depeg_bps
                && ((fdusd - dec!(1)).abs() * dec!(10000)) <= ceiling.max_stablecoin_depeg_bps;
            (usdc.round_dp(4), fdusd.round_dp(4), ok)
        } else {
            (dec!(1.0000), dec!(1.0000), true)
        };

        RiskStatusSnapshot {
            circuit_breaker_active: guard.circuit_breaker_active,
            circuit_breaker_reason: guard.circuit_breaker_reason.clone(),
            consecutive_failures: guard.consecutive_failures,
            max_consecutive_failures: risk_cfg.max_consecutive_failures,
            max_order_notional_usd: risk_cfg.max_order_notional_usd,
            max_total_exposure_usd: risk_cfg.max_total_exposure_usd,
            max_book_staleness_ms: risk_cfg.max_book_staleness_ms,
            cooldown_ms_per_route: risk_cfg.cooldown_ms_per_route,
            simulated_leg_failure_rate: risk_cfg.simulated_leg_failure_rate,
            master_ceiling: ceiling,
            isolated_venues: guard.isolated_venues.iter().copied().collect(),
            stablecoin_peg_healthy: peg_ok,
            usdc_usdt_peg: usdc_peg,
            fdusd_usdt_peg: fdusd_peg,
            current_volatility_bps_per_sec: guard.current_volatility_bps_per_sec,
            total_rejected_count: guard.total_rejected_count,
            recent_rejections: guard.recent_rejections.iter().cloned().collect(),
        }
    }

    pub fn clear_cooldown(&self) {
        self.state.lock().route_last_exec_ms.clear();
    }

    pub fn now_ms() -> i64 {
        Utc::now().timestamp_millis()
    }
}
