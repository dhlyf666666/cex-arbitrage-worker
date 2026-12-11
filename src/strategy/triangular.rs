use std::collections::{HashMap, HashSet};

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{
    ExchangesConfig, SystemConfig, TriangularCycleConfig, TriangularStrategyConfig,
};
use crate::market::store::MarketStore;
use crate::strategy::ArbitrageStrategy;
use crate::types::{
    split_symbol, ArbitrageOpportunity, ExchangeId, InstrumentType, OrderBookSnapshot, PlannedLeg,
    Side, StrategyKind,
};

/// 策略允许的最大盘口陈旧毫秒数。
const MAX_STRATEGY_BOOK_STALENESS_MS: i64 = 12_000;
/// 主流交易所稳定币直兑交易对（如 `USDC/USDT`）保守估算吃单费率（bps）。
const TIER1_STABLE_PAIR_FEE_BPS: Decimal = dec!(1.0);
/// Binance 零手续费稳定币促销币对（如 `FDUSD/USDT`）吃单费率（bps）。
const ZERO_PROMO_STABLE_FEE_BPS: Decimal = dec!(0.0);
/// 稳定币桥梁汇率套利相对普通三币种循环的最低净利门槛系数。
const STABLE_BRIDGE_MIN_PROFIT_RATIO: Decimal = dec!(0.6);

fn is_stablecoin_asset(asset: &str) -> bool {
    matches!(asset, "USDT" | "USDC" | "FDUSD" | "DAI")
}

/// 判断三腿闭环是否为「稳定币桥梁隐含汇率套利」（3 个顶点中至少包含 2 种稳定币，如 `USDT -> USDC -> SOL -> USDT`）。
pub fn is_stablecoin_bridge_cycle(cycle: &TriangularCycleConfig) -> bool {
    let stable_cnt = [
        cycle.quote_asset.as_str(),
        cycle.intermediate_a.as_str(),
        cycle.intermediate_b.as_str(),
    ]
    .into_iter()
    .filter(|a| is_stablecoin_asset(a))
    .count();
    stable_cnt >= 2
}

/// 计算单条现货腿在指定交易所上的实际吃单费率（bps），自动识别稳定币直兑低费/免佣交易对。
fn spot_leg_taker_fee_bps(exchanges: &ExchangesConfig, ex: ExchangeId, symbol: &str) -> Decimal {
    let base_fee_bps = exchanges.get(ex).taker_fee_bps;
    let Some((base, quote)) = split_symbol(symbol) else {
        return base_fee_bps;
    };
    if is_stablecoin_asset(base) && is_stablecoin_asset(quote) {
        return match ex {
            ExchangeId::Binance if base == "FDUSD" || quote == "FDUSD" => ZERO_PROMO_STABLE_FEE_BPS,
            ExchangeId::Binance | ExchangeId::Okx | ExchangeId::Bybit => {
                base_fee_bps.min(TIER1_STABLE_PAIR_FEE_BPS)
            }
            ExchangeId::Astralx | ExchangeId::Hotcoin => base_fee_bps,
        };
    }
    base_fee_bps
}

/// 从可用现货交易对集合自动构建有向图，搜索所有闭合三腿汇率与稳定币桥梁环路 (`Quote -> A -> B -> Quote`)。
pub fn discover_cycles_from_symbols(
    available_symbols: &[String],
    anchor_quotes: &[&str],
) -> Vec<TriangularCycleConfig> {
    let pair_set: HashSet<String> = available_symbols
        .iter()
        .map(|s| s.trim().to_uppercase())
        .collect();
    let mut adjacency: HashMap<String, Vec<String>> = HashMap::new();
    for sym in &pair_set {
        if let Some((base, quote)) = split_symbol(sym) {
            adjacency
                .entry(base.to_string())
                .or_default()
                .push(quote.to_string());
            adjacency
                .entry(quote.to_string())
                .or_default()
                .push(base.to_string());
        }
    }

    let mut seen = HashSet::new();
    let mut cycles = Vec::new();
    for &q in anchor_quotes {
        let quote = q.to_uppercase();
        let Some(neighbors_a) = adjacency.get(&quote) else {
            continue;
        };
        for a in neighbors_a {
            if a == &quote {
                continue;
            }
            let Some(neighbors_b) = adjacency.get(a) else {
                continue;
            };
            for b in neighbors_b {
                if b == &quote || b == a {
                    continue;
                }
                let leg1 = format!("{}/{}", a, quote);
                let leg2 = format!("{}/{}", b, a);
                let leg3 = format!("{}/{}", b, quote);
                if pair_set.contains(&leg1) && pair_set.contains(&leg2) && pair_set.contains(&leg3)
                {
                    let key = format!("{}-{}-{}", quote, a, b);
                    if seen.insert(key.clone()) {
                        cycles.push(TriangularCycleConfig {
                            name: key,
                            quote_asset: quote.clone(),
                            intermediate_a: a.clone(),
                            intermediate_b: b.clone(),
                            leg1_symbol: leg1,
                            leg2_symbol: leg2,
                            leg3_symbol: leg3,
                        });
                    }
                }
            }
        }
    }
    cycles.sort_by(|x, y| x.name.cmp(&y.name));
    cycles
}

/// 三角与稳定币桥梁扫描只读上下文（收敛方法入参 <= 5 个）。
struct CycleEvalContext<'a> {
    cfg: &'a TriangularStrategyConfig,
    store: &'a MarketStore,
    exchanges: &'a ExchangesConfig,
    now_ms: i64,
}

impl<'a> CycleEvalContext<'a> {
    fn fresh_spot_books(
        &self,
        ex: ExchangeId,
        cycle: &TriangularCycleConfig,
    ) -> Option<(
        std::sync::Arc<OrderBookSnapshot>,
        std::sync::Arc<OrderBookSnapshot>,
        std::sync::Arc<OrderBookSnapshot>,
    )> {
        let b1 = self
            .store
            .get_book(ex, &cycle.leg1_symbol, InstrumentType::Spot)?;
        let b2 = self
            .store
            .get_book(ex, &cycle.leg2_symbol, InstrumentType::Spot)?;
        let b3 = self
            .store
            .get_book(ex, &cycle.leg3_symbol, InstrumentType::Spot)?;
        if self.now_ms.saturating_sub(b1.timestamp_ms) > MAX_STRATEGY_BOOK_STALENESS_MS
            || self.now_ms.saturating_sub(b2.timestamp_ms) > MAX_STRATEGY_BOOK_STALENESS_MS
            || self.now_ms.saturating_sub(b3.timestamp_ms) > MAX_STRATEGY_BOOK_STALENESS_MS
        {
            return None;
        }
        Some((b1, b2, b3))
    }

    fn effective_min_profit_bps(&self, is_stable_bridge: bool) -> Decimal {
        if is_stable_bridge {
            (self.cfg.min_net_profit_bps * STABLE_BRIDGE_MIN_PROFIT_RATIO).max(dec!(1.0))
        } else {
            self.cfg.min_net_profit_bps
        }
    }
}

/// 单所三币种汇率闭环 (`tri:`) 与稳定币桥梁隐含汇率 (`stable_bridge:`) 套利评估引擎。
#[derive(Default)]
pub struct TriangularArbitrageStrategy {
    override_cfg: Option<TriangularStrategyConfig>,
}

impl TriangularArbitrageStrategy {
    /// 使用指定静态配置构造三角套利策略实例。
    pub fn new(config: TriangularStrategyConfig) -> Self {
        Self {
            override_cfg: Some(config),
        }
    }

    /// 构造跟随运行时配置热更新的动态三角套利策略实例。
    pub fn dynamic() -> Self {
        Self { override_cfg: None }
    }

    fn evaluate_forward(
        ctx: &CycleEvalContext<'_>,
        ex: ExchangeId,
        cycle: &TriangularCycleConfig,
    ) -> Option<ArbitrageOpportunity> {
        let q0 = ctx.cfg.target_notional_usd;
        let (book1, book2, book3) = ctx.fresh_spot_books(ex, cycle)?;
        let fee1_bps = spot_leg_taker_fee_bps(ctx.exchanges, ex, &cycle.leg1_symbol);
        let fee2_bps = spot_leg_taker_fee_bps(ctx.exchanges, ex, &cycle.leg2_symbol);
        let fee3_bps = spot_leg_taker_fee_bps(ctx.exchanges, ex, &cycle.leg3_symbol);

        let fill1 = book1.vwap_buy_by_quote(q0)?;
        let net_a = fill1.base_qty * (dec!(1) - fee1_bps / dec!(10000));
        let fill2 = book2.vwap_buy_by_quote(net_a)?;
        let net_b = fill2.base_qty * (dec!(1) - fee2_bps / dec!(10000));
        let fill3 = book3.vwap_sell_base(net_b)?;
        let q_final = fill3.quote_qty * (dec!(1) - fee3_bps / dec!(10000));

        let q_gross = fill1.base_qty * (dec!(1) / fill2.avg_price) * fill3.avg_price;
        let gross_edge_bps = ((q_gross - q0) / q0) * dec!(10000);
        let net_profit_usd = q_final - q0;
        let net_edge_bps = (net_profit_usd / q0) * dec!(10000);
        let total_fees_bps = fee1_bps + fee2_bps + fee3_bps;

        let is_bridge = is_stablecoin_bridge_cycle(cycle);
        if net_edge_bps < ctx.effective_min_profit_bps(is_bridge) || net_profit_usd <= Decimal::ZERO
        {
            return None;
        }

        let prefix = if is_bridge { "stable_bridge" } else { "tri" };
        let tag = if is_bridge { "StableFX " } else { "" };
        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Triangular,
            route_key: format!("{}:{}:{}:fwd", prefix, ex.as_str(), cycle.name),
            summary: format!(
                "{}{} [{} -> {} -> {} -> {}] +{:.2} bps net (${:.2})",
                tag,
                ex,
                cycle.quote_asset,
                cycle.intermediate_a,
                cycle.intermediate_b,
                cycle.quote_asset,
                net_edge_bps,
                net_profit_usd
            ),
            gross_edge_bps: gross_edge_bps.round_dp(2),
            estimated_fees_bps: total_fees_bps.round_dp(2),
            net_edge_bps: net_edge_bps.round_dp(2),
            notional_usd: q0.round_dp(2),
            expected_profit_usd: net_profit_usd.round_dp(4),
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ex,
                    symbol: cycle.leg1_symbol.clone(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    expected_price: fill1.avg_price.round_dp(6),
                    quantity: fill1.base_qty.round_dp(6),
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ex,
                    symbol: cycle.leg2_symbol.clone(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    expected_price: fill2.avg_price.round_dp(6),
                    quantity: fill2.base_qty.round_dp(6),
                },
                PlannedLeg {
                    leg_index: 2,
                    exchange: ex,
                    symbol: cycle.leg3_symbol.clone(),
                    instrument: InstrumentType::Spot,
                    side: Side::Sell,
                    expected_price: fill3.avg_price.round_dp(6),
                    quantity: net_b.round_dp(6),
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    fn evaluate_reverse(
        ctx: &CycleEvalContext<'_>,
        ex: ExchangeId,
        cycle: &TriangularCycleConfig,
    ) -> Option<ArbitrageOpportunity> {
        let q0 = ctx.cfg.target_notional_usd;
        let (book1, book2, book3) = ctx.fresh_spot_books(ex, cycle)?;
        let fee3_bps = spot_leg_taker_fee_bps(ctx.exchanges, ex, &cycle.leg3_symbol);
        let fee2_bps = spot_leg_taker_fee_bps(ctx.exchanges, ex, &cycle.leg2_symbol);
        let fee1_bps = spot_leg_taker_fee_bps(ctx.exchanges, ex, &cycle.leg1_symbol);

        let fill1 = book3.vwap_buy_by_quote(q0)?;
        let net_b = fill1.base_qty * (dec!(1) - fee3_bps / dec!(10000));
        let fill2 = book2.vwap_sell_base(net_b)?;
        let net_a = fill2.quote_qty * (dec!(1) - fee2_bps / dec!(10000));
        let fill3 = book1.vwap_sell_base(net_a)?;
        let q_final = fill3.quote_qty * (dec!(1) - fee1_bps / dec!(10000));

        let q_gross = fill1.base_qty * fill2.avg_price * fill3.avg_price;
        let gross_edge_bps = ((q_gross - q0) / q0) * dec!(10000);
        let net_profit_usd = q_final - q0;
        let net_edge_bps = (net_profit_usd / q0) * dec!(10000);
        let total_fees_bps = fee1_bps + fee2_bps + fee3_bps;

        let is_bridge = is_stablecoin_bridge_cycle(cycle);
        if net_edge_bps < ctx.effective_min_profit_bps(is_bridge) || net_profit_usd <= Decimal::ZERO
        {
            return None;
        }

        let prefix = if is_bridge { "stable_bridge" } else { "tri" };
        let tag = if is_bridge { "StableFX " } else { "" };
        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Triangular,
            route_key: format!("{}:{}:{}:rev", prefix, ex.as_str(), cycle.name),
            summary: format!(
                "{}{} [{} -> {} -> {} -> {}] +{:.2} bps net (${:.2})",
                tag,
                ex,
                cycle.quote_asset,
                cycle.intermediate_b,
                cycle.intermediate_a,
                cycle.quote_asset,
                net_edge_bps,
                net_profit_usd
            ),
            gross_edge_bps: gross_edge_bps.round_dp(2),
            estimated_fees_bps: total_fees_bps.round_dp(2),
            net_edge_bps: net_edge_bps.round_dp(2),
            notional_usd: q0.round_dp(2),
            expected_profit_usd: net_profit_usd.round_dp(4),
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ex,
                    symbol: cycle.leg3_symbol.clone(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    expected_price: fill1.avg_price.round_dp(6),
                    quantity: fill1.base_qty.round_dp(6),
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ex,
                    symbol: cycle.leg2_symbol.clone(),
                    instrument: InstrumentType::Spot,
                    side: Side::Sell,
                    expected_price: fill2.avg_price.round_dp(6),
                    quantity: net_b.round_dp(6),
                },
                PlannedLeg {
                    leg_index: 2,
                    exchange: ex,
                    symbol: cycle.leg1_symbol.clone(),
                    instrument: InstrumentType::Spot,
                    side: Side::Sell,
                    expected_price: fill3.avg_price.round_dp(6),
                    quantity: net_a.round_dp(6),
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    /// 评估配置中的全部三角与稳定币桥梁环路。
    pub fn evaluate_with_config(
        cfg: &TriangularStrategyConfig,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cycle_refs: Vec<&TriangularCycleConfig> = cfg.cycles.iter().collect();
        Self::evaluate_for_cycles(cfg, &cycle_refs, store, exchanges, now_ms)
    }

    /// 针对受脏币对触达的三角与稳定币桥梁环路切片执行评估，避免热路径克隆环路配置。
    pub fn evaluate_for_cycles(
        cfg: &TriangularStrategyConfig,
        cycles: &[&TriangularCycleConfig],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let mut opportunities = Vec::new();
        if cfg.target_notional_usd <= Decimal::ZERO {
            return opportunities;
        }
        let ctx = CycleEvalContext {
            cfg,
            store,
            exchanges,
            now_ms,
        };

        for ex in exchanges.enabled_exchanges() {
            for &cycle in cycles {
                if let Some(fwd) = Self::evaluate_forward(&ctx, ex, cycle) {
                    opportunities.push(fwd);
                }
                if let Some(rev) = Self::evaluate_reverse(&ctx, ex, cycle) {
                    opportunities.push(rev);
                }
            }
        }

        opportunities.sort_by_key(|a| std::cmp::Reverse(a.net_edge_bps));
        opportunities
    }

    /// 使用实例默认或覆盖配置执行单次三角扫描。
    pub fn evaluate(
        &self,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let fallback = SystemConfig::default().strategies.triangular;
        let cfg = self.override_cfg.as_ref().unwrap_or(&fallback);
        Self::evaluate_with_config(cfg, store, exchanges, now_ms)
    }
}

impl ArbitrageStrategy for TriangularArbitrageStrategy {
    fn kind(&self) -> StrategyKind {
        StrategyKind::Triangular
    }

    fn evaluate_dynamic(
        &self,
        store: &MarketStore,
        sys_cfg: &SystemConfig,
        _portfolio: Option<&crate::execution::portfolio::AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cfg = self
            .override_cfg
            .as_ref()
            .unwrap_or(&sys_cfg.strategies.triangular);
        Self::evaluate_with_config(cfg, store, &sys_cfg.exchanges, now_ms)
    }
}
