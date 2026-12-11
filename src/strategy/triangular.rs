use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{
    ExchangesConfig, SystemConfig, TriangularCycleConfig, TriangularStrategyConfig,
};
use crate::market::store::MarketStore;
use crate::strategy::ArbitrageStrategy;
use crate::types::{
    ArbitrageOpportunity, ExchangeId, InstrumentType, PlannedLeg, Side, StrategyKind,
};

const MAX_STRATEGY_BOOK_STALENESS_MS: i64 = 12_000;

#[derive(Default)]
pub struct TriangularArbitrageStrategy {
    override_cfg: Option<TriangularStrategyConfig>,
}

impl TriangularArbitrageStrategy {
    pub fn new(config: TriangularStrategyConfig) -> Self {
        Self {
            override_cfg: Some(config),
        }
    }

    pub fn dynamic() -> Self {
        Self { override_cfg: None }
    }

    fn evaluate_forward(
        cfg: &TriangularStrategyConfig,
        ex: ExchangeId,
        cycle: &TriangularCycleConfig,
        store: &MarketStore,
        fee_rate: Decimal,
        fee_bps: Decimal,
        now_ms: i64,
    ) -> Option<ArbitrageOpportunity> {
        let q0 = cfg.target_notional_usd;
        let book1 = store.get_book(ex, &cycle.leg1_symbol, InstrumentType::Spot)?;
        let book2 = store.get_book(ex, &cycle.leg2_symbol, InstrumentType::Spot)?;
        let book3 = store.get_book(ex, &cycle.leg3_symbol, InstrumentType::Spot)?;
        if now_ms.saturating_sub(book1.timestamp_ms) > MAX_STRATEGY_BOOK_STALENESS_MS
            || now_ms.saturating_sub(book2.timestamp_ms) > MAX_STRATEGY_BOOK_STALENESS_MS
            || now_ms.saturating_sub(book3.timestamp_ms) > MAX_STRATEGY_BOOK_STALENESS_MS
        {
            return None;
        }

        let fill1 = book1.vwap_buy_by_quote(q0)?;
        let net_a = fill1.base_qty * (dec!(1) - fee_rate);

        let fill2 = book2.vwap_buy_by_quote(net_a)?;
        let net_b = fill2.base_qty * (dec!(1) - fee_rate);

        let fill3 = book3.vwap_sell_base(net_b)?;
        let q_final = fill3.quote_qty * (dec!(1) - fee_rate);

        let q_gross = fill1.base_qty * (dec!(1) / fill2.avg_price) * fill3.avg_price;
        let gross_edge_bps = ((q_gross - q0) / q0) * dec!(10000);
        let net_profit_usd = q_final - q0;
        let net_edge_bps = (net_profit_usd / q0) * dec!(10000);
        let total_fees_bps = fee_bps * dec!(3);

        if net_edge_bps < cfg.min_net_profit_bps || net_profit_usd <= Decimal::ZERO {
            return None;
        }

        let route_key = format!("tri:{}:{}:fwd", ex.as_str(), cycle.name);
        let summary = format!(
            "{} [{} -> {} -> {} -> {}] +{:.2} bps net (${:.2})",
            ex,
            cycle.quote_asset,
            cycle.intermediate_a,
            cycle.intermediate_b,
            cycle.quote_asset,
            net_edge_bps,
            net_profit_usd
        );

        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Triangular,
            route_key,
            summary,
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
            detected_at_ms: now_ms,
        })
    }

    fn evaluate_reverse(
        cfg: &TriangularStrategyConfig,
        ex: ExchangeId,
        cycle: &TriangularCycleConfig,
        store: &MarketStore,
        fee_rate: Decimal,
        fee_bps: Decimal,
        now_ms: i64,
    ) -> Option<ArbitrageOpportunity> {
        let q0 = cfg.target_notional_usd;
        let book1 = store.get_book(ex, &cycle.leg1_symbol, InstrumentType::Spot)?;
        let book2 = store.get_book(ex, &cycle.leg2_symbol, InstrumentType::Spot)?;
        let book3 = store.get_book(ex, &cycle.leg3_symbol, InstrumentType::Spot)?;
        if now_ms.saturating_sub(book1.timestamp_ms) > MAX_STRATEGY_BOOK_STALENESS_MS
            || now_ms.saturating_sub(book2.timestamp_ms) > MAX_STRATEGY_BOOK_STALENESS_MS
            || now_ms.saturating_sub(book3.timestamp_ms) > MAX_STRATEGY_BOOK_STALENESS_MS
        {
            return None;
        }

        let fill1 = book3.vwap_buy_by_quote(q0)?;
        let net_b = fill1.base_qty * (dec!(1) - fee_rate);

        let fill2 = book2.vwap_sell_base(net_b)?;
        let net_a = fill2.quote_qty * (dec!(1) - fee_rate);

        let fill3 = book1.vwap_sell_base(net_a)?;
        let q_final = fill3.quote_qty * (dec!(1) - fee_rate);

        let q_gross = fill1.base_qty * fill2.avg_price * fill3.avg_price;
        let gross_edge_bps = ((q_gross - q0) / q0) * dec!(10000);
        let net_profit_usd = q_final - q0;
        let net_edge_bps = (net_profit_usd / q0) * dec!(10000);
        let total_fees_bps = fee_bps * dec!(3);

        if net_edge_bps < cfg.min_net_profit_bps || net_profit_usd <= Decimal::ZERO {
            return None;
        }

        let route_key = format!("tri:{}:{}:rev", ex.as_str(), cycle.name);
        let summary = format!(
            "{} [{} -> {} -> {} -> {}] +{:.2} bps net (${:.2})",
            ex,
            cycle.quote_asset,
            cycle.intermediate_b,
            cycle.intermediate_a,
            cycle.quote_asset,
            net_edge_bps,
            net_profit_usd
        );

        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Triangular,
            route_key,
            summary,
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
            detected_at_ms: now_ms,
        })
    }

    pub fn evaluate_with_config(
        cfg: &TriangularStrategyConfig,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cycle_refs: Vec<&TriangularCycleConfig> = cfg.cycles.iter().collect();
        Self::evaluate_for_cycles(cfg, &cycle_refs, store, exchanges, now_ms)
    }

    /// 针对受脏币对触达的三角环路引用切片进行评估，避免热路径克隆全部三角环路配置。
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

        for ex in exchanges.enabled_exchanges() {
            let fee_rate = exchanges.taker_fee_rate(ex, InstrumentType::Spot);
            let fee_bps = exchanges.get(ex).taker_fee_bps;

            for &cycle in cycles {
                if let Some(fwd) =
                    Self::evaluate_forward(cfg, ex, cycle, store, fee_rate, fee_bps, now_ms)
                {
                    opportunities.push(fwd);
                }
                if let Some(rev) =
                    Self::evaluate_reverse(cfg, ex, cycle, store, fee_rate, fee_bps, now_ms)
                {
                    opportunities.push(rev);
                }
            }
        }

        opportunities.sort_by_key(|a| std::cmp::Reverse(a.net_edge_bps));
        opportunities
    }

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
