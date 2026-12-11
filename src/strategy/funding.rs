use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{ExchangesConfig, FundingStrategyConfig, SystemConfig};
use crate::market::store::MarketStore;
use crate::strategy::ArbitrageStrategy;
use crate::types::{ArbitrageOpportunity, InstrumentType, PlannedLeg, Side, StrategyKind};

const MAX_STRATEGY_BOOK_STALENESS_MS: i64 = 12_000;
const MAX_STRATEGY_FUNDING_STALENESS_MS: i64 = 180_000;

#[derive(Default)]
pub struct FundingRateStrategy {
    override_cfg: Option<FundingStrategyConfig>,
}

impl FundingRateStrategy {
    pub fn new(config: FundingStrategyConfig) -> Self {
        Self {
            override_cfg: Some(config),
        }
    }

    pub fn dynamic() -> Self {
        Self { override_cfg: None }
    }

    pub fn evaluate_with_config(
        cfg: &FundingStrategyConfig,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::evaluate_for_symbols(cfg, &cfg.symbols, store, exchanges, now_ms)
    }

    /// 针对脏币对切片直接评估期现资金费率机会，避免热路径克隆 `FundingStrategyConfig`。
    pub fn evaluate_for_symbols(
        cfg: &FundingStrategyConfig,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let mut opportunities = Vec::new();
        let target_quote = cfg.target_notional_usd;
        if target_quote <= Decimal::ZERO {
            return opportunities;
        }

        for ex in exchanges.enabled_exchanges() {
            for symbol in symbols {
                let Some(funding) = store.get_funding(ex, symbol) else {
                    continue;
                };
                if now_ms.saturating_sub(funding.timestamp_ms) > MAX_STRATEGY_FUNDING_STALENESS_MS {
                    continue;
                }

                let funding_bps = funding.funding_rate_bps();
                let apr_pct = funding.annualized_yield_pct();

                if funding_bps < cfg.min_funding_rate_bps || apr_pct < cfg.min_annualized_yield_pct
                {
                    continue;
                }

                let Some(spot_book) = store.get_book(ex, symbol, InstrumentType::Spot) else {
                    continue;
                };
                let Some(perp_book) = store.get_book(ex, symbol, InstrumentType::Perp) else {
                    continue;
                };
                if now_ms.saturating_sub(spot_book.timestamp_ms) > MAX_STRATEGY_BOOK_STALENESS_MS
                    || now_ms.saturating_sub(perp_book.timestamp_ms)
                        > MAX_STRATEGY_BOOK_STALENESS_MS
                {
                    continue;
                }

                let Some(spot_buy) = spot_book.vwap_buy_by_quote(target_quote) else {
                    continue;
                };
                let base_qty = spot_buy.base_qty.round_dp(6);
                if base_qty <= Decimal::ZERO {
                    continue;
                }
                let Some(perp_short) = perp_book.vwap_sell_base(base_qty) else {
                    continue;
                };

                if spot_buy.avg_price <= Decimal::ZERO {
                    continue;
                }

                let basis_bps = ((perp_short.avg_price - spot_buy.avg_price) / spot_buy.avg_price)
                    * dec!(10000);

                if basis_bps < -cfg.max_adverse_basis_bps {
                    continue;
                }

                let spot_fee_bps = exchanges.get(ex).taker_fee_bps;
                let perp_fee_bps = exchanges.get(ex).perp_taker_fee_bps;
                let entry_fees_bps = spot_fee_bps + perp_fee_bps;

                let expected_carry_24h_bps = funding_bps * dec!(3);
                let gross_edge_bps = expected_carry_24h_bps + basis_bps;
                let net_edge_bps = gross_edge_bps - entry_fees_bps;

                if net_edge_bps <= dec!(1.0) {
                    continue;
                }

                let actual_notional = base_qty * spot_buy.avg_price;
                let expected_profit_usd = actual_notional * (net_edge_bps / dec!(10000));

                let route_key = format!("funding:{}:{}", ex.as_str(), symbol);
                let summary = format!(
                    "{} {} Cash & Carry: Long Spot @ {} / Short Perp @ {} (Funding {:.2} bps, {:.1}% APR)",
                    ex,
                    symbol,
                    spot_buy.avg_price.round_dp(2),
                    perp_short.avg_price.round_dp(2),
                    funding_bps,
                    apr_pct
                );

                opportunities.push(ArbitrageOpportunity {
                    id: Uuid::new_v4(),
                    strategy: StrategyKind::FundingRate,
                    route_key,
                    summary,
                    gross_edge_bps: gross_edge_bps.round_dp(2),
                    estimated_fees_bps: entry_fees_bps.round_dp(2),
                    net_edge_bps: net_edge_bps.round_dp(2),
                    notional_usd: actual_notional.round_dp(2),
                    expected_profit_usd: expected_profit_usd.round_dp(4),
                    annualized_yield_pct: Some(apr_pct.round_dp(2)),
                    legs: vec![
                        PlannedLeg {
                            leg_index: 0,
                            exchange: ex,
                            symbol: symbol.clone(),
                            instrument: InstrumentType::Spot,
                            side: Side::Buy,
                            expected_price: spot_buy.avg_price.round_dp(6),
                            quantity: base_qty,
                        },
                        PlannedLeg {
                            leg_index: 1,
                            exchange: ex,
                            symbol: symbol.clone(),
                            instrument: InstrumentType::Perp,
                            side: Side::Sell,
                            expected_price: perp_short.avg_price.round_dp(6),
                            quantity: base_qty,
                        },
                    ],
                    detected_at_ms: now_ms,
                });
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
        let fallback = SystemConfig::default().strategies.funding;
        let cfg = self.override_cfg.as_ref().unwrap_or(&fallback);
        Self::evaluate_with_config(cfg, store, exchanges, now_ms)
    }
}

impl ArbitrageStrategy for FundingRateStrategy {
    fn kind(&self) -> StrategyKind {
        StrategyKind::FundingRate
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
            .unwrap_or(&sys_cfg.strategies.funding);
        Self::evaluate_with_config(cfg, store, &sys_cfg.exchanges, now_ms)
    }
}
