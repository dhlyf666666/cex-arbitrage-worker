use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{DislocationStrategyConfig, ExchangesConfig, SystemConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::strategy::ArbitrageStrategy;
use crate::types::{
    split_symbol, ArbitrageOpportunity, ExchangeId, InstrumentType, PlannedLeg, Side, StrategyKind,
};

/// 6th Arbitrage Archetype: **Anchor-Target Price Dislocation & Wick Mean-Reversion Sniper**.
///
/// Captures flash-wick liquidity vacuums and stale-quote dislocations (`160..1200 bps`) on thin/lagging
/// exchanges while enforcing Dual-Anchor Consensus (`Binance + OKX` aligned within `<= 25 bps`)
/// and instantly locking directional market Beta with a `1x Perp` (or Spot) hedge on the primary anchor venue.
pub struct DislocationWickSniperStrategy {
    static_cfg: Option<DislocationStrategyConfig>,
}

impl DislocationWickSniperStrategy {
    pub fn new(cfg: DislocationStrategyConfig) -> Self {
        Self {
            static_cfg: Some(cfg),
        }
    }

    pub fn dynamic() -> Self {
        Self { static_cfg: None }
    }

    pub fn evaluate_for_symbols(
        cfg: &DislocationStrategyConfig,
        symbols_subset: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        if !cfg.enabled {
            return Vec::new();
        }
        let enabled_venues = exchanges.enabled_exchanges();
        if enabled_venues.len() < 3 {
            return Vec::new();
        }

        let mut opportunities = Vec::new();

        for symbol in symbols_subset {
            // Gather fresh Spot books across all enabled exchanges
            let mut venue_books = Vec::with_capacity(enabled_venues.len());
            for &ex in &enabled_venues {
                if let Some(book) = store.get_book(ex, symbol, InstrumentType::Spot) {
                    if let Some(mid) = book.mid_price() {
                        venue_books.push((ex, mid, book));
                    }
                }
            }
            if venue_books.len() < 3 {
                continue;
            }

            // Test each exchange as candidate dislocated target against the other two as Dual-Anchor Consensus
            for target_idx in 0..venue_books.len() {
                let (target_ex, _target_mid, ref target_spot) = venue_books[target_idx];
                let anchors: Vec<_> = venue_books
                    .iter()
                    .enumerate()
                    .filter(|(idx, _)| *idx != target_idx)
                    .map(|(_, item)| item)
                    .collect();
                if anchors.len() < 2 {
                    continue;
                }

                let (anc_a_ex, anc_a_mid, _) = anchors[0];
                let (anc_b_ex, anc_b_mid, _) = anchors[1];
                let consensus_mid = (*anc_a_mid + *anc_b_mid) / dec!(2);
                if consensus_mid <= Decimal::ZERO {
                    continue;
                }

                // Iron Rule 1: Dual-Anchor Consensus Gate — both reference exchanges must agree tightly!
                let anchor_div_bps =
                    (((*anc_a_mid - *anc_b_mid).abs() / consensus_mid) * dec!(10000)).round_dp(2);
                if anchor_div_bps > cfg.max_anchor_divergence_bps {
                    continue;
                }

                // Prefer Binance as primary hedge venue for deepest liquidity, else first anchor
                let primary_anchor =
                    if *anc_a_ex == ExchangeId::Binance || *anc_b_ex == ExchangeId::Binance {
                        ExchangeId::Binance
                    } else {
                        *anc_a_ex
                    };

                // Case A: Downward Flash-Wick / Liquidity Vacuum on target_ex -> Buy Spot on target_ex + Short 1x Perp (or Spot) on primary_anchor
                if let Some(buy_fill) = target_spot.vwap_buy_by_quote(cfg.target_notional_usd) {
                    let base_qty = buy_fill.base_qty.round_dp(6);
                    if base_qty > Decimal::ZERO {
                        let (hedge_inst, hedge_fill_opt) = if cfg.hedge_with_anchor_perp {
                            if let Some(perp_book) =
                                store.get_book(primary_anchor, symbol, InstrumentType::Perp)
                            {
                                (InstrumentType::Perp, perp_book.vwap_sell_base(base_qty))
                            } else if let Some(spot_book) =
                                store.get_book(primary_anchor, symbol, InstrumentType::Spot)
                            {
                                (InstrumentType::Spot, spot_book.vwap_sell_base(base_qty))
                            } else {
                                (InstrumentType::Perp, None)
                            }
                        } else {
                            let spot_fill = store
                                .get_book(primary_anchor, symbol, InstrumentType::Spot)
                                .and_then(|b| b.vwap_sell_base(base_qty));
                            (InstrumentType::Spot, spot_fill)
                        };

                        if let Some(hedge_fill) = hedge_fill_opt {
                            let gross_bps = (((hedge_fill.avg_price - buy_fill.avg_price)
                                / buy_fill.avg_price)
                                * dec!(10000))
                            .round_dp(2);

                            if gross_bps >= cfg.min_dislocation_bps
                                && gross_bps <= cfg.max_dislocation_bps
                            {
                                let buy_fee_bps = exchanges.get(target_ex).taker_fee_bps;
                                let hedge_fee_bps = match hedge_inst {
                                    InstrumentType::Perp => {
                                        exchanges.get(primary_anchor).perp_taker_fee_bps
                                    }
                                    InstrumentType::Spot => {
                                        exchanges.get(primary_anchor).taker_fee_bps
                                    }
                                };
                                let total_fees_bps = (buy_fee_bps + hedge_fee_bps).round_dp(2);
                                let net_bps = (gross_bps - total_fees_bps - dec!(2.0)).round_dp(2);

                                if net_bps > Decimal::ZERO {
                                    let notional_usd =
                                        store.quote_to_usd(symbol, buy_fill.quote_qty).round_dp(2);
                                    let expected_profit_usd =
                                        ((notional_usd * net_bps) / dec!(10000)).round_dp(4);

                                    opportunities.push(ArbitrageOpportunity {
                                        id: Uuid::new_v4(),
                                        strategy: StrategyKind::Dislocation,
                                        route_key: format!(
                                            "dislocation:{}:buy-{}->hedge-{}",
                                            symbol,
                                            target_ex.as_str(),
                                            primary_anchor.as_str()
                                        ),
                                        summary: format!(
                                            "Wick Snipe {} Spot Buy on {} @ {:.4} (-{:.0} bps vs Dual-Anchor) + {:?} Sell Hedge on {} @ {:.4}",
                                            symbol,
                                            target_ex,
                                            buy_fill.avg_price,
                                            gross_bps,
                                            hedge_inst,
                                            primary_anchor,
                                            hedge_fill.avg_price
                                        ),
                                        gross_edge_bps: gross_bps,
                                        estimated_fees_bps: total_fees_bps,
                                        net_edge_bps: net_bps,
                                        notional_usd,
                                        expected_profit_usd,
                                        annualized_yield_pct: None,
                                        legs: vec![
                                            PlannedLeg {
                                                leg_index: 0,
                                                exchange: target_ex,
                                                symbol: symbol.clone(),
                                                instrument: InstrumentType::Spot,
                                                side: Side::Buy,
                                                expected_price: buy_fill.avg_price.round_dp(6),
                                                quantity: base_qty,
                                            },
                                            PlannedLeg {
                                                leg_index: 1,
                                                exchange: primary_anchor,
                                                symbol: symbol.clone(),
                                                instrument: hedge_inst,
                                                side: Side::Sell,
                                                expected_price: hedge_fill.avg_price.round_dp(6),
                                                quantity: base_qty,
                                            },
                                        ],
                                        detected_at_ms: now_ms,
                                    });
                                }
                            }
                        }
                    }
                }

                // Case B: Upward Squeeze / Stale High Bid on target_ex -> Sell existing Spot on target_ex + Buy on primary_anchor
                if let Some((base_asset, _)) = split_symbol(symbol) {
                    let approx_qty = (cfg.target_notional_usd / consensus_mid).round_dp(6);
                    let has_inv = portfolio
                        .map(|p| p.spot_balance(target_ex, base_asset) >= approx_qty)
                        .unwrap_or(true);

                    if has_inv && approx_qty > Decimal::ZERO {
                        if let Some(sell_fill) = target_spot.vwap_sell_base(approx_qty) {
                            if let Some(anchor_spot) =
                                store.get_book(primary_anchor, symbol, InstrumentType::Spot)
                            {
                                if let Some(buy_back) = anchor_spot.vwap_buy_base(approx_qty) {
                                    let gross_bps = (((sell_fill.avg_price - buy_back.avg_price)
                                        / buy_back.avg_price)
                                        * dec!(10000))
                                    .round_dp(2);

                                    if gross_bps >= cfg.min_dislocation_bps
                                        && gross_bps <= cfg.max_dislocation_bps
                                    {
                                        let fees_bps = (exchanges.get(target_ex).taker_fee_bps
                                            + exchanges.get(primary_anchor).taker_fee_bps)
                                            .round_dp(2);
                                        let net_bps =
                                            (gross_bps - fees_bps - dec!(2.0)).round_dp(2);

                                        if net_bps > Decimal::ZERO {
                                            let notional_usd = store
                                                .quote_to_usd(symbol, buy_back.quote_qty)
                                                .round_dp(2);
                                            let expected_profit_usd = ((notional_usd * net_bps)
                                                / dec!(10000))
                                            .round_dp(4);

                                            opportunities.push(ArbitrageOpportunity {
                                                id: Uuid::new_v4(),
                                                strategy: StrategyKind::Dislocation,
                                                route_key: format!(
                                                    "dislocation:{}:buy-{}->sell-{}",
                                                    symbol,
                                                    primary_anchor.as_str(),
                                                    target_ex.as_str()
                                                ),
                                                summary: format!(
                                                    "Spike Snipe {} Spot Sell on {} @ {:.4} (+{:.0} bps vs Dual-Anchor) + Spot Buy Replenish on {} @ {:.4}",
                                                    symbol,
                                                    target_ex,
                                                    sell_fill.avg_price,
                                                    gross_bps,
                                                    primary_anchor,
                                                    buy_back.avg_price
                                                ),
                                                gross_edge_bps: gross_bps,
                                                estimated_fees_bps: fees_bps,
                                                net_edge_bps: net_bps,
                                                notional_usd,
                                                expected_profit_usd,
                                                annualized_yield_pct: None,
                                                legs: vec![
                                                    PlannedLeg {
                                                        leg_index: 0,
                                                        exchange: primary_anchor,
                                                        symbol: symbol.clone(),
                                                        instrument: InstrumentType::Spot,
                                                        side: Side::Buy,
                                                        expected_price: buy_back
                                                            .avg_price
                                                            .round_dp(6),
                                                        quantity: approx_qty,
                                                    },
                                                    PlannedLeg {
                                                        leg_index: 1,
                                                        exchange: target_ex,
                                                        symbol: symbol.clone(),
                                                        instrument: InstrumentType::Spot,
                                                        side: Side::Sell,
                                                        expected_price: sell_fill
                                                            .avg_price
                                                            .round_dp(6),
                                                        quantity: approx_qty,
                                                    },
                                                ],
                                                detected_at_ms: now_ms,
                                            });
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        opportunities.sort_by_key(|o| std::cmp::Reverse(o.net_edge_bps));
        opportunities
    }
}

impl ArbitrageStrategy for DislocationWickSniperStrategy {
    fn kind(&self) -> StrategyKind {
        StrategyKind::Dislocation
    }

    fn evaluate_dynamic(
        &self,
        store: &MarketStore,
        sys_cfg: &SystemConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cfg = self
            .static_cfg
            .as_ref()
            .unwrap_or(&sys_cfg.strategies.dislocation);
        Self::evaluate_for_symbols(
            cfg,
            &cfg.symbols,
            store,
            &sys_cfg.exchanges,
            portfolio,
            now_ms,
        )
    }
}
