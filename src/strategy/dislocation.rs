use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{DislocationStrategyConfig, ExchangesConfig, SystemConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::strategy::ArbitrageStrategy;
use crate::types::{
    split_symbol, ArbitrageOpportunity, ExchangeId, InstrumentType, OrderBookSnapshot, PlannedLeg,
    Side, StrategyKind,
};

/// 主从盘价格脱离与异常插针均值回归狙击策略。
///
/// 支持两种运行拓扑：
/// 1. 1 主 1 从（仅开启主交易所与套利目标所 2 家交易所时），直接以主交易所盘口价格作为公允基准检测脱离并瞬间对冲；
/// 2. 多所环境（>= 3 家交易所均有实时盘口时），校验主交易所与至少一家独立参考所价差 `<= max_anchor_divergence_bps`，防止全市场无序暴跌误判。
pub struct DislocationWickSniperStrategy {
    static_cfg: Option<DislocationStrategyConfig>,
}

struct DislocationEvalContext<'a> {
    cfg: &'a DislocationStrategyConfig,
    symbol: &'a str,
    target_ex: ExchangeId,
    target_inst: InstrumentType,
    target_book: &'a OrderBookSnapshot,
    primary_anchor: ExchangeId,
    consensus_mid: Decimal,
    store: &'a MarketStore,
    exchanges: &'a ExchangesConfig,
    portfolio: Option<&'a AccountPortfolio>,
    now_ms: i64,
}

fn anchor_liquidity_rank(ex: ExchangeId) -> u8 {
    match ex.as_str() {
        "binance" => 0,
        "okx" => 1,
        "bybit" => 2,
        _ => 3,
    }
}

fn opportunity_anchor_exchange(opp: &ArbitrageOpportunity) -> ExchangeId {
    if opp.route_key.contains("->hedge-") {
        opp.legs
            .get(1)
            .map_or(ExchangeId::Binance, |leg| leg.exchange)
    } else {
        opp.legs
            .first()
            .map_or(ExchangeId::Binance, |leg| leg.exchange)
    }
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

    /// 校验候选主交易所公允基准价：双所模式下直接使用主盘中间价；三所及以上模式下要求至少一家第三方参考盘口与主盘保持共识。
    fn resolve_anchor_consensus_mid(
        cfg: &DislocationStrategyConfig,
        venue_books: &[(
            ExchangeId,
            InstrumentType,
            Decimal,
            std::sync::Arc<OrderBookSnapshot>,
        )],
        target_idx: usize,
        anchor_idx: usize,
    ) -> Option<Decimal> {
        let anchor_mid = venue_books[anchor_idx].2;
        if anchor_mid <= Decimal::ZERO {
            return None;
        }
        if venue_books.len() == 2 {
            return Some(anchor_mid);
        }

        for (idx, &(_, _, ref_mid, _)) in venue_books.iter().enumerate() {
            if idx == target_idx || idx == anchor_idx || ref_mid <= Decimal::ZERO {
                continue;
            }
            let avg_mid = (anchor_mid + ref_mid) / dec!(2);
            let div_bps = (((anchor_mid - ref_mid).abs() / avg_mid) * dec!(10000)).round_dp(2);
            if div_bps <= cfg.max_anchor_divergence_bps {
                return Some(avg_mid);
            }
        }
        None
    }

    /// 检测目标从盘向下插针机会：在目标从盘买入低价现货或永续多单，同时在主交易所卖出永续合约（或现货）锁定净敞口。
    fn evaluate_downward_wick(ctx: &DislocationEvalContext<'_>) -> Option<ArbitrageOpportunity> {
        let target_fx =
            ctx.store
                .venue_quote_to_usdt_rate_at(ctx.target_ex, ctx.symbol, ctx.now_ms);
        let anchor_fx =
            ctx.store
                .venue_quote_to_usdt_rate_at(ctx.primary_anchor, ctx.symbol, ctx.now_ms);
        let buy_fill = ctx
            .target_book
            .vwap_buy_by_quote((ctx.cfg.target_notional_usd / target_fx).round_dp(4))?;
        let base_qty = buy_fill.base_qty.round_dp(6);
        if base_qty <= Decimal::ZERO || buy_fill.avg_price <= Decimal::ZERO {
            return None;
        }

        if ctx
            .store
            .detect_adverse_toxic_jump(ctx.primary_anchor, ctx.symbol, Side::Sell, ctx.now_ms)
            .is_some()
        {
            return None;
        }
        let (hedge_inst, hedge_fill) = Self::select_anchor_sell_hedge(ctx, base_qty)?;
        let buy_px_usdt = buy_fill.avg_price * target_fx;
        let hedge_px_usdt = hedge_fill.avg_price * anchor_fx;
        let gross_bps = (((hedge_px_usdt - buy_px_usdt) / buy_px_usdt) * dec!(10000)).round_dp(2);
        if gross_bps < ctx.cfg.min_dislocation_bps || gross_bps > ctx.cfg.max_dislocation_bps {
            return None;
        }

        let buy_fee_bps = match ctx.target_inst {
            InstrumentType::Perp => ctx.exchanges.get(ctx.target_ex).perp_taker_fee_bps,
            InstrumentType::Spot => ctx.exchanges.get(ctx.target_ex).taker_fee_bps,
        };
        let hedge_fee_bps = match hedge_inst {
            InstrumentType::Perp => ctx.exchanges.get(ctx.primary_anchor).perp_taker_fee_bps,
            InstrumentType::Spot => ctx.exchanges.get(ctx.primary_anchor).taker_fee_bps,
        };
        let total_fees_bps = (buy_fee_bps + hedge_fee_bps).round_dp(2);
        let net_bps = (gross_bps - total_fees_bps - dec!(2.0)).round_dp(2);
        if net_bps <= Decimal::ZERO {
            return None;
        }

        let notional_usd = ctx
            .store
            .quote_to_usd(ctx.symbol, buy_fill.quote_qty * target_fx)
            .round_dp(2);
        let expected_profit_usd = ((notional_usd * net_bps) / dec!(10000)).round_dp(4);

        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Dislocation,
            route_key: format!(
                "dislocation:{}:buy-{}->hedge-{}",
                ctx.symbol,
                ctx.target_ex.as_str(),
                ctx.primary_anchor.as_str()
            ),
            summary: format!(
                "Wick Snipe {} {:?} Buy on {} @ {:.4} (-{:.0} bps vs Anchor {}) + {:?} Sell Hedge on {} @ {:.4}",
                ctx.symbol,
                ctx.target_inst,
                ctx.target_ex,
                buy_fill.avg_price,
                gross_bps,
                ctx.primary_anchor,
                hedge_inst,
                ctx.primary_anchor,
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
                    exchange: ctx.target_ex,
                    symbol: ctx.symbol.to_string(),
                    instrument: ctx.target_inst,
                    side: Side::Buy,
                    expected_price: buy_fill.avg_price.round_dp(6),
                    quantity: base_qty,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ctx.primary_anchor,
                    symbol: ctx.symbol.to_string(),
                    instrument: hedge_inst,
                    side: Side::Sell,
                    expected_price: hedge_fill.avg_price.round_dp(6),
                    quantity: base_qty,
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    fn select_anchor_sell_hedge(
        ctx: &DislocationEvalContext<'_>,
        base_qty: Decimal,
    ) -> Option<(InstrumentType, crate::types::VwapFill)> {
        if ctx.cfg.hedge_with_anchor_perp {
            if let Some(perp_book) = ctx.store.get_fresh_strategy_book(
                ctx.primary_anchor,
                ctx.symbol,
                InstrumentType::Perp,
                ctx.now_ms,
                false,
            ) {
                if let Some(fill) = perp_book.vwap_sell_base(base_qty) {
                    return Some((InstrumentType::Perp, fill));
                }
            }
        }
        let spot_book = ctx.store.get_fresh_strategy_book(
            ctx.primary_anchor,
            ctx.symbol,
            InstrumentType::Spot,
            ctx.now_ms,
            false,
        )?;
        spot_book
            .vwap_sell_base(base_qty)
            .map(|fill| (InstrumentType::Spot, fill))
    }

    /// 检测目标从盘向上插针机会：在目标从盘高价卖出现货库存或开永续空单，同时在主交易所买入对冲补仓。
    fn evaluate_upward_spike(ctx: &DislocationEvalContext<'_>) -> Option<ArbitrageOpportunity> {
        let (base_asset, _) = split_symbol(ctx.symbol)?;
        let approx_qty = (ctx.cfg.target_notional_usd / ctx.consensus_mid).round_dp(6);
        let has_inv = if ctx.target_inst == InstrumentType::Perp {
            true
        } else {
            ctx.portfolio
                .map(|p| p.spot_balance(ctx.target_ex, base_asset) >= approx_qty)
                .unwrap_or(true)
        };
        if !has_inv || approx_qty <= Decimal::ZERO {
            return None;
        }

        if ctx
            .store
            .detect_adverse_toxic_jump(ctx.primary_anchor, ctx.symbol, Side::Buy, ctx.now_ms)
            .is_some()
        {
            return None;
        }
        let target_fx =
            ctx.store
                .venue_quote_to_usdt_rate_at(ctx.target_ex, ctx.symbol, ctx.now_ms);
        let anchor_fx =
            ctx.store
                .venue_quote_to_usdt_rate_at(ctx.primary_anchor, ctx.symbol, ctx.now_ms);
        let sell_fill = ctx.target_book.vwap_sell_base(approx_qty)?;
        let (buy_inst, buy_back) = Self::select_anchor_buy_hedge(ctx, approx_qty)?;
        if buy_back.avg_price <= Decimal::ZERO {
            return None;
        }

        let sell_px_usdt = sell_fill.avg_price * target_fx;
        let buy_px_usdt = buy_back.avg_price * anchor_fx;
        let gross_bps = (((sell_px_usdt - buy_px_usdt) / buy_px_usdt) * dec!(10000)).round_dp(2);
        if gross_bps < ctx.cfg.min_dislocation_bps || gross_bps > ctx.cfg.max_dislocation_bps {
            return None;
        }

        let target_fee = match ctx.target_inst {
            InstrumentType::Perp => ctx.exchanges.get(ctx.target_ex).perp_taker_fee_bps,
            InstrumentType::Spot => ctx.exchanges.get(ctx.target_ex).taker_fee_bps,
        };
        let anchor_fee = match buy_inst {
            InstrumentType::Perp => ctx.exchanges.get(ctx.primary_anchor).perp_taker_fee_bps,
            InstrumentType::Spot => ctx.exchanges.get(ctx.primary_anchor).taker_fee_bps,
        };
        let fees_bps = (target_fee + anchor_fee).round_dp(2);
        let net_bps = (gross_bps - fees_bps - dec!(2.0)).round_dp(2);
        if net_bps <= Decimal::ZERO {
            return None;
        }

        let notional_usd = ctx
            .store
            .quote_to_usd(ctx.symbol, buy_back.quote_qty * anchor_fx)
            .round_dp(2);
        let expected_profit_usd = ((notional_usd * net_bps) / dec!(10000)).round_dp(4);

        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Dislocation,
            route_key: format!(
                "dislocation:{}:buy-{}->sell-{}",
                ctx.symbol,
                ctx.primary_anchor.as_str(),
                ctx.target_ex.as_str()
            ),
            summary: format!(
                "Spike Snipe {} {:?} Sell on {} @ {:.4} (+{:.0} bps vs Anchor {}) + {:?} Buy Hedge on {} @ {:.4}",
                ctx.symbol,
                ctx.target_inst,
                ctx.target_ex,
                sell_fill.avg_price,
                gross_bps,
                ctx.primary_anchor,
                buy_inst,
                ctx.primary_anchor,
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
                    exchange: ctx.primary_anchor,
                    symbol: ctx.symbol.to_string(),
                    instrument: buy_inst,
                    side: Side::Buy,
                    expected_price: buy_back.avg_price.round_dp(6),
                    quantity: approx_qty,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ctx.target_ex,
                    symbol: ctx.symbol.to_string(),
                    instrument: ctx.target_inst,
                    side: Side::Sell,
                    expected_price: sell_fill.avg_price.round_dp(6),
                    quantity: approx_qty,
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    fn select_anchor_buy_hedge(
        ctx: &DislocationEvalContext<'_>,
        base_qty: Decimal,
    ) -> Option<(InstrumentType, crate::types::VwapFill)> {
        if ctx.target_inst == InstrumentType::Perp && ctx.cfg.hedge_with_anchor_perp {
            if let Some(perp_book) = ctx.store.get_fresh_strategy_book(
                ctx.primary_anchor,
                ctx.symbol,
                InstrumentType::Perp,
                ctx.now_ms,
                false,
            ) {
                if let Some(fill) = perp_book.vwap_buy_base(base_qty) {
                    return Some((InstrumentType::Perp, fill));
                }
            }
        }
        let spot_book = ctx.store.get_fresh_strategy_book(
            ctx.primary_anchor,
            ctx.symbol,
            InstrumentType::Spot,
            ctx.now_ms,
            false,
        )?;
        spot_book
            .vwap_buy_base(base_qty)
            .map(|fill| (InstrumentType::Spot, fill))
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
        if enabled_venues.len() < 2 {
            return Vec::new();
        }

        let mut opportunities = Vec::new();
        for symbol in symbols_subset {
            let mut venue_books = Vec::with_capacity(enabled_venues.len());
            for &ex in &enabled_venues {
                let fx = store.venue_quote_to_usdt_rate_at(ex, symbol, now_ms);
                let chosen = store
                    .get_fresh_strategy_book(ex, symbol, InstrumentType::Spot, now_ms, false)
                    .map(|b| (InstrumentType::Spot, b))
                    .or_else(|| {
                        store
                            .get_fresh_strategy_book(ex, symbol, InstrumentType::Perp, now_ms, false)
                            .map(|b| (InstrumentType::Perp, b))
                    });
                if let Some((inst, book)) = chosen {
                    if let Some(mid) = book.mid_price() {
                        venue_books.push((ex, inst, mid * fx, book));
                    }
                }
            }
            if venue_books.len() < 2 {
                continue;
            }

            for target_idx in 0..venue_books.len() {
                for anchor_idx in 0..venue_books.len() {
                    if anchor_idx == target_idx {
                        continue;
                    }
                    let Some(consensus_mid) = Self::resolve_anchor_consensus_mid(
                        cfg,
                        &venue_books,
                        target_idx,
                        anchor_idx,
                    ) else {
                        continue;
                    };
                    let ctx = DislocationEvalContext {
                        cfg,
                        symbol,
                        target_ex: venue_books[target_idx].0,
                        target_inst: venue_books[target_idx].1,
                        target_book: &venue_books[target_idx].3,
                        primary_anchor: venue_books[anchor_idx].0,
                        consensus_mid,
                        store,
                        exchanges,
                        portfolio,
                        now_ms,
                    };
                    if let Some(opp) = Self::evaluate_downward_wick(&ctx) {
                        opportunities.push(opp);
                    }
                    if let Some(opp) = Self::evaluate_upward_spike(&ctx) {
                        opportunities.push(opp);
                    }
                }
            }
        }

        opportunities.sort_by_key(|o| {
            (
                anchor_liquidity_rank(opportunity_anchor_exchange(o)),
                std::cmp::Reverse(o.net_edge_bps),
            )
        });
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
