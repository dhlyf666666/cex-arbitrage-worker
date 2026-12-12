use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{ExchangesConfig, FundingStrategyConfig, SystemConfig};
use crate::market::store::MarketStore;
use crate::strategy::ArbitrageStrategy;
use crate::types::{
    ArbitrageOpportunity, ExchangeId, FundingRateTick, InstrumentType, OrderBookSnapshot,
    PlannedLeg, Side, StrategyKind,
};

/// 策略允许的最大资金费率快照陈旧毫秒数。
const MAX_STRATEGY_FUNDING_STALENESS_MS: i64 = 180_000;
/// 跨所双永续相对同所期现的费率门槛折算系数（双永续建仓费约 10 bps，较期现 15~25 bps 低约 35%）。
const CROSS_PERP_THRESHOLD_RATIO: Decimal = dec!(0.65);
/// 跨所双永续评估预期持仓小时数（48 小时，对应 <= 2 天回本要求，兼容 1h/2h/4h/8h 动态结算周期）。
const CROSS_PERP_HOLDING_HOURS: u32 = 48;
/// 跨所双永续允许的最大建仓价差偏离上限（超过 150 bps 视为异常脱钩不按吃息建仓）。
const MAX_RATIONAL_FUNDING_BASIS_BPS: Decimal = dec!(150.0);
/// 跨越 `USDC` 与 `USDT` 不同稳定币保证金所建仓时的汇率滑点安全垫（bps）。
const CROSS_STABLE_FUNDING_FX_CUSHION_BPS: Decimal = dec!(0.5);

/// 资金费率类策略只读扫描上下文（收敛方法入参 <= 5 个）。
struct FundingScanContext<'a> {
    cfg: &'a FundingStrategyConfig,
    store: &'a MarketStore,
    exchanges: &'a ExchangesConfig,
    now_ms: i64,
}

impl<'a> FundingScanContext<'a> {
    fn fresh_funding(
        &self,
        ex: ExchangeId,
        symbol: &str,
    ) -> Option<std::sync::Arc<FundingRateTick>> {
        let tick = self.store.get_funding(ex, symbol)?;
        if self.now_ms.saturating_sub(tick.timestamp_ms) > MAX_STRATEGY_FUNDING_STALENESS_MS {
            return None;
        }
        Some(tick)
    }

    fn fresh_book(
        &self,
        ex: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<std::sync::Arc<OrderBookSnapshot>> {
        self.store
            .get_fresh_strategy_book(ex, symbol, instrument, self.now_ms, true)
    }
}

/// 衍生品资金费率套利引擎：同时支持「同所期现吃息 (`funding:`)」与「跨所双永续资金费率差 (`cross_funding:`)」两套 Delta 中性算法。
#[derive(Default)]
pub struct FundingRateStrategy {
    override_cfg: Option<FundingStrategyConfig>,
}

impl FundingRateStrategy {
    /// 使用指定静态配置构造资金费率套利策略实例。
    pub fn new(config: FundingStrategyConfig) -> Self {
        Self {
            override_cfg: Some(config),
        }
    }

    /// 构造跟随运行时配置热更新的动态资金费率套利策略实例。
    pub fn dynamic() -> Self {
        Self { override_cfg: None }
    }

    /// 按给定配置扫描配置的全部交易对。
    pub fn evaluate_with_config(
        cfg: &FundingStrategyConfig,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        Self::evaluate_for_symbols(cfg, &cfg.symbols, store, exchanges, now_ms)
    }

    /// 针对脏币对切片评估同所期现吃息与跨所双永续资金费率差机会，避免热路径克隆配置。
    pub fn evaluate_for_symbols(
        cfg: &FundingStrategyConfig,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let mut opportunities = Vec::new();
        if cfg.target_notional_usd <= Decimal::ZERO {
            return opportunities;
        }
        let ctx = FundingScanContext {
            cfg,
            store,
            exchanges,
            now_ms,
        };
        let active_exchanges = exchanges.enabled_exchanges();

        for symbol in symbols {
            for &ex in &active_exchanges {
                if let Some(opp) = Self::evaluate_single_venue_spot_perp(&ctx, ex, symbol) {
                    opportunities.push(opp);
                }
            }
            if active_exchanges.len() >= 2 {
                Self::evaluate_cross_perp_funding_mesh(
                    &ctx,
                    &active_exchanges,
                    symbol,
                    &mut opportunities,
                );
            }
        }

        opportunities.sort_by_key(|a| std::cmp::Reverse(a.net_edge_bps));
        opportunities
    }

    /// 算法 5 (`funding:`): 同所期现正向资金费率套利（买入现货 + 做空等量永续合约赚取正费率）。
    fn evaluate_single_venue_spot_perp(
        ctx: &FundingScanContext<'_>,
        ex: ExchangeId,
        symbol: &str,
    ) -> Option<ArbitrageOpportunity> {
        let funding = ctx.fresh_funding(ex, symbol)?;
        let interval_hours = ctx.store.funding_interval_hours(ex, symbol);
        let cycles_per_day = Decimal::from(24) / Decimal::from(interval_hours);
        let funding_bps = funding.funding_rate_bps();
        let equiv_8h_bps = funding_bps * (cycles_per_day / dec!(3));
        let apr_pct = funding.annualized_yield_pct_for_interval(interval_hours);
        if equiv_8h_bps < ctx.cfg.min_funding_rate_bps
            || apr_pct < ctx.cfg.min_annualized_yield_pct
        {
            return None;
        }

        let spot_book = ctx.fresh_book(ex, symbol, InstrumentType::Spot)?;
        let perp_book = ctx.fresh_book(ex, symbol, InstrumentType::Perp)?;
        let spot_buy = spot_book.vwap_buy_by_quote(ctx.cfg.target_notional_usd)?;
        let base_qty = spot_buy.base_qty.round_dp(6);
        if base_qty <= Decimal::ZERO || spot_buy.avg_price <= Decimal::ZERO {
            return None;
        }
        let perp_short = perp_book.vwap_sell_base(base_qty)?;

        let basis_bps =
            ((perp_short.avg_price - spot_buy.avg_price) / spot_buy.avg_price) * dec!(10000);
        if basis_bps < -ctx.cfg.max_adverse_basis_bps || basis_bps > MAX_RATIONAL_FUNDING_BASIS_BPS
        {
            return None;
        }

        let ex_cfg = ctx.exchanges.get(ex);
        let entry_fees_bps = ex_cfg.taker_fee_bps + ex_cfg.perp_taker_fee_bps;
        let expected_carry_24h_bps = funding_bps * cycles_per_day;
        let gross_edge_bps = expected_carry_24h_bps + basis_bps;
        let net_edge_bps = gross_edge_bps - entry_fees_bps;
        if net_edge_bps <= dec!(1.0) {
            return None;
        }

        let actual_notional = base_qty * spot_buy.avg_price;
        let expected_profit_usd = actual_notional * (net_edge_bps / dec!(10000));
        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::FundingRate,
            route_key: format!("funding:{}:{}", ex.as_str(), symbol),
            summary: format!(
                "{} {} Cash & Carry ({}h): Long Spot @ {} / Short Perp @ {} (Funding {:.2} bps/{}h, {:.1}% APR)",
                ex,
                symbol,
                interval_hours,
                spot_buy.avg_price.round_dp(4),
                perp_short.avg_price.round_dp(4),
                funding_bps,
                interval_hours,
                apr_pct
            ),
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
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    expected_price: spot_buy.avg_price.round_dp(6),
                    quantity: base_qty,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: perp_short.avg_price.round_dp(6),
                    quantity: base_qty,
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    /// 遍历指定币对上的多交易所永续合约网格，筛选双边资金费率差机会。
    fn evaluate_cross_perp_funding_mesh(
        ctx: &FundingScanContext<'_>,
        active_exchanges: &[ExchangeId],
        symbol: &str,
        out: &mut Vec<ArbitrageOpportunity>,
    ) {
        for &long_ex in active_exchanges {
            for &short_ex in active_exchanges {
                if long_ex == short_ex {
                    continue;
                }
                if let Some(opp) =
                    Self::evaluate_cross_perp_funding_pair(ctx, symbol, long_ex, short_ex)
                {
                    out.push(opp);
                }
            }
        }
    }

    /// 算法 6 (`cross_funding:`): 跨所双永续合约资金费率差套利（在负费率/低费率所开多永续 + 在正费率/高费率所开空永续，双向吃息且免现货占用）。
    fn evaluate_cross_perp_funding_pair(
        ctx: &FundingScanContext<'_>,
        symbol: &str,
        long_ex: ExchangeId,
        short_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        let long_tick = ctx.fresh_funding(long_ex, symbol)?;
        let short_tick = ctx.fresh_funding(short_ex, symbol)?;
        let long_hrs = ctx.store.funding_interval_hours(long_ex, symbol);
        let short_hrs = ctx.store.funding_interval_hours(short_ex, symbol);
        let long_bps = long_tick.funding_rate_bps();
        let short_bps = short_tick.funding_rate_bps();

        let short_carry_48h_bps =
            short_bps * (Decimal::from(CROSS_PERP_HOLDING_HOURS) / Decimal::from(short_hrs));
        let long_carry_48h_bps =
            long_bps * (Decimal::from(CROSS_PERP_HOLDING_HOURS) / Decimal::from(long_hrs));
        let expected_carry_48h_bps = short_carry_48h_bps - long_carry_48h_bps;
        let diff_8h_bps = expected_carry_48h_bps / dec!(6);
        let diff_apr_pct = short_tick.annualized_yield_pct_for_interval(short_hrs)
            - long_tick.annualized_yield_pct_for_interval(long_hrs);

        let min_diff_bps =
            (ctx.cfg.min_funding_rate_bps * CROSS_PERP_THRESHOLD_RATIO).max(dec!(1.5));
        let min_diff_apr =
            (ctx.cfg.min_annualized_yield_pct * CROSS_PERP_THRESHOLD_RATIO).max(dec!(16.0));
        if diff_8h_bps < min_diff_bps || diff_apr_pct < min_diff_apr {
            return None;
        }

        let long_book = ctx.fresh_book(long_ex, symbol, InstrumentType::Perp)?;
        let short_book = ctx.fresh_book(short_ex, symbol, InstrumentType::Perp)?;
        let long_fx = ctx
            .store
            .venue_quote_to_usdt_rate_at(long_ex, symbol, ctx.now_ms);
        let short_fx = ctx
            .store
            .venue_quote_to_usdt_rate_at(short_ex, symbol, ctx.now_ms);
        let long_buy = long_book.vwap_buy_by_quote((ctx.cfg.target_notional_usd / long_fx).round_dp(4))?;
        let base_qty = long_buy.base_qty.round_dp(6);
        if base_qty <= Decimal::ZERO || long_buy.avg_price <= Decimal::ZERO {
            return None;
        }
        let short_sell = short_book.vwap_sell_base(base_qty)?;

        let long_px_usdt = long_buy.avg_price * long_fx;
        let short_px_usdt = short_sell.avg_price * short_fx;
        let entry_spread_bps = ((short_px_usdt - long_px_usdt) / long_px_usdt) * dec!(10000);
        // 严格限制跨所费率套利的进场逆向基差上限（最多允许 -3 bps），避免市价建仓瞬间吃掉 20~30 bps 负基差导致数天无法回本
        let max_cross_adverse_basis_bps = ctx.cfg.max_adverse_basis_bps.min(dec!(3.0));
        if entry_spread_bps < -max_cross_adverse_basis_bps
            || entry_spread_bps.abs() > MAX_RATIONAL_FUNDING_BASIS_BPS
        {
            return None;
        }

        let involves_hl =
            (long_ex == ExchangeId::Hyperliquid) != (short_ex == ExchangeId::Hyperliquid);
        let fx_cushion_bps = if involves_hl {
            CROSS_STABLE_FUNDING_FX_CUSHION_BPS
        } else {
            Decimal::ZERO
        };
        // 按完整开平仓双程（2x）Taker 手续费核算净利，避免仅扣单程手续费导致进场即亏损
        let round_trip_fees_bps = (ctx.exchanges.get(long_ex).perp_taker_fee_bps
            + ctx.exchanges.get(short_ex).perp_taker_fee_bps)
            * dec!(2)
            + fx_cushion_bps;
        let gross_edge_bps = expected_carry_48h_bps + entry_spread_bps;
        let net_edge_bps = gross_edge_bps - round_trip_fees_bps;
        if net_edge_bps < dec!(1.5) {
            return None;
        }

        let cycle_tag = if long_ex == ExchangeId::Hyperliquid || short_ex == ExchangeId::Hyperliquid
        {
            " [1h Hourly Carry]"
        } else {
            ""
        };
        let actual_notional = (base_qty * long_px_usdt).round_dp(2);
        let expected_profit_usd = (actual_notional * (net_edge_bps / dec!(10000))).round_dp(4);
        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::FundingRate,
            route_key: format!(
                "cross_funding:{}:{}:{}",
                symbol,
                long_ex.as_str(),
                short_ex.as_str()
            ),
            summary: format!(
                "{} Cross-Perp Carry{}: Long {} ({:+.2}bps/{}h) / Short {} ({:+.2}bps/{}h) => Equiv +{:.2}bps/8h ({:.1}% APR)",
                symbol,
                cycle_tag,
                long_ex,
                long_bps,
                long_hrs,
                short_ex,
                short_bps,
                short_hrs,
                diff_8h_bps,
                diff_apr_pct
            ),
            gross_edge_bps: gross_edge_bps.round_dp(2),
            estimated_fees_bps: round_trip_fees_bps.round_dp(2),
            net_edge_bps: net_edge_bps.round_dp(2),
            notional_usd: actual_notional,
            expected_profit_usd,
            annualized_yield_pct: Some(diff_apr_pct.round_dp(2)),
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: long_ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: long_buy.avg_price.round_dp(6),
                    quantity: base_qty,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: short_ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: short_sell.avg_price.round_dp(6),
                    quantity: base_qty,
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    /// 使用实例默认或覆盖配置执行单次资金费率扫描。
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
