use std::sync::OnceLock;

use dashmap::DashMap;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::{ExchangesConfig, SpatialStrategyConfig, SystemConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::positions::InventoryRebalancer;
use crate::strategy::ArbitrageStrategy;
use crate::types::{
    ArbitrageOpportunity, ExchangeId, InstrumentType, OrderBookSnapshot, PlannedLeg, Side,
    StrategyKind,
};

/// 空间类与做市对冲类策略的最大合理毛价差上限（超过 150 bps 交由插针脱钩狙击引擎与充提校验接管）。
const MAX_RATIONAL_SPATIAL_SPREAD_BPS: Decimal = dec!(150.0);
/// 被动做市挂单允许的目标所自身买卖盘口最大点差（防止宽点差空盘口产生虚假挂单套利信号）。
const MAX_MAKER_BOOK_SPREAD_BPS: Decimal = dec!(22.0);
/// 主从被动做市挂单逆向选择安全缓冲（bps）。
const MAKER_ADVERSE_SELECTION_BPS: Decimal = dec!(1.8);
/// 主所卖价相对从所卖一价的最小领先比例（允许最多落后 8 bps 内贴盘挂买单捕捉主从收敛）。
const MAKER_ANCHOR_LEAD_FLOOR: Decimal = dec!(0.9992);
/// 永续合约被动挂单默认费率上限（bps）。
const PERP_MAKER_FEE_CAP_BPS: Decimal = dec!(2.0);
/// 跨所永续基差均值回归环形采样窗口容量。
const SPREAD_RING_CAPACITY: usize = 48;
/// 跨所永续基差两次有效采样的最小时间间隔（毫秒）。
const SPREAD_SAMPLE_INTERVAL_MS: i64 = 1_500;
/// 触发永续基差 Z-Score 均值回归所需的最小历史样本数。
const MIN_ZSCORE_SAMPLES: usize = 12;
/// 触发永续基差均值回归的最小 Z-Score 倍数。
const MIN_BASIS_ZSCORE: Decimal = dec!(2.2);
/// Z-Score 分母标准差下限（bps），避免极低波动期微小抖动误触发。
const MIN_STD_DEV_FLOOR_BPS: Decimal = dec!(1.2);
/// 跨越 `USDC` 与 `USDT` 不同稳定币结算所建仓时的汇率摩擦缓冲（bps）。
const CROSS_STABLE_FX_CUSHION_BPS: Decimal = dec!(0.5);

type SpreadPairKey = (ExchangeId, ExchangeId, String);

/// 固定容量的跨所永续价差环形统计窗口，零堆分配维护滚动均值与标准差。
#[derive(Clone)]
struct RollingSpreadWindow {
    samples: [f64; SPREAD_RING_CAPACITY],
    len: usize,
    cursor: usize,
    last_sample_ms: i64,
}

impl Default for RollingSpreadWindow {
    fn default() -> Self {
        Self {
            samples: [0.0; SPREAD_RING_CAPACITY],
            len: 0,
            cursor: 0,
            last_sample_ms: i64::MIN,
        }
    }
}

impl RollingSpreadWindow {
    /// 按采样间隔追加最新中间价差样本（bps）。
    fn observe(&mut self, spread_bps: f64, now_ms: i64) {
        if now_ms.saturating_sub(self.last_sample_ms) < SPREAD_SAMPLE_INTERVAL_MS {
            return;
        }
        self.samples[self.cursor] = spread_bps;
        self.cursor = (self.cursor + 1) % SPREAD_RING_CAPACITY;
        if self.len < SPREAD_RING_CAPACITY {
            self.len += 1;
        }
        self.last_sample_ms = now_ms;
    }

    /// 计算当前窗口内的均值与总体标准差（样本数不足时返回 `None`）。
    fn mean_and_std(&self) -> Option<(Decimal, Decimal)> {
        if self.len < MIN_ZSCORE_SAMPLES {
            return None;
        }
        let slice = &self.samples[..self.len];
        let count = self.len as f64;
        let mean = slice.iter().sum::<f64>() / count;
        let variance = slice
            .iter()
            .map(|v| {
                let diff = *v - mean;
                diff * diff
            })
            .sum::<f64>()
            / count;
        let std_dev = variance.sqrt();
        let mean_dec = Decimal::from_f64_retain(mean)?.round_dp(4);
        let std_dec = Decimal::from_f64_retain(std_dev)?.round_dp(4);
        Some((mean_dec, std_dec))
    }
}

fn global_spread_windows() -> &'static DashMap<SpreadPairKey, RollingSpreadWindow> {
    static WINDOWS: OnceLock<DashMap<SpreadPairKey, RollingSpreadWindow>> = OnceLock::new();
    WINDOWS.get_or_init(DashMap::new)
}

fn decimal_to_f64(val: Decimal) -> f64 {
    (val.mantissa() as f64) / 10f64.powi(val.scale() as i32)
}

fn anchor_tier_rank(ex: ExchangeId) -> u8 {
    match ex {
        ExchangeId::Binance => 0,
        ExchangeId::Okx => 1,
        ExchangeId::Bybit => 2,
        ExchangeId::Astralx | ExchangeId::Hotcoin | ExchangeId::Hyperliquid => 3,
    }
}

/// 校验被动挂单所（`maker_ex`）与主动对冲锚定所（`anchor_ex`）的角色组合是否安全有效。
/// 除传统「二线/滞后所挂单 + 一线 CEX 对冲」外，支持「一线极速撤单 CEX（2~7ms WS）挂单 + Hyperliquid 链上深盘 IOC 吃单对冲」，解决实盘禁止链上挂 Maker 单后的策略角色死锁。
fn is_valid_maker_hedge_pair(
    maker_ex: ExchangeId,
    anchor_ex: ExchangeId,
    strict_sell_lag: bool,
) -> bool {
    if anchor_ex == ExchangeId::Hyperliquid {
        return anchor_tier_rank(maker_ex) <= 2;
    }
    if anchor_tier_rank(anchor_ex) > 2 {
        return false;
    }
    if strict_sell_lag {
        anchor_tier_rank(maker_ex) > anchor_tier_rank(anchor_ex)
    } else {
        anchor_tier_rank(maker_ex) >= anchor_tier_rank(anchor_ex)
    }
}

/// 跨所空间、主从做市对冲与双永续价差扫描共享只读上下文（收敛方法入参 <= 5 个）。
struct SpatialScanContext<'a> {
    cfg: &'a SpatialStrategyConfig,
    store: &'a MarketStore,
    exchanges: &'a ExchangesConfig,
    portfolio: Option<&'a AccountPortfolio>,
    now_ms: i64,
}

impl<'a> SpatialScanContext<'a> {
    /// 按主从非对称毫秒级新鲜度与底层连接存活状态获取有效盘口快照。
    fn fresh_book(
        &self,
        ex: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<std::sync::Arc<OrderBookSnapshot>> {
        self.store
            .get_fresh_strategy_book(ex, symbol, instrument, self.now_ms, false)
    }

    /// 检查交易腿所在一线主盘是否正处于不利方向的瞬时强平/毒流冲击中。
    fn has_toxic_anchor_flow(&self, ex: ExchangeId, symbol: &str, side: Side) -> bool {
        self.store
            .detect_adverse_toxic_jump(ex, symbol, side, self.now_ms)
            .is_some()
    }

    /// 返回指定交易所盘口价格折算为统一 `USDT` 计价的实时汇率乘数。
    fn quote_fx(&self, ex: ExchangeId, symbol: &str) -> Decimal {
        self.store
            .venue_quote_to_usdt_rate_at(ex, symbol, self.now_ms)
    }

    /// 判断双腿交易是否跨越 `USDC` 与 `USDT` 结算所，返回汇率摩擦缓冲（bps）。
    fn cross_stable_fx_cushion_bps(ex_a: ExchangeId, ex_b: ExchangeId, symbol: &str) -> Decimal {
        let involves_hl = (ex_a == ExchangeId::Hyperliquid) != (ex_b == ExchangeId::Hyperliquid);
        if involves_hl && symbol.ends_with("/USDT") {
            CROSS_STABLE_FX_CUSHION_BPS
        } else {
            Decimal::ZERO
        }
    }
}

/// 跨所空间与衍生品价差策略引擎：统一评估现货双吃、双永续极速价差、主从被动做市对冲及永续基差均值回归四类算法。
#[derive(Default)]
pub struct SpatialArbitrageStrategy {
    override_cfg: Option<SpatialStrategyConfig>,
}

impl SpatialArbitrageStrategy {
    /// 使用指定静态配置构造空间套利策略实例。
    pub fn new(config: SpatialStrategyConfig) -> Self {
        Self {
            override_cfg: Some(config),
        }
    }

    /// 构造跟随运行时配置热更新的动态空间套利策略实例。
    pub fn dynamic() -> Self {
        Self { override_cfg: None }
    }

    /// 预热指定交易所对的永续历史价差基线（供回测与确定性单元测试注入滚动样本）。
    pub fn seed_perp_spread_history(
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
        symbol: &str,
        historical_spreads_bps: &[Decimal],
        base_ts_ms: i64,
    ) {
        let key = (buy_ex, sell_ex, symbol.to_string());
        let mut win = RollingSpreadWindow::default();
        for (idx, val) in historical_spreads_bps.iter().enumerate() {
            let ts = base_ts_ms + (idx as i64) * (SPREAD_SAMPLE_INTERVAL_MS + 10);
            win.observe(decimal_to_f64(*val), ts);
        }
        global_spread_windows().insert(key, win);
    }

    /// 清空全局跨所永续价差统计缓存。
    pub fn clear_perp_spread_history() {
        global_spread_windows().clear();
    }

    /// 使用给定配置与交易所参数扫描配置的全部交易对。
    pub fn evaluate_with_config(
        cfg: &SpatialStrategyConfig,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let ctx = SpatialScanContext {
            cfg,
            store,
            exchanges,
            portfolio,
            now_ms,
        };
        Self::evaluate_slice(&ctx, &cfg.symbols)
    }

    /// 针对脏币对切片直接评估四类跨所空间与永续价差机会，避免热路径克隆配置。
    pub fn evaluate_for_symbols(
        sys_cfg: &SystemConfig,
        symbols: &[String],
        store: &MarketStore,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let ctx = SpatialScanContext {
            cfg: &sys_cfg.strategies.spatial,
            store,
            exchanges: &sys_cfg.exchanges,
            portfolio,
            now_ms,
        };
        Self::evaluate_slice(&ctx, symbols)
    }

    fn evaluate_slice(
        ctx: &SpatialScanContext<'_>,
        symbols: &[String],
    ) -> Vec<ArbitrageOpportunity> {
        let mut opportunities = Vec::new();
        let active_exchanges = ctx.exchanges.enabled_exchanges();
        if active_exchanges.len() < 2 || ctx.cfg.target_notional_usd <= Decimal::ZERO {
            return opportunities;
        }

        for symbol in symbols {
            for &buy_ex in &active_exchanges {
                for &sell_ex in &active_exchanges {
                    if buy_ex == sell_ex {
                        continue;
                    }
                    if let Some(opp) = Self::evaluate_spot_taker_pair(ctx, symbol, buy_ex, sell_ex)
                    {
                        opportunities.push(opp);
                    }
                    if let Some(opp) = Self::evaluate_perp_taker_pair(ctx, symbol, buy_ex, sell_ex)
                    {
                        opportunities.push(opp);
                    }
                    if let Some(opp) =
                        Self::evaluate_lead_lag_maker_taker(ctx, symbol, buy_ex, sell_ex)
                    {
                        opportunities.push(opp);
                    }
                    if let Some(opp) =
                        Self::evaluate_lead_lag_sell_maker_taker(ctx, symbol, buy_ex, sell_ex)
                    {
                        opportunities.push(opp);
                    }
                    if let Some(opp) =
                        Self::evaluate_perp_basis_zscore_pair(ctx, symbol, buy_ex, sell_ex)
                    {
                        opportunities.push(opp);
                    }
                }
            }
        }

        opportunities.sort_by_key(|a| std::cmp::Reverse(a.net_edge_bps));
        opportunities
    }

    /// 算法 1 (`spatial:`): 跨所现货双边吃单套利（Spot Taker Buy + Spot Taker Sell）。
    fn evaluate_spot_taker_pair(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        if ctx.has_toxic_anchor_flow(buy_ex, symbol, Side::Buy)
            || ctx.has_toxic_anchor_flow(sell_ex, symbol, Side::Sell)
        {
            return None;
        }
        let target_quote = ctx.cfg.target_notional_usd;
        let min_cov = ctx.cfg.min_depth_coverage_ratio.max(dec!(1.0));
        let buy_book = ctx.fresh_book(buy_ex, symbol, InstrumentType::Spot)?;
        let sell_book = ctx.fresh_book(sell_ex, symbol, InstrumentType::Spot)?;
        let buy_fx = ctx.quote_fx(buy_ex, symbol);
        let sell_fx = ctx.quote_fx(sell_ex, symbol);
        if buy_book.best_bid().is_none()
            || sell_book.best_bid()?.price * sell_fx <= buy_book.best_ask()?.price * buy_fx
        {
            return None;
        }
        let target_buy_native = (target_quote / buy_fx).round_dp(4);
        if buy_book.total_ask_quote_depth() < target_buy_native * min_cov {
            return None;
        }

        let buy_fill = buy_book.vwap_buy_by_quote(target_buy_native)?;
        let base_qty = buy_fill.base_qty.round_dp(6);
        if base_qty <= Decimal::ZERO || sell_book.total_bid_base_depth() < base_qty * min_cov {
            return None;
        }
        let sell_fill = sell_book.vwap_sell_base(base_qty)?;
        let actual_buy_quote = base_qty * buy_fill.avg_price * buy_fx;
        if actual_buy_quote <= Decimal::ZERO {
            return None;
        }
        let sell_quote_usdt = sell_fill.quote_qty * sell_fx;

        let buy_fee = actual_buy_quote * ctx.exchanges.taker_fee_rate(buy_ex, InstrumentType::Spot);
        let sell_fee =
            sell_quote_usdt * ctx.exchanges.taker_fee_rate(sell_ex, InstrumentType::Spot);
        let fx_cushion_bps = SpatialScanContext::cross_stable_fx_cushion_bps(buy_ex, sell_ex, symbol);
        let slip_usd =
            actual_buy_quote * ((ctx.cfg.slippage_buffer_bps + fx_cushion_bps) / dec!(10000));
        let gross_usd = sell_quote_usdt - actual_buy_quote;
        let net_usd = gross_usd - buy_fee - sell_fee - slip_usd;
        let gross_bps = (gross_usd / actual_buy_quote) * dec!(10000);
        let fees_bps = ((buy_fee + sell_fee + slip_usd) / actual_buy_quote) * dec!(10000);
        let net_bps = (net_usd / actual_buy_quote) * dec!(10000);

        let skew_adj = ctx
            .portfolio
            .map(|pf| {
                InventoryRebalancer::route_skew_threshold_adjustment_bps(
                    pf,
                    buy_ex,
                    sell_ex,
                    symbol,
                    ctx.cfg.inventory_skew_bias_bps,
                )
            })
            .unwrap_or(Decimal::ZERO);
        let min_req_bps = (ctx.cfg.min_net_spread_bps + skew_adj).max(dec!(1.0));
        if net_bps < min_req_bps || net_usd <= Decimal::ZERO {
            return None;
        }

        let skew_note = if skew_adj.abs() >= dec!(0.1) {
            format!(" [skew {:+.2}bps]", skew_adj)
        } else {
            String::new()
        };
        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            route_key: format!(
                "spatial:{}:{}:{}",
                symbol,
                buy_ex.as_str(),
                sell_ex.as_str()
            ),
            summary: format!(
                "{} Buy {} @ {} -> Sell {} @ {} (+{:.2} bps net){}",
                symbol,
                buy_ex,
                buy_fill.avg_price.round_dp(4),
                sell_ex,
                sell_fill.avg_price.round_dp(4),
                net_bps,
                skew_note
            ),
            gross_edge_bps: gross_bps.round_dp(2),
            estimated_fees_bps: fees_bps.round_dp(2),
            net_edge_bps: net_bps.round_dp(2),
            notional_usd: actual_buy_quote.round_dp(2),
            expected_profit_usd: net_usd.round_dp(4),
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: buy_ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Buy,
                    expected_price: buy_fill.avg_price.round_dp(6),
                    quantity: base_qty,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: sell_ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Spot,
                    side: Side::Sell,
                    expected_price: sell_fill.avg_price.round_dp(6),
                    quantity: base_qty,
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    /// 算法 2 (`perp_spatial:`): 跨所双永续合约极速价差套利（Perp Long Taker + Perp Short Taker，无需预置现货库存且双边合约费率更低）。
    fn evaluate_perp_taker_pair(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        if ctx.has_toxic_anchor_flow(buy_ex, symbol, Side::Buy)
            || ctx.has_toxic_anchor_flow(sell_ex, symbol, Side::Sell)
        {
            return None;
        }
        let target_quote = ctx.cfg.target_notional_usd;
        let min_cov = ctx.cfg.min_depth_coverage_ratio.max(dec!(1.0));
        let buy_book = ctx.fresh_book(buy_ex, symbol, InstrumentType::Perp)?;
        let sell_book = ctx.fresh_book(sell_ex, symbol, InstrumentType::Perp)?;
        let buy_fx = ctx.quote_fx(buy_ex, symbol);
        let sell_fx = ctx.quote_fx(sell_ex, symbol);
        if sell_book.best_bid()?.price * sell_fx <= buy_book.best_ask()?.price * buy_fx {
            return None;
        }
        let target_buy_native = (target_quote / buy_fx).round_dp(4);
        if buy_book.total_ask_quote_depth() < target_buy_native * min_cov {
            return None;
        }

        let buy_fill = buy_book.vwap_buy_by_quote(target_buy_native)?;
        let base_qty = buy_fill.base_qty.round_dp(6);
        if base_qty <= Decimal::ZERO || sell_book.total_bid_base_depth() < base_qty * min_cov {
            return None;
        }
        let sell_fill = sell_book.vwap_sell_base(base_qty)?;
        let actual_quote = base_qty * buy_fill.avg_price * buy_fx;
        if actual_quote <= Decimal::ZERO {
            return None;
        }
        let sell_quote_usdt = sell_fill.quote_qty * sell_fx;

        let buy_fee = actual_quote * ctx.exchanges.taker_fee_rate(buy_ex, InstrumentType::Perp);
        let sell_fee =
            sell_quote_usdt * ctx.exchanges.taker_fee_rate(sell_ex, InstrumentType::Perp);
        let fx_cushion_bps = SpatialScanContext::cross_stable_fx_cushion_bps(buy_ex, sell_ex, symbol);
        let slip_usd =
            actual_quote * ((ctx.cfg.slippage_buffer_bps + fx_cushion_bps) / dec!(10000));
        let gross_usd = sell_quote_usdt - actual_quote;
        let net_usd = gross_usd - buy_fee - sell_fee - slip_usd;
        let gross_bps = (gross_usd / actual_quote) * dec!(10000);
        if gross_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }
        let fees_bps = ((buy_fee + sell_fee + slip_usd) / actual_quote) * dec!(10000);
        let net_bps = (net_usd / actual_quote) * dec!(10000);
        let min_req_bps = (ctx.cfg.min_net_spread_bps * dec!(0.35)).max(dec!(1.2));
        if net_bps < min_req_bps || net_usd <= Decimal::ZERO {
            return None;
        }

        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            route_key: format!(
                "perp_spatial:{}:{}:{}",
                symbol,
                buy_ex.as_str(),
                sell_ex.as_str()
            ),
            summary: format!(
                "{} Dual-Perp Long {} @ {} / Short {} @ {} (+{:.2} bps net)",
                symbol,
                buy_ex,
                buy_fill.avg_price.round_dp(4),
                sell_ex,
                sell_fill.avg_price.round_dp(4),
                net_bps
            ),
            gross_edge_bps: gross_bps.round_dp(2),
            estimated_fees_bps: fees_bps.round_dp(2),
            net_edge_bps: net_bps.round_dp(2),
            notional_usd: actual_quote.round_dp(2),
            expected_profit_usd: net_usd.round_dp(4),
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: buy_ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: buy_fill.avg_price.round_dp(6),
                    quantity: base_qty,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: sell_ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: sell_fill.avg_price.round_dp(6),
                    quantity: base_qty,
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    /// 算法 3 (`maker_taker:`): 主从所滞后被动做市对冲（在滞后从盘紧点差 BBO 挂 Post-Only 被动单省手续费 + 主流锚定所永续合约吃单对冲）。
    fn evaluate_lead_lag_maker_taker(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        maker_ex: ExchangeId,
        anchor_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        if !is_valid_maker_hedge_pair(maker_ex, anchor_ex, false)
            || ctx.has_toxic_anchor_flow(anchor_ex, symbol, Side::Sell)
        {
            return None;
        }
        let anchor_perp = ctx.fresh_book(anchor_ex, symbol, InstrumentType::Perp)?;
        let (maker_inst, maker_book, maker_fee_bps) =
            Self::select_tight_maker_book(ctx, maker_ex, symbol)?;
        let maker_bid = maker_book.best_bid()?.price;
        let maker_ask = maker_book.best_ask()?.price;
        if maker_bid <= Decimal::ZERO {
            return None;
        }
        let maker_fx = ctx.quote_fx(maker_ex, symbol);
        let anchor_fx = ctx.quote_fx(anchor_ex, symbol);
        let maker_bid_usdt = maker_bid * maker_fx;
        let maker_ask_usdt = maker_ask * maker_fx;

        let base_qty = (ctx.cfg.target_notional_usd / maker_bid_usdt).round_dp(6);
        if base_qty <= Decimal::ZERO {
            return None;
        }
        let anchor_sell = anchor_perp.vwap_sell_base(base_qty)?;
        let anchor_sell_usdt = anchor_sell.avg_price * anchor_fx;
        if anchor_sell_usdt < maker_ask_usdt * MAKER_ANCHOR_LEAD_FLOOR {
            return None;
        }

        let gross_bps = ((anchor_sell_usdt - maker_bid_usdt) / maker_bid_usdt) * dec!(10000);
        if gross_bps <= Decimal::ZERO || gross_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }
        let anchor_taker_bps = ctx.exchanges.get(anchor_ex).perp_taker_fee_bps;
        let fx_cushion_bps =
            SpatialScanContext::cross_stable_fx_cushion_bps(maker_ex, anchor_ex, symbol);
        let total_cost_bps =
            maker_fee_bps + anchor_taker_bps + MAKER_ADVERSE_SELECTION_BPS + fx_cushion_bps;
        let net_bps = gross_bps - total_cost_bps;
        let min_req_bps = (ctx.cfg.min_net_spread_bps * dec!(0.35)).max(dec!(1.2));
        if net_bps < min_req_bps {
            return None;
        }

        let notional_usd = (base_qty * maker_bid_usdt).round_dp(2);
        let expected_profit_usd = ((notional_usd * net_bps) / dec!(10000)).round_dp(4);
        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            route_key: format!(
                "maker_taker:{}:{}:{}",
                symbol,
                maker_ex.as_str(),
                anchor_ex.as_str()
            ),
            summary: format!(
                "{} Post-Only {:?} Buy {} @ {} -> Perp Hedge {} @ {} (+{:.2} bps net)",
                symbol,
                maker_inst,
                maker_ex,
                maker_bid.round_dp(4),
                anchor_ex,
                anchor_sell.avg_price.round_dp(4),
                net_bps
            ),
            gross_edge_bps: gross_bps.round_dp(2),
            estimated_fees_bps: total_cost_bps.round_dp(2),
            net_edge_bps: net_bps.round_dp(2),
            notional_usd,
            expected_profit_usd,
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: maker_ex,
                    symbol: symbol.to_string(),
                    instrument: maker_inst,
                    side: Side::Buy,
                    expected_price: maker_bid.round_dp(6),
                    quantity: base_qty,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: anchor_ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: anchor_sell.avg_price.round_dp(6),
                    quantity: base_qty,
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    /// 算法 3b (`maker_taker:...sell-...`): 主从所反向被动做市对冲（从盘高估滞后时在卖一挂 Post-Only 卖单 + 一线锚定所永续买入对冲）。
    fn evaluate_lead_lag_sell_maker_taker(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        anchor_ex: ExchangeId,
        maker_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        if !is_valid_maker_hedge_pair(maker_ex, anchor_ex, true)
            || ctx.has_toxic_anchor_flow(anchor_ex, symbol, Side::Buy)
        {
            return None;
        }
        let anchor_perp = ctx.fresh_book(anchor_ex, symbol, InstrumentType::Perp)?;
        let (maker_inst, maker_book, maker_fee_bps) =
            Self::select_tight_maker_book(ctx, maker_ex, symbol)?;
        let maker_bid = maker_book.best_bid()?.price;
        let maker_ask = maker_book.best_ask()?.price;
        if maker_ask <= Decimal::ZERO || maker_bid <= Decimal::ZERO {
            return None;
        }
        let maker_fx = ctx.quote_fx(maker_ex, symbol);
        let anchor_fx = ctx.quote_fx(anchor_ex, symbol);
        let maker_bid_usdt = maker_bid * maker_fx;
        let maker_ask_usdt = maker_ask * maker_fx;

        let base_qty = (ctx.cfg.target_notional_usd / maker_ask_usdt).round_dp(6);
        if base_qty <= Decimal::ZERO {
            return None;
        }
        if maker_inst == InstrumentType::Spot {
            if let Some(pf) = ctx.portfolio {
                let base_asset = crate::types::split_symbol(symbol).map_or(symbol, |(b, _)| b);
                if pf.spot_balance(maker_ex, base_asset) < base_qty {
                    return None;
                }
            }
        }

        let anchor_buy = anchor_perp.vwap_buy_base(base_qty)?;
        let anchor_buy_usdt = anchor_buy.avg_price * anchor_fx;
        if anchor_buy_usdt <= Decimal::ZERO
            || anchor_buy_usdt * MAKER_ANCHOR_LEAD_FLOOR > maker_bid_usdt
        {
            return None;
        }

        let gross_bps = ((maker_ask_usdt - anchor_buy_usdt) / anchor_buy_usdt) * dec!(10000);
        if gross_bps <= Decimal::ZERO || gross_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }
        let anchor_taker_bps = ctx.exchanges.get(anchor_ex).perp_taker_fee_bps;
        let fx_cushion_bps =
            SpatialScanContext::cross_stable_fx_cushion_bps(maker_ex, anchor_ex, symbol);
        let total_cost_bps =
            maker_fee_bps + anchor_taker_bps + MAKER_ADVERSE_SELECTION_BPS + fx_cushion_bps;
        let net_bps = gross_bps - total_cost_bps;
        let min_req_bps = (ctx.cfg.min_net_spread_bps * dec!(0.35)).max(dec!(1.2));
        if net_bps < min_req_bps {
            return None;
        }

        let notional_usd = (base_qty * maker_ask_usdt).round_dp(2);
        let expected_profit_usd = ((notional_usd * net_bps) / dec!(10000)).round_dp(4);
        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            route_key: format!(
                "maker_taker:{}:sell-{}:buy-{}",
                symbol,
                maker_ex.as_str(),
                anchor_ex.as_str()
            ),
            summary: format!(
                "{} Post-Only {:?} Sell {} @ {} -> Perp Buy Hedge {} @ {} (+{:.2} bps net)",
                symbol,
                maker_inst,
                maker_ex,
                maker_ask.round_dp(4),
                anchor_ex,
                anchor_buy.avg_price.round_dp(4),
                net_bps
            ),
            gross_edge_bps: gross_bps.round_dp(2),
            estimated_fees_bps: total_cost_bps.round_dp(2),
            net_edge_bps: net_bps.round_dp(2),
            notional_usd,
            expected_profit_usd,
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: maker_ex,
                    symbol: symbol.to_string(),
                    instrument: maker_inst,
                    side: Side::Sell,
                    expected_price: maker_ask.round_dp(6),
                    quantity: base_qty,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: anchor_ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: anchor_buy.avg_price.round_dp(6),
                    quantity: base_qty,
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    /// 优先挑选目标从盘点差收敛（`<= 22 bps`）且挂单费率更低的永续或现货盘口用于 Post-Only 被动做市。
    fn select_tight_maker_book(
        ctx: &SpatialScanContext<'_>,
        maker_ex: ExchangeId,
        symbol: &str,
    ) -> Option<(InstrumentType, std::sync::Arc<OrderBookSnapshot>, Decimal)> {
        let ex_cfg = ctx.exchanges.get(maker_ex);
        if let Some(perp_book) = ctx.fresh_book(maker_ex, symbol, InstrumentType::Perp) {
            if perp_book
                .spread_bps()
                .is_some_and(|sp| sp >= Decimal::ZERO && sp <= MAX_MAKER_BOOK_SPREAD_BPS)
            {
                let perp_maker_bps = ex_cfg.maker_fee_bps.min(PERP_MAKER_FEE_CAP_BPS);
                return Some((InstrumentType::Perp, perp_book, perp_maker_bps));
            }
        }
        let spot_book = ctx.fresh_book(maker_ex, symbol, InstrumentType::Spot)?;
        let sp = spot_book.spread_bps()?;
        if sp < Decimal::ZERO || sp > MAX_MAKER_BOOK_SPREAD_BPS {
            return None;
        }
        Some((InstrumentType::Spot, spot_book, ex_cfg.maker_fee_bps))
    }

    /// 算法 4 (`basis_mr:`): 跨所双永续价差 / 基差 Z-Score 统计均值回归套利（捕捉相对历史滚动基线的异常偏离）。
    fn evaluate_perp_basis_zscore_pair(
        ctx: &SpatialScanContext<'_>,
        symbol: &str,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
    ) -> Option<ArbitrageOpportunity> {
        let buy_book = ctx.fresh_book(buy_ex, symbol, InstrumentType::Perp)?;
        let sell_book = ctx.fresh_book(sell_ex, symbol, InstrumentType::Perp)?;
        let buy_fx = ctx.quote_fx(buy_ex, symbol);
        let sell_fx = ctx.quote_fx(sell_ex, symbol);
        let buy_mid = buy_book.mid_price()? * buy_fx;
        let sell_mid = sell_book.mid_price()? * sell_fx;
        if buy_mid <= Decimal::ZERO {
            return None;
        }
        let mid_spread_bps = ((sell_mid - buy_mid) / buy_mid) * dec!(10000);
        if mid_spread_bps.abs() > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }

        let key = (buy_ex, sell_ex, symbol.to_string());
        let stats_opt = {
            let mut entry = global_spread_windows().entry(key).or_default();
            let stats = entry.mean_and_std();
            entry.observe(decimal_to_f64(mid_spread_bps), ctx.now_ms);
            stats
        };
        let (mean_bps, raw_std_bps) = stats_opt?;
        let std_bps = raw_std_bps.max(MIN_STD_DEV_FLOOR_BPS);

        let buy_fill = buy_book.vwap_buy_by_quote((ctx.cfg.target_notional_usd / buy_fx).round_dp(4))?;
        let base_qty = buy_fill.base_qty.round_dp(6);
        if base_qty <= Decimal::ZERO {
            return None;
        }
        let sell_fill = sell_book.vwap_sell_base(base_qty)?;
        let buy_exec_usdt = buy_fill.avg_price * buy_fx;
        let sell_exec_usdt = sell_fill.avg_price * sell_fx;
        let exec_spread_bps = ((sell_exec_usdt - buy_exec_usdt) / buy_exec_usdt) * dec!(10000);
        let reversion_bps = exec_spread_bps - mean_bps;
        if reversion_bps <= Decimal::ZERO || reversion_bps > MAX_RATIONAL_SPATIAL_SPREAD_BPS {
            return None;
        }

        let z_score = reversion_bps / std_bps;
        if z_score < MIN_BASIS_ZSCORE {
            return None;
        }
        let fx_cushion_bps = SpatialScanContext::cross_stable_fx_cushion_bps(buy_ex, sell_ex, symbol);
        let entry_fees_bps = ctx.exchanges.get(buy_ex).perp_taker_fee_bps
            + ctx.exchanges.get(sell_ex).perp_taker_fee_bps
            + ctx.cfg.slippage_buffer_bps
            + fx_cushion_bps;
        let net_reversion_bps = reversion_bps - entry_fees_bps;
        let min_req_bps = (ctx.cfg.min_net_spread_bps * dec!(0.35)).max(dec!(1.5));
        if net_reversion_bps < min_req_bps {
            return None;
        }

        let notional_usd = (base_qty * buy_exec_usdt).round_dp(2);
        let expected_profit_usd = ((notional_usd * net_reversion_bps) / dec!(10000)).round_dp(4);
        Some(ArbitrageOpportunity {
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            route_key: format!(
                "basis_mr:{}:{}:{}",
                symbol,
                buy_ex.as_str(),
                sell_ex.as_str()
            ),
            summary: format!(
                "{} Perp Z-Score={:.2} Long {} @ {} / Short {} @ {} (Spread {:+.1} vs Mean {:+.1} bps, +{:.2} bps net)",
                symbol,
                z_score,
                buy_ex,
                buy_fill.avg_price.round_dp(4),
                sell_ex,
                sell_fill.avg_price.round_dp(4),
                exec_spread_bps,
                mean_bps,
                net_reversion_bps
            ),
            gross_edge_bps: reversion_bps.round_dp(2),
            estimated_fees_bps: entry_fees_bps.round_dp(2),
            net_edge_bps: net_reversion_bps.round_dp(2),
            notional_usd,
            expected_profit_usd,
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: buy_ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: buy_fill.avg_price.round_dp(6),
                    quantity: base_qty,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: sell_ex,
                    symbol: symbol.to_string(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: sell_fill.avg_price.round_dp(6),
                    quantity: base_qty,
                },
            ],
            detected_at_ms: ctx.now_ms,
        })
    }

    /// 使用实例绑定的默认或覆盖配置执行单次空间策略扫描。
    pub fn evaluate(
        &self,
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let fallback = SystemConfig::default().strategies.spatial;
        let cfg = self.override_cfg.as_ref().unwrap_or(&fallback);
        Self::evaluate_with_config(cfg, store, exchanges, None, now_ms)
    }
}

impl ArbitrageStrategy for SpatialArbitrageStrategy {
    fn kind(&self) -> StrategyKind {
        StrategyKind::Spatial
    }

    fn evaluate_dynamic(
        &self,
        store: &MarketStore,
        sys_cfg: &SystemConfig,
        portfolio: Option<&AccountPortfolio>,
        now_ms: i64,
    ) -> Vec<ArbitrageOpportunity> {
        let cfg = self
            .override_cfg
            .as_ref()
            .unwrap_or(&sys_cfg.strategies.spatial);
        Self::evaluate_with_config(cfg, store, &sys_cfg.exchanges, portfolio, now_ms)
    }
}
