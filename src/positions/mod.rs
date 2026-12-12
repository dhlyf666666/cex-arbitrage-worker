use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::execution::portfolio::AccountPortfolio;
use crate::execution::ExchangeExecutor;
use crate::market::store::MarketStore;
use crate::types::{
    split_symbol, ArbitrageOpportunity, ExchangeId, ExecutionReport, InstrumentType, OrderRequest,
    OrderType, Side, StrategyKind,
};

/// 跨所永续基差均值回归持仓的最大驻留毫秒数（30 分钟超时强制收敛回收资金）。
const MAX_BASIS_MR_HOLD_MS: i64 = 1_800_000;
/// 永续合约单腿触发防强平紧急双边减仓的距离阈值（15%）。
const MIN_SAFE_LIQ_DISTANCE_PCT: Decimal = dec!(15.0);
/// 资金费率持仓允许触发低年化自动平仓的最短持有毫秒数（10 秒）。
const MIN_HOLD_BEFORE_YIELD_EXIT_MS: i64 = 10_000;
/// 永续合约维持保证金安全缓冲比例（1.8%）。
const PERP_MAINT_MARGIN_BUFFER: Decimal = dec!(0.018);

struct HedgedEntryParams<'a> {
    report: &'a ExecutionReport,
    long_leg: &'a crate::types::LegExecutionResult,
    short_leg: &'a crate::types::LegExecutionResult,
    apr_pct: Decimal,
    funding_interval_hours: u32,
    position_archetype: String,
    target_exit_basis_bps: Option<Decimal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionStatus {
    Open,
    Closed,
}

fn default_leverage() -> Decimal {
    dec!(3.0)
}
fn default_margin_ratio() -> Decimal {
    dec!(18.5)
}
fn default_liq_dist() -> Decimal {
    dec!(31.5)
}
fn default_adl() -> u8 {
    2
}
fn default_breakeven() -> Decimal {
    dec!(1.1)
}
fn default_funding_hours() -> u32 {
    8
}
fn default_long_instrument() -> InstrumentType {
    InstrumentType::Spot
}
fn default_position_archetype() -> String {
    "spot_perp_funding".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HedgedPosition {
    pub id: Uuid,
    pub exchange: ExchangeId,
    #[serde(default)]
    pub short_exchange: Option<ExchangeId>,
    #[serde(default = "default_long_instrument")]
    pub long_instrument: InstrumentType,
    #[serde(default = "default_position_archetype")]
    pub position_archetype: String,
    #[serde(default)]
    pub target_exit_basis_bps: Option<Decimal>,
    pub symbol: String,
    pub status: PositionStatus,
    pub base_qty: Decimal,
    pub notional_usd: Decimal,
    pub entry_spot_price: Decimal,
    pub entry_perp_price: Decimal,
    pub entry_basis_bps: Decimal,
    pub current_spot_price: Decimal,
    pub current_perp_price: Decimal,
    pub current_basis_bps: Decimal,
    pub current_apr_pct: Decimal,
    #[serde(default = "default_leverage")]
    pub leverage: Decimal,
    #[serde(default = "default_margin_ratio")]
    pub margin_ratio_pct: Decimal,
    #[serde(default = "default_liq_dist")]
    pub distance_to_liq_pct: Decimal,
    #[serde(default = "default_adl")]
    pub adl_lights: u8,
    #[serde(default = "default_breakeven")]
    pub breakeven_days: Decimal,
    #[serde(default = "default_funding_hours")]
    pub funding_interval_hours: u32,
    pub unrealized_basis_pnl_usd: Decimal,
    pub accrued_funding_usd: Decimal,
    pub funding_settlements_count: u32,
    pub total_fees_usd: Decimal,
    pub net_pnl_usd: Decimal,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub close_reason: Option<String>,
}

impl HedgedPosition {
    /// 返回空头永续腿所在交易所（同所期现时与 `exchange` 一致，跨所双永续时返回 `short_exchange`）。
    pub fn short_venue(&self) -> ExchangeId {
        self.short_exchange.unwrap_or(self.exchange)
    }
}

#[derive(Clone)]
pub struct PositionManager {
    positions: Arc<RwLock<Vec<HedgedPosition>>>,
}

impl PositionManager {
    pub fn new_in_memory() -> Self {
        Self {
            positions: Arc::new(RwLock::new(Vec::new())),
        }
    }

    pub fn open_count(&self) -> usize {
        self.positions
            .read()
            .iter()
            .filter(|p| p.status == PositionStatus::Open)
            .count()
    }

    pub fn has_open_position(&self, exchange: ExchangeId, symbol: &str) -> bool {
        self.positions.read().iter().any(|p| {
            p.status == PositionStatus::Open
                && (p.exchange == exchange || p.short_venue() == exchange)
                && p.symbol == symbol
        })
    }

    /// 检查候选资金费率或基差均值回归机会是否已存在同币对对冲持仓，防止重复叠加敞口。
    pub fn has_open_opportunity_position(&self, opp: &ArbitrageOpportunity) -> bool {
        let Some(leg0) = opp.legs.first() else {
            return false;
        };
        self.positions
            .read()
            .iter()
            .any(|p| p.status == PositionStatus::Open && p.symbol == leg0.symbol)
    }

    /// 根据控制面同步的交易所真实合约持仓自动重建重启前的跨所对冲持仓，并归档外部已平空的持仓记录。
    pub fn reconcile_from_live_perp_positions(
        &self,
        positions: &[(ExchangeId, String, Decimal)],
        store: &MarketStore,
    ) {
        let now_ms = Utc::now().timestamp_millis();
        let mut by_sym: HashMap<String, Vec<(ExchangeId, Decimal)>> = HashMap::new();
        for (ex, sym, qty) in positions {
            if !qty.is_zero() {
                by_sym.entry(sym.clone()).or_default().push((*ex, *qty));
            }
        }

        let mut guard = self.positions.write();
        Self::archive_externally_closed_perp_positions(&mut guard, &by_sym, now_ms);

        for (sym, legs) in &by_sym {
            let already_tracked = guard
                .iter()
                .any(|p| p.status == PositionStatus::Open && &p.symbol == sym);
            if already_tracked {
                continue;
            }
            if let Some(rebuilt) = Self::build_reconciled_hedged_position(sym, legs, store, now_ms) {
                guard.insert(0, rebuilt);
            }
        }
    }

    /// 将交易所侧多空双腿均已归零的本地永续对冲持仓归档为已平仓状态。
    fn archive_externally_closed_perp_positions(
        positions: &mut [HedgedPosition],
        by_sym: &HashMap<String, Vec<(ExchangeId, Decimal)>>,
        now_ms: i64,
    ) {
        for pos in positions.iter_mut() {
            if pos.status != PositionStatus::Open || pos.long_instrument != InstrumentType::Perp {
                continue;
            }
            let legs = by_sym.get(&pos.symbol);
            let has_long = legs.is_some_and(|v| {
                v.iter()
                    .any(|(e, q)| *e == pos.exchange && *q > Decimal::ZERO)
            });
            let has_short = legs.is_some_and(|v| {
                v.iter()
                    .any(|(e, q)| *e == pos.short_venue() && *q < Decimal::ZERO)
            });
            if !has_long && !has_short {
                pos.status = PositionStatus::Closed;
                pos.closed_at_ms = Some(now_ms);
                pos.close_reason = Some("Position closed externally on exchange".to_string());
            }
        }
    }

    /// 在双腿盘口均已就绪时，从交易所实盘对冲净头寸重建本地跨所双永续持仓对象。
    fn build_reconciled_hedged_position(
        sym: &str,
        legs: &[(ExchangeId, Decimal)],
        store: &MarketStore,
        now_ms: i64,
    ) -> Option<HedgedPosition> {
        let &(long_ex, long_qty) = legs.iter().find(|(_, q)| *q > Decimal::ZERO)?;
        let &(short_ex, short_qty) = legs
            .iter()
            .find(|(e, q)| *e != long_ex && *q < Decimal::ZERO)?;
        let hedged_qty = long_qty.min(short_qty.abs()).round_dp(6);
        if hedged_qty <= Decimal::ZERO {
            return None;
        }
        // 双腿盘口未收齐首帧前暂缓重建，防止退化为兜底价 $1 误触发强平距离保护。
        let long_px = store
            .get_book(long_ex, sym, InstrumentType::Perp)
            .and_then(|b| b.mid_price())
            .filter(|px| *px > Decimal::ZERO)?;
        let short_px = store
            .get_book(short_ex, sym, InstrumentType::Perp)
            .and_then(|b| b.mid_price())
            .filter(|px| *px > Decimal::ZERO)?;
        let long_hrs = store.funding_interval_hours(long_ex, sym).max(1);
        let short_hrs = store.funding_interval_hours(short_ex, sym).max(1);
        let init_apr = match (
            store.get_funding(long_ex, sym),
            store.get_funding(short_ex, sym),
        ) {
            (Some(lft), Some(sft)) => (sft.annualized_yield_pct_for_interval(short_hrs)
                - lft.annualized_yield_pct_for_interval(long_hrs))
            .round_dp(2),
            _ => Decimal::ZERO,
        };
        let init_basis_bps = (((short_px - long_px) / long_px) * dec!(10000)).round_dp(2);
        Some(HedgedPosition {
            id: Uuid::new_v4(),
            exchange: long_ex,
            short_exchange: Some(short_ex),
            long_instrument: InstrumentType::Perp,
            position_archetype: "cross_perp_funding".to_string(),
            target_exit_basis_bps: None,
            symbol: sym.to_string(),
            status: PositionStatus::Open,
            base_qty: hedged_qty,
            notional_usd: (hedged_qty * long_px).round_dp(2),
            entry_spot_price: long_px,
            entry_perp_price: short_px,
            entry_basis_bps: init_basis_bps,
            current_spot_price: long_px,
            current_perp_price: short_px,
            current_basis_bps: init_basis_bps,
            current_apr_pct: init_apr,
            leverage: dec!(3.0),
            margin_ratio_pct: dec!(18.5),
            distance_to_liq_pct: dec!(31.5),
            adl_lights: 2,
            breakeven_days: dec!(1.5),
            funding_interval_hours: long_hrs.min(short_hrs),
            unrealized_basis_pnl_usd: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            funding_settlements_count: 0,
            total_fees_usd: Decimal::ZERO,
            net_pnl_usd: Decimal::ZERO,
            opened_at_ms: now_ms,
            closed_at_ms: None,
            close_reason: None,
        })
    }

    /// 统一记录同所期现 (`funding:`)、跨所双永续吃息 (`cross_funding:`) 及跨所基差均值回归 (`basis_mr:`) 对冲持仓。
    pub fn record_hedged_opportunity_entry(
        &self,
        opp: &ArbitrageOpportunity,
        report: &ExecutionReport,
        store: &MarketStore,
    ) {
        let is_basis_mr = opp.route_key.starts_with("basis_mr:");
        if report.strategy != StrategyKind::FundingRate && !is_basis_mr {
            return;
        }
        if report.leg_results.len() < 2 {
            return;
        }
        let (long_leg, short_leg) = if report.leg_results[0].side == Side::Buy {
            (&report.leg_results[0], &report.leg_results[1])
        } else {
            (&report.leg_results[1], &report.leg_results[0])
        };
        if !long_leg.success || !short_leg.success {
            return;
        }
        let apr_pct = opp.annualized_yield_pct.unwrap_or(Decimal::ZERO);
        let long_hrs = store.funding_interval_hours(long_leg.exchange, &long_leg.symbol);
        let short_hrs = store.funding_interval_hours(short_leg.exchange, &short_leg.symbol);
        let eff_interval = if long_leg.instrument == InstrumentType::Perp {
            long_hrs.min(short_hrs)
        } else {
            short_hrs
        };
        let (archetype, target_basis) = if is_basis_mr {
            let entry_basis = ((short_leg.avg_fill_price - long_leg.avg_fill_price)
                / long_leg.avg_fill_price)
                * dec!(10000);
            let target = (entry_basis - opp.gross_edge_bps * dec!(0.75)).round_dp(2);
            ("perp_basis_mr".to_string(), Some(target))
        } else if opp.route_key.starts_with("cross_funding:")
            || long_leg.instrument == InstrumentType::Perp
        {
            ("cross_perp_funding".to_string(), None)
        } else {
            ("spot_perp_funding".to_string(), None)
        };
        self.upsert_hedged_entry(HedgedEntryParams {
            report,
            long_leg,
            short_leg,
            apr_pct,
            funding_interval_hours: eff_interval,
            position_archetype: archetype,
            target_exit_basis_bps: target_basis,
        });
    }

    pub fn record_funding_entry(&self, report: &ExecutionReport, apr_pct: Decimal) {
        self.record_funding_entry_with_interval(report, apr_pct, 8);
    }

    pub fn record_funding_entry_with_interval(
        &self,
        report: &ExecutionReport,
        apr_pct: Decimal,
        funding_interval_hours: u32,
    ) {
        if report.strategy != StrategyKind::FundingRate || report.leg_results.len() < 2 {
            return;
        }
        let (long_leg, short_leg) = if report.leg_results[0].side == Side::Buy {
            (&report.leg_results[0], &report.leg_results[1])
        } else {
            (&report.leg_results[1], &report.leg_results[0])
        };
        if !long_leg.success || !short_leg.success {
            return;
        }
        let archetype = if long_leg.instrument == InstrumentType::Perp {
            "cross_perp_funding".to_string()
        } else {
            "spot_perp_funding".to_string()
        };
        self.upsert_hedged_entry(HedgedEntryParams {
            report,
            long_leg,
            short_leg,
            apr_pct,
            funding_interval_hours,
            position_archetype: archetype,
            target_exit_basis_bps: None,
        });
    }

    fn upsert_hedged_entry(&self, params: HedgedEntryParams<'_>) {
        let HedgedEntryParams {
            report,
            long_leg,
            short_leg,
            apr_pct,
            funding_interval_hours,
            position_archetype,
            target_exit_basis_bps,
        } = params;
        let qty = long_leg.filled_qty.min(short_leg.filled_qty);
        if qty <= Decimal::ZERO || long_leg.avg_fill_price <= Decimal::ZERO {
            return;
        }

        let entry_basis_bps = ((short_leg.avg_fill_price - long_leg.avg_fill_price)
            / long_leg.avg_fill_price)
            * dec!(10000);
        let fees = long_leg.fee_usd + short_leg.fee_usd;
        let est_round_trip_fees = fees * dec!(2);
        let daily_yield_usd =
            report.notional_usd * (apr_pct.max(dec!(1.0)) / dec!(100)) / dec!(365);
        let breakeven_days = if daily_yield_usd > Decimal::ZERO {
            (est_round_trip_fees / daily_yield_usd).round_dp(2)
        } else {
            dec!(99.0)
        };
        let adl_lights = if apr_pct >= dec!(80) {
            4
        } else if apr_pct >= dec!(50) {
            3
        } else if apr_pct >= dec!(20) {
            2
        } else {
            1
        };
        let short_ex_opt = (short_leg.exchange != long_leg.exchange).then_some(short_leg.exchange);

        let mut guard = self.positions.write();
        if let Some(existing) = guard.iter_mut().find(|p| {
            p.status == PositionStatus::Open
                && p.exchange == long_leg.exchange
                && p.short_venue() == short_leg.exchange
                && p.long_instrument == long_leg.instrument
                && p.symbol == long_leg.symbol
        }) {
            let total_qty = existing.base_qty + qty;
            existing.entry_spot_price = ((existing.entry_spot_price * existing.base_qty)
                + (long_leg.avg_fill_price * qty))
                / total_qty;
            existing.entry_perp_price = ((existing.entry_perp_price * existing.base_qty)
                + (short_leg.avg_fill_price * qty))
                / total_qty;
            existing.base_qty = total_qty.round_dp(6);
            existing.notional_usd = (existing.notional_usd + report.notional_usd).round_dp(2);
            existing.total_fees_usd = (existing.total_fees_usd + fees).round_dp(4);
            return;
        }

        let pos = HedgedPosition {
            id: Uuid::new_v4(),
            exchange: long_leg.exchange,
            short_exchange: short_ex_opt,
            long_instrument: long_leg.instrument,
            position_archetype,
            target_exit_basis_bps,
            symbol: long_leg.symbol.clone(),
            status: PositionStatus::Open,
            base_qty: qty.round_dp(6),
            notional_usd: report.notional_usd,
            entry_spot_price: long_leg.avg_fill_price,
            entry_perp_price: short_leg.avg_fill_price,
            entry_basis_bps: entry_basis_bps.round_dp(2),
            current_spot_price: long_leg.avg_fill_price,
            current_perp_price: short_leg.avg_fill_price,
            current_basis_bps: entry_basis_bps.round_dp(2),
            current_apr_pct: apr_pct.round_dp(2),
            leverage: dec!(3.0),
            margin_ratio_pct: dec!(18.5),
            distance_to_liq_pct: dec!(31.5),
            adl_lights,
            breakeven_days,
            funding_interval_hours: funding_interval_hours.max(1),
            unrealized_basis_pnl_usd: Decimal::ZERO,
            accrued_funding_usd: Decimal::ZERO,
            funding_settlements_count: 0,
            total_fees_usd: fees.round_dp(4),
            net_pnl_usd: (-fees).round_dp(4),
            opened_at_ms: report.timestamp_ms,
            closed_at_ms: None,
            close_reason: None,
        };

        guard.insert(0, pos);
    }

    /// 刷新全部在途对冲持仓的实时盘口价差、强平距离与年化费率，返回满足风控减仓或真实费率收敛退出的持仓 ID。
    pub fn mark_to_market(&self, store: &MarketStore, auto_exit_apr_pct: Decimal) -> Vec<Uuid> {
        let mut to_close = Vec::new();
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.positions.write();

        for pos in guard.iter_mut() {
            if pos.status != PositionStatus::Open {
                continue;
            }
            let has_live_apr = Self::refresh_position_quotes_and_apr(pos, store);
            Self::refresh_position_risk_and_pnl(pos);
            if Self::should_trigger_auto_exit(pos, now_ms, auto_exit_apr_pct, has_live_apr) {
                to_close.push(pos.id);
            }
        }

        to_close
    }

    /// 用最新盘口与资金费率行情刷新持仓报价与年化收益率；仅当所需费率腿均已在行情库就绪时返回 `true`。
    fn refresh_position_quotes_and_apr(pos: &mut HedgedPosition, store: &MarketStore) -> bool {
        let short_venue = pos.short_venue();
        if let Some(long_book) = store.get_book(pos.exchange, &pos.symbol, pos.long_instrument) {
            if let Some(bid) = long_book.best_bid() {
                pos.current_spot_price = bid.price;
            }
        }
        if let Some(perp_book) = store.get_book(short_venue, &pos.symbol, InstrumentType::Perp) {
            if let Some(ask) = perp_book.best_ask() {
                pos.current_perp_price = ask.price;
            }
        }
        if pos.current_spot_price > Decimal::ZERO {
            pos.current_basis_bps = (((pos.current_perp_price - pos.current_spot_price)
                / pos.current_spot_price)
                * dec!(10000))
            .round_dp(2);
        }

        if pos.position_archetype == "cross_perp_funding" {
            let long_hrs = store.funding_interval_hours(pos.exchange, &pos.symbol).max(1);
            let short_hrs = store.funding_interval_hours(short_venue, &pos.symbol).max(1);
            pos.funding_interval_hours = long_hrs.min(short_hrs);
            if let (Some(lft), Some(sft)) = (
                store.get_funding(pos.exchange, &pos.symbol),
                store.get_funding(short_venue, &pos.symbol),
            ) {
                let net_apr = sft.annualized_yield_pct_for_interval(short_hrs)
                    - lft.annualized_yield_pct_for_interval(long_hrs);
                pos.current_apr_pct = net_apr.round_dp(2);
                return true;
            }
            return false;
        }
        if pos.position_archetype != "perp_basis_mr" {
            if let Some(ft) = store.get_funding(short_venue, &pos.symbol) {
                let dyn_hrs = store
                    .funding_interval_hours(short_venue, &pos.symbol)
                    .min(pos.funding_interval_hours.max(1))
                    .max(1);
                pos.funding_interval_hours = dyn_hrs;
                pos.current_apr_pct = ft.annualized_yield_pct_for_interval(dyn_hrs).round_dp(2);
                return true;
            }
            return false;
        }
        false
    }

    /// 计算双腿距强平百分比、保证金占用率、ADL 档位与未实现净盈亏。
    fn refresh_position_risk_and_pnl(pos: &mut HedgedPosition) {
        if pos.current_perp_price > Decimal::ZERO && pos.leverage > Decimal::ZERO {
            let short_liq_px = pos.entry_perp_price
                * (dec!(1) + (dec!(1) / pos.leverage) - PERP_MAINT_MARGIN_BUFFER);
            let short_dist =
                ((short_liq_px - pos.current_perp_price) / pos.current_perp_price) * dec!(100);
            let min_dist = if pos.long_instrument == InstrumentType::Perp
                && pos.current_spot_price > Decimal::ZERO
            {
                let long_liq_px = pos.entry_spot_price
                    * (dec!(1) - (dec!(1) / pos.leverage) + PERP_MAINT_MARGIN_BUFFER);
                let long_dist =
                    ((pos.current_spot_price - long_liq_px) / pos.current_spot_price) * dec!(100);
                short_dist.min(long_dist)
            } else {
                short_dist
            };
            pos.distance_to_liq_pct = min_dist.max(Decimal::ZERO).round_dp(2);
            pos.margin_ratio_pct = (dec!(100)
                / (pos.leverage * (dec!(1) + min_dist / dec!(100)).max(dec!(0.2))))
            .min(dec!(99.9))
            .round_dp(1);
        }

        pos.adl_lights = if pos.current_apr_pct >= dec!(80) {
            4
        } else if pos.current_apr_pct >= dec!(50) {
            3
        } else if pos.current_apr_pct >= dec!(20) {
            2
        } else {
            1
        };

        let long_leg_pnl = (pos.current_spot_price - pos.entry_spot_price) * pos.base_qty;
        let short_leg_pnl = (pos.entry_perp_price - pos.current_perp_price) * pos.base_qty;
        pos.unrealized_basis_pnl_usd = (long_leg_pnl + short_leg_pnl).round_dp(4);
        pos.net_pnl_usd =
            (pos.unrealized_basis_pnl_usd + pos.accrued_funding_usd - pos.total_fees_usd)
                .round_dp(4);
    }

    /// 判断持仓是否触发强平保护、基差回归止盈/超时或已核验实时费率跌破退出线。
    fn should_trigger_auto_exit(
        pos: &HedgedPosition,
        now_ms: i64,
        auto_exit_apr_pct: Decimal,
        has_live_apr: bool,
    ) -> bool {
        if pos.distance_to_liq_pct < MIN_SAFE_LIQ_DISTANCE_PCT {
            return true;
        }
        if pos.position_archetype == "perp_basis_mr" {
            let converged = pos
                .target_exit_basis_bps
                .is_some_and(|target| pos.current_basis_bps <= target);
            let timed_out = (now_ms - pos.opened_at_ms) > MAX_BASIS_MR_HOLD_MS;
            return converged || timed_out;
        }
        let hold_elapsed_ms = now_ms - pos.opened_at_ms;
        has_live_apr
            && hold_elapsed_ms > MIN_HOLD_BEFORE_YIELD_EXIT_MS
            && pos.current_apr_pct < auto_exit_apr_pct
    }

    /// Simulates or settles an 8-hour funding interval across all open Spot-Perp positions.
    pub fn settle_funding_interval(
        &self,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
    ) -> Decimal {
        let mut total_collected = Decimal::ZERO;
        let mut guard = self.positions.write();

        for pos in guard.iter_mut() {
            if pos.status != PositionStatus::Open || pos.position_archetype == "perp_basis_mr" {
                continue;
            }
            let short_venue = pos.short_venue();
            let short_rate = store
                .get_funding(short_venue, &pos.symbol)
                .map(|f| f.funding_rate)
                .unwrap_or(dec!(0.0003));
            let short_mark = pos.current_perp_price.max(pos.entry_perp_price);
            let short_payout = (pos.base_qty * short_mark * short_rate).round_dp(4);

            let long_payout = if pos.long_instrument == InstrumentType::Perp {
                let long_rate = store
                    .get_funding(pos.exchange, &pos.symbol)
                    .map(|f| f.funding_rate)
                    .unwrap_or(Decimal::ZERO);
                let long_mark = pos.current_spot_price.max(pos.entry_spot_price);
                -(pos.base_qty * long_mark * long_rate).round_dp(4)
            } else {
                Decimal::ZERO
            };

            let payout = (short_payout + long_payout).round_dp(4);
            pos.accrued_funding_usd = (pos.accrued_funding_usd + payout).round_dp(4);
            pos.funding_settlements_count += 1;
            pos.net_pnl_usd = (pos.unrealized_basis_pnl_usd + pos.accrued_funding_usd
                - pos.total_fees_usd)
                .round_dp(4);

            let cur_short_usdt = portfolio.spot_balance(short_venue, "USDT");
            portfolio.set_spot_balance(
                short_venue,
                "USDT",
                (cur_short_usdt + short_payout).max(Decimal::ZERO),
            );
            if long_payout != Decimal::ZERO {
                let cur_long_usdt = portfolio.spot_balance(pos.exchange, "USDT");
                portfolio.set_spot_balance(
                    pos.exchange,
                    "USDT",
                    (cur_long_usdt + long_payout).max(Decimal::ZERO),
                );
            }
            total_collected += payout;
        }

        total_collected.round_dp(4)
    }

    /// Atomically unwinds an open Spot-Perp HedgedPosition (`Sell Spot + Buy Perp`).
    pub async fn close_position(
        &self,
        position_id: Uuid,
        executor: Arc<dyn ExchangeExecutor>,
        reason: impl Into<String>,
    ) -> anyhow::Result<HedgedPosition> {
        let snapshot = {
            let guard = self.positions.read();
            guard
                .iter()
                .find(|p| p.id == position_id && p.status == PositionStatus::Open)
                .cloned()
        };

        let Some(mut pos) = snapshot else {
            anyhow::bail!("Open hedged position {} not found", position_id);
        };

        let short_venue = pos.short_venue();
        let sell_long_req = OrderRequest {
            client_order_id: format!("close-long-{}", &Uuid::new_v4().to_string()[..8]),
            exchange: pos.exchange,
            symbol: pos.symbol.clone(),
            instrument: pos.long_instrument,
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity: pos.base_qty,
            limit_price: Some(pos.current_spot_price),
            is_rollback: true,
        };

        let cover_perp_req = OrderRequest {
            client_order_id: format!("close-perp-{}", &Uuid::new_v4().to_string()[..8]),
            exchange: short_venue,
            symbol: pos.symbol.clone(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: pos.base_qty,
            limit_price: Some(pos.current_perp_price),
            is_rollback: true,
        };

        let (spot_res, perp_res) = tokio::join!(
            executor.execute_order(0, sell_long_req),
            executor.execute_order(1, cover_perp_req),
        );

        if !spot_res.success || !perp_res.success {
            anyhow::bail!(
                "Dual-leg position unwind failed (spot_ok={}, perp_ok={})",
                spot_res.success,
                perp_res.success
            );
        }

        let exit_spot_px = spot_res.avg_fill_price;
        let exit_perp_px = perp_res.avg_fill_price;
        let exit_fees = spot_res.fee_usd + perp_res.fee_usd;

        let final_basis_pnl = ((exit_spot_px - pos.entry_spot_price)
            + (pos.entry_perp_price - exit_perp_px))
            * pos.base_qty;

        pos.current_spot_price = exit_spot_px;
        pos.current_perp_price = exit_perp_px;
        pos.unrealized_basis_pnl_usd = final_basis_pnl.round_dp(4);
        pos.total_fees_usd = (pos.total_fees_usd + exit_fees).round_dp(4);
        pos.net_pnl_usd = (pos.unrealized_basis_pnl_usd + pos.accrued_funding_usd
            - pos.total_fees_usd)
            .round_dp(4);
        pos.status = PositionStatus::Closed;
        pos.closed_at_ms = Some(Utc::now().timestamp_millis());
        pos.close_reason = Some(reason.into());

        {
            let mut guard = self.positions.write();
            if let Some(slot) = guard.iter_mut().find(|p| p.id == position_id) {
                *slot = pos.clone();
            }
        }

        Ok(pos)
    }

    pub fn all_positions(&self) -> Vec<HedgedPosition> {
        self.positions.read().clone()
    }

    pub fn clear_all(&self) {
        self.positions.write().clear();
    }
}

// --- Cross-Exchange Inventory Skew & Rebalancing Planner ---

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetSkewRow {
    pub asset: String,
    pub total_amount: Decimal,
    pub total_usd_value: Decimal,
    pub venue_shares_pct: HashMap<ExchangeId, Decimal>,
    pub venue_amounts: HashMap<ExchangeId, Decimal>,
    pub max_venue_share_pct: Decimal,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RebalanceTransferPlan {
    pub asset: String,
    pub from_exchange: ExchangeId,
    pub to_exchange: ExchangeId,
    pub transfer_amount: Decimal,
    pub estimated_usd_value: Decimal,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InventorySkewReport {
    pub assets: Vec<AssetSkewRow>,
    pub recommendations: Vec<RebalanceTransferPlan>,
    pub has_high_skew: bool,
}

pub struct InventoryRebalancer;

impl InventoryRebalancer {
    pub fn analyze(
        portfolio: &AccountPortfolio,
        store: &MarketStore,
        enabled_exchanges: &[ExchangeId],
        max_skew_pct: Decimal,
    ) -> InventorySkewReport {
        let mut assets_out = Vec::new();
        let mut recs = Vec::new();
        let mut has_high_skew = false;

        if enabled_exchanges.len() < 2 {
            return InventorySkewReport {
                assets: assets_out,
                recommendations: recs,
                has_high_skew,
            };
        }

        let target_share_pct = dec!(100) / Decimal::from(enabled_exchanges.len() as u64);

        for asset in ["USDT", "BTC", "ETH", "SOL"] {
            let mut total = Decimal::ZERO;
            let mut amounts = HashMap::new();
            for &ex in enabled_exchanges {
                let bal = portfolio.spot_balance(ex, asset);
                amounts.insert(ex, bal.round_dp(4));
                total += bal;
            }

            let px = store.estimate_usd_price(asset).unwrap_or(Decimal::ZERO);
            let total_usd = (total * px).round_dp(2);

            let mut shares = HashMap::new();
            let mut max_share = Decimal::ZERO;
            let mut richest_ex = enabled_exchanges[0];
            let mut poorest_ex = enabled_exchanges[0];
            let mut min_share = dec!(100);

            for &ex in enabled_exchanges {
                let bal = amounts.get(&ex).copied().unwrap_or(Decimal::ZERO);
                let pct = if total > Decimal::ZERO {
                    ((bal / total) * dec!(100)).round_dp(1)
                } else {
                    target_share_pct.round_dp(1)
                };
                shares.insert(ex, pct);
                if pct > max_share {
                    max_share = pct;
                    richest_ex = ex;
                }
                if pct < min_share {
                    min_share = pct;
                    poorest_ex = ex;
                }
            }

            let status = if max_share >= max_skew_pct {
                has_high_skew = true;
                "CRITICAL_SKEW".to_string()
            } else if max_share >= target_share_pct + dec!(15.0) {
                "ELEVATED_SKEW".to_string()
            } else {
                "BALANCED".to_string()
            };

            if max_share >= target_share_pct + dec!(15.0)
                && richest_ex != poorest_ex
                && total > Decimal::ZERO
            {
                let target_amt = total / Decimal::from(enabled_exchanges.len() as u64);
                let rich_amt = amounts.get(&richest_ex).copied().unwrap_or(Decimal::ZERO);
                let transfer_amt = ((rich_amt - target_amt) * dec!(0.75)).round_dp(4);
                let usd_val = (transfer_amt * px).round_dp(2);
                if usd_val >= dec!(100) {
                    recs.push(RebalanceTransferPlan {
                        asset: asset.to_string(),
                        from_exchange: richest_ex,
                        to_exchange: poorest_ex,
                        transfer_amount: transfer_amt,
                        estimated_usd_value: usd_val,
                        reason: format!(
                            "{} holds {}% of {} while {} holds {}% (target ~{:.1}%)",
                            richest_ex, max_share, asset, poorest_ex, min_share, target_share_pct
                        ),
                    });
                }
            }

            assets_out.push(AssetSkewRow {
                asset: asset.to_string(),
                total_amount: total.round_dp(4),
                total_usd_value: total_usd,
                venue_shares_pct: shares,
                venue_amounts: amounts,
                max_venue_share_pct: max_share,
                status,
            });
        }

        InventorySkewReport {
            assets: assets_out,
            recommendations: recs,
            has_high_skew,
        }
    }

    /// Computes dynamic spread threshold adjustment (bps) for a spatial route `Buy on buy_ex -> Sell on sell_ex`.
    /// Returns a NEGATIVE adjustment (lowering required edge to encourage natural inventory rebalancing)
    /// when `buy_ex` has surplus quote (`USDT`) and `sell_ex` has surplus base asset,
    /// or a POSITIVE adjustment (raising required edge) when the route worsens existing skew.
    pub fn route_skew_threshold_adjustment_bps(
        portfolio: &AccountPortfolio,
        buy_ex: ExchangeId,
        sell_ex: ExchangeId,
        symbol: &str,
        max_bias_bps: Decimal,
    ) -> Decimal {
        if max_bias_bps <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let Some((base, quote)) = split_symbol(symbol) else {
            return Decimal::ZERO;
        };

        let buy_quote = portfolio.spot_balance(buy_ex, quote);
        let sell_quote = portfolio.spot_balance(sell_ex, quote);
        let quote_sum = buy_quote + sell_quote;

        let buy_base = portfolio.spot_balance(buy_ex, base);
        let sell_base = portfolio.spot_balance(sell_ex, base);
        let base_sum = buy_base + sell_base;

        if quote_sum <= Decimal::ZERO || base_sum <= Decimal::ZERO {
            return Decimal::ZERO;
        }

        // Ratio in [-1.0, +1.0]: positive means buy_ex has more USDT and sell_ex has more Base -> ideal rebalancing direction!
        let quote_advantage = (buy_quote - sell_quote) / quote_sum;
        let base_advantage = (sell_base - buy_base) / base_sum;
        let rebalance_score = (quote_advantage + base_advantage) / dec!(2);

        // Positive rebalance_score -> negative threshold adjustment (easier to trigger)
        (-rebalance_score * max_bias_bps).round_dp(2)
    }

    /// Executes a simulated internal inventory rebalance transfer between two venues in Paper mode.
    pub fn execute_paper_rebalance(
        portfolio: &AccountPortfolio,
        from: ExchangeId,
        to: ExchangeId,
        asset: &str,
        amount: Decimal,
    ) -> anyhow::Result<()> {
        if from == to || amount <= Decimal::ZERO {
            anyhow::bail!("Invalid rebalance transfer parameters");
        }
        let avail = portfolio.spot_balance(from, asset);
        if avail < amount {
            anyhow::bail!(
                "Insufficient {} on {} (available: {}, requested: {})",
                asset,
                from,
                avail,
                amount
            );
        }
        let dst = portfolio.spot_balance(to, asset);
        portfolio.set_spot_balance(from, asset, avail - amount);
        portfolio.set_spot_balance(to, asset, dst + amount);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{FeedSource, FundingRateTick, OrderBookSnapshot, PriceLevel};

    fn sample_book(
        ex: ExchangeId,
        sym: &str,
        bid: Decimal,
        ask: Decimal,
        ts: i64,
    ) -> OrderBookSnapshot {
        OrderBookSnapshot {
            exchange: ex,
            symbol: sym.to_string(),
            instrument: InstrumentType::Perp,
            bids: vec![PriceLevel::new(bid, dec!(100))],
            asks: vec![PriceLevel::new(ask, dec!(100))],
            sequence: 1,
            timestamp_ms: ts,
            source: FeedSource::LiveWs,
        }
    }

    /// 验证重启恢复存量持仓时：盘口未就绪前不伪造 $1 价格，费率未就绪前不因默认 0% 年化误触发自动平仓。
    #[test]
    fn reconciled_position_waits_for_books_and_skips_yield_exit_until_funding_ready() {
        let store = MarketStore::new();
        let mgr = PositionManager::new_in_memory();
        let live_legs = vec![
            (ExchangeId::Hyperliquid, "ATOM/USDT".to_string(), dec!(25)),
            (ExchangeId::Binance, "ATOM/USDT".to_string(), dec!(-25)),
        ];

        // 1. 盘口尚未到达时暂缓重建，防止退化为 $1 价格误触发强平距离保护
        mgr.reconcile_from_live_perp_positions(&live_legs, &store);
        assert_eq!(mgr.open_count(), 0);

        // 2. 双腿盘口到达但资金费率尚未到达：正常重建持仓，且即使超过 10s 宽限期也不得误触发低年化平仓
        let now_ms = Utc::now().timestamp_millis();
        store.update_book(sample_book(
            ExchangeId::Hyperliquid,
            "ATOM/USDT",
            dec!(1.006),
            dec!(1.007),
            now_ms,
        ));
        store.update_book(sample_book(
            ExchangeId::Binance,
            "ATOM/USDT",
            dec!(1.007),
            dec!(1.008),
            now_ms,
        ));
        mgr.reconcile_from_live_perp_positions(&live_legs, &store);
        assert_eq!(mgr.open_count(), 1);
        mgr.positions.write()[0].opened_at_ms = now_ms - 30_000;
        assert!(mgr.mark_to_market(&store, dec!(8.0)).is_empty());

        // 3. 当双边真实费率均已到达且净年化确实跌破退出阈值时，才允许触发自动收敛平仓
        for ex in [ExchangeId::Hyperliquid, ExchangeId::Binance] {
            store.update_funding(FundingRateTick {
                exchange: ex,
                symbol: "ATOM/USDT".to_string(),
                funding_rate: Decimal::ZERO,
                mark_price: dec!(1.007),
                index_price: dec!(1.007),
                next_funding_time_ms: now_ms + 3_600_000,
                timestamp_ms: now_ms,
                source: FeedSource::LiveWs,
            });
        }
        assert_eq!(mgr.mark_to_market(&store, dec!(8.0)).len(), 1);
    }
}
