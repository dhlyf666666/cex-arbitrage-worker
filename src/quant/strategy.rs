use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use parking_lot::Mutex;
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::ExchangesConfig;
use crate::market::store::MarketStore;
use crate::quant::{
    QuantPaperStrategyStat, RollingFeatureTracker, SymbolFeatureSnapshot,
    FEATURE_SAMPLE_INTERVAL_MS, LABEL_HORIZON_15M_MS, LABEL_HORIZON_5M_MS,
};
use crate::types::{ArbitrageOpportunity, InstrumentType, PlannedLeg, Side, StrategyKind};

const MIN_WARM_BARS_FOR_SIGNALS: usize = 4;
const DEFAULT_QUANT_NOTIONAL_USD: f64 = 1000.0;
const XS_MIN_SCORE_GAP: f32 = 2.1;
const XS_MIN_NET_BPS: f32 = 8.0;
const OBI_ZSCORE_THRESHOLD: f32 = 2.15;
const OBI_MIN_1M_MOVE_BPS: f32 = 14.0;
const OBI_BOOK_RATIO_THRESHOLD: f32 = 0.24;
const OBI_MIN_NET_BPS: f32 = 6.0;
const BREAKOUT_VOL_MULT: f32 = 2.0;
const BREAKOUT_MIN_5M_MOVE_BPS: f32 = 18.0;
const BREAKOUT_OBI_CONFIRM: f32 = 0.14;
const BREAKOUT_MAX_CROWDED_FUNDING_BPS: f32 = 5.0;
const BREAKOUT_MIN_NET_BPS: f32 = 8.0;
const MAX_OPEN_PAPER_TICKETS: usize = 512;

struct PaperMarkoutTicket {
    algo_key: &'static str,
    route_key: String,
    due_at_ms: i64,
    notional_usd: f64,
    round_trip_fees_bps: f64,
    legs: Vec<PlannedLeg>,
}

#[derive(Default)]
struct PaperAlgoLedger {
    signals_emitted: u64,
    closed_trades: u64,
    winning_trades: u64,
    sum_realized_net_bps: f64,
    sum_realized_pnl_usd: f64,
}

struct QuantEngineInner {
    tracker: RollingFeatureTracker,
    last_eval_ms: i64,
    open_tickets: VecDeque<PaperMarkoutTicket>,
    ledgers: HashMap<&'static str, PaperAlgoLedger>,
}

/// 基于多交易所实时滚动行情特征评估三套非 VIP 规则量化策略信号，并在持仓窗口到期时按真实盘口结算扣费模拟战绩。
#[derive(Clone)]
pub struct QuantAlphaEngine {
    horizon_obi_ms: i64,
    horizon_trend_ms: i64,
    inner: Arc<Mutex<QuantEngineInner>>,
}

impl Default for QuantAlphaEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl QuantAlphaEngine {
    /// 创建标准持仓周期（微观反转 5 分钟、截面与突破 15 分钟）的量化策略引擎。
    pub fn new() -> Self {
        Self::new_with_horizons(LABEL_HORIZON_5M_MS, LABEL_HORIZON_15M_MS)
    }

    /// 使用自定义持仓验真周期创建量化策略引擎（支持单测短周期确定性结算验证）。
    pub fn new_with_horizons(horizon_obi_ms: i64, horizon_trend_ms: i64) -> Self {
        Self {
            horizon_obi_ms: horizon_obi_ms.max(100),
            horizon_trend_ms: horizon_trend_ms.max(200),
            inner: Arc::new(Mutex::new(QuantEngineInner {
                tracker: RollingFeatureTracker::default(),
                last_eval_ms: 0,
                open_tickets: VecDeque::with_capacity(128),
                ledgers: HashMap::new(),
            })),
        }
    }

    /// 按 15 秒标准步进推进滚动特征窗口、结算到期模拟盘仓位，并返回最新特征切片与触发的规则量化信号。
    pub fn poll_cycle(
        &self,
        symbols: &[String],
        store: &MarketStore,
        exchanges: &ExchangesConfig,
        now_ms: i64,
    ) -> Option<(Vec<SymbolFeatureSnapshot>, Vec<ArbitrageOpportunity>)> {
        let mut g = self.inner.lock();
        if g.last_eval_ms > 0
            && now_ms.saturating_sub(g.last_eval_ms) < FEATURE_SAMPLE_INTERVAL_MS - 200
        {
            return None;
        }
        g.last_eval_ms = now_ms;
        self.settle_due_tickets_locked(&mut g, store, now_ms);

        let snapshots = g.tracker.sample_universe(symbols, store, exchanges, now_ms);
        if snapshots.is_empty() {
            return Some((snapshots, Vec::new()));
        }

        let mut signals = Vec::new();
        if let Some(xs_opp) = evaluate_cross_sectional_momentum(&snapshots, now_ms) {
            signals.push(xs_opp);
        }
        for snap in &snapshots {
            if snap.bars_count < MIN_WARM_BARS_FOR_SIGNALS {
                continue;
            }
            if let Some(obi_opp) = evaluate_micro_obi_reversal(snap, now_ms) {
                signals.push(obi_opp);
            }
            if let Some(brk_opp) = evaluate_volatility_breakout(snap, now_ms) {
                signals.push(brk_opp);
            }
        }
        Some((snapshots, signals))
    }

    /// 为已通过租约过滤与去重的规则量化信号登记一笔待到期验真的实盘盘口模拟单。
    pub fn record_accepted_quant_signal(&self, opp: &ArbitrageOpportunity) {
        let Some(algo_key) = classify_quant_algo_key(&opp.route_key) else {
            return;
        };
        let mut g = self.inner.lock();
        g.ledgers.entry(algo_key).or_default().signals_emitted += 1;
        if g.open_tickets.iter().any(|t| t.route_key == opp.route_key) {
            return;
        }
        if g.open_tickets.len() >= MAX_OPEN_PAPER_TICKETS {
            g.open_tickets.pop_front();
        }
        let horizon = if algo_key == "quant_obi" {
            self.horizon_obi_ms
        } else {
            self.horizon_trend_ms
        };
        g.open_tickets.push_back(PaperMarkoutTicket {
            algo_key,
            route_key: opp.route_key.clone(),
            due_at_ms: opp.detected_at_ms + horizon,
            notional_usd: decimal_to_f64(opp.notional_usd).max(100.0),
            round_trip_fees_bps: decimal_to_f64(opp.estimated_fees_bps),
            legs: opp.legs.clone(),
        });
    }

    /// 触发到期模拟盘仓位按当前真实盘口结算，并返回当前追踪币种数与三套量化策略的验真统计。
    pub fn paper_verification_snapshot(
        &self,
        store: &MarketStore,
        now_ms: i64,
    ) -> (usize, Vec<QuantPaperStrategyStat>) {
        let mut g = self.inner.lock();
        self.settle_due_tickets_locked(&mut g, store, now_ms);
        let tracked = g.tracker.tracked_symbols_count();
        let descriptors = [
            (
                "quant_xs",
                "量化-多空截面强弱对冲",
                "Quant Cross-Sectional L/S",
                (self.horizon_trend_ms / 1000) as u64,
            ),
            (
                "quant_obi",
                "量化-微观盘口失衡反转",
                "Quant Micro OBI Reversal",
                (self.horizon_obi_ms / 1000) as u64,
            ),
            (
                "quant_breakout",
                "量化-波动率突破共振 CTA",
                "Quant Volatility Breakout",
                (self.horizon_trend_ms / 1000) as u64,
            ),
        ];

        let mut out = Vec::with_capacity(descriptors.len());
        for (key, zh, en, horizon_secs) in descriptors {
            let open_cnt = g.open_tickets.iter().filter(|t| t.algo_key == key).count();
            let led = g.ledgers.get(key);
            let closed = led.map_or(0, |l| l.closed_trades);
            let wins = led.map_or(0, |l| l.winning_trades);
            let win_pct = if closed > 0 {
                f64_to_dec(((wins as f64) / (closed as f64)) * 100.0, 1)
            } else {
                Decimal::ZERO
            };
            let avg_bps = if closed > 0 {
                f64_to_dec(
                    led.map_or(0.0, |l| l.sum_realized_net_bps / (closed as f64)),
                    2,
                )
            } else {
                Decimal::ZERO
            };
            let pnl_usd = f64_to_dec(led.map_or(0.0, |l| l.sum_realized_pnl_usd), 4);
            out.push(QuantPaperStrategyStat {
                algorithm_key: key.to_string(),
                label_zh: zh.to_string(),
                label_en: en.to_string(),
                horizon_secs,
                signals_emitted: led.map_or(0, |l| l.signals_emitted),
                open_tickets: open_cnt,
                closed_trades: closed,
                winning_trades: wins,
                win_rate_pct: win_pct,
                avg_realized_net_bps: avg_bps,
                cumulative_realized_pnl_usd: pnl_usd,
            });
        }
        (tracked, out)
    }

    fn settle_due_tickets_locked(
        &self,
        g: &mut QuantEngineInner,
        store: &MarketStore,
        now_ms: i64,
    ) {
        let mut remaining = VecDeque::with_capacity(g.open_tickets.len());
        while let Some(ticket) = g.open_tickets.pop_front() {
            if now_ms < ticket.due_at_ms {
                remaining.push_back(ticket);
                continue;
            }
            if let Some(gross_bps) = compute_ticket_exit_gross_bps(&ticket, store) {
                let net_bps = gross_bps - ticket.round_trip_fees_bps;
                let net_usd = ticket.notional_usd * (net_bps / 10_000.0);
                let led = g.ledgers.entry(ticket.algo_key).or_default();
                led.closed_trades += 1;
                if net_bps > 0.0 {
                    led.winning_trades += 1;
                }
                led.sum_realized_net_bps += net_bps;
                led.sum_realized_pnl_usd += net_usd;
            } else if now_ms <= ticket.due_at_ms + 120_000 {
                remaining.push_back(ticket);
            }
        }
        g.open_tickets = remaining;
    }
}

fn classify_quant_algo_key(route_key: &str) -> Option<&'static str> {
    if route_key.starts_with("quant_xs:") {
        Some("quant_xs")
    } else if route_key.starts_with("quant_obi:") {
        Some("quant_obi")
    } else if route_key.starts_with("quant_breakout:") {
        Some("quant_breakout")
    } else {
        None
    }
}

fn compute_ticket_exit_gross_bps(ticket: &PaperMarkoutTicket, store: &MarketStore) -> Option<f64> {
    if ticket.legs.is_empty() {
        return None;
    }
    let weight = 1.0 / (ticket.legs.len() as f64);
    let mut weighted_bps = 0.0f64;
    for leg in &ticket.legs {
        let entry_px = decimal_to_f64(leg.expected_price);
        if entry_px <= 0.0 {
            return None;
        }
        let book = store.get_book(leg.exchange, &leg.symbol, leg.instrument)?;
        let leg_bps = match leg.side {
            Side::Buy => {
                let exit_bid = decimal_to_f64(book.best_bid()?.price);
                ((exit_bid - entry_px) / entry_px) * 10_000.0
            }
            Side::Sell => {
                let exit_ask = decimal_to_f64(book.best_ask()?.price);
                ((entry_px - exit_ask) / entry_px) * 10_000.0
            }
        };
        weighted_bps += leg_bps * weight;
    }
    Some(weighted_bps)
}

/// 规则量化策略 1 (`quant_xs:`): 多空截面强弱对冲（动量/波动率 + L2 盘口支撑 - 资金费率拥挤度打分，做多最强 + 做空最弱）。
fn evaluate_cross_sectional_momentum(
    snapshots: &[SymbolFeatureSnapshot],
    now_ms: i64,
) -> Option<ArbitrageOpportunity> {
    let eligible: Vec<(&SymbolFeatureSnapshot, f32)> = snapshots
        .iter()
        .filter(|s| s.bars_count >= MIN_WARM_BARS_FOR_SIGNALS && s.best_ask > 0.0)
        .map(|s| {
            let mom = s.ret_15m_bps / s.realized_vol_5m_bps.max(4.0);
            let obi_term = s.obi_top10 * 3.0;
            let fund_penalty = s.funding_rate_bps.clamp(-8.0, 8.0);
            let score = 0.55 * mom + 0.25 * obi_term - 0.20 * fund_penalty;
            (s, score)
        })
        .collect();
    if eligible.len() < 4 {
        return None;
    }
    let (long_s, long_score) = eligible
        .iter()
        .copied()
        .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))?;
    let (short_s, short_score) = eligible
        .iter()
        .copied()
        .min_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))?;
    if long_s.symbol == short_s.symbol {
        return None;
    }
    let score_gap = long_score - short_score;
    if score_gap < XS_MIN_SCORE_GAP || long_score < 0.9 || short_score > -0.9 {
        return None;
    }

    let gross_bps = (score_gap * 8.5).clamp(16.0, 95.0);
    let round_trip_fees_bps = long_s.perp_taker_fee_bps
        + short_s.perp_taker_fee_bps
        + 0.5 * (long_s.spread_bps + short_s.spread_bps);
    let net_bps = gross_bps - round_trip_fees_bps;
    if net_bps < XS_MIN_NET_BPS {
        return None;
    }

    let leg_notional = DEFAULT_QUANT_NOTIONAL_USD * 0.5;
    let long_qty = f64_to_dec(leg_notional / long_s.best_ask, 6);
    let short_qty = f64_to_dec(leg_notional / short_s.best_bid, 6);
    let total_notional = f64_to_dec(DEFAULT_QUANT_NOTIONAL_USD, 2);
    let profit_usd = f64_to_dec(
        DEFAULT_QUANT_NOTIONAL_USD * ((net_bps as f64) / 10_000.0),
        4,
    );

    Some(ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        route_key: format!(
            "quant_xs:{}:{}:{}",
            long_s.symbol,
            short_s.symbol,
            long_s.primary_exchange.as_str()
        ),
        summary: format!(
            "截面强弱对冲: 做多 {} ({}, 得分{:+.2}) + 做空 {} ({}, 得分{:+.2}) => 预期 +{:.2} bps",
            long_s.symbol,
            long_s.primary_exchange,
            long_score,
            short_s.symbol,
            short_s.primary_exchange,
            short_score,
            net_bps
        ),
        gross_edge_bps: f64_to_dec(gross_bps as f64, 2),
        estimated_fees_bps: f64_to_dec(round_trip_fees_bps as f64, 2),
        net_edge_bps: f64_to_dec(net_bps as f64, 2),
        notional_usd: total_notional,
        expected_profit_usd: profit_usd,
        annualized_yield_pct: None,
        legs: vec![
            PlannedLeg {
                leg_index: 0,
                exchange: long_s.primary_exchange,
                symbol: long_s.symbol.clone(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                expected_price: f64_to_dec(long_s.best_ask, 6),
                quantity: long_qty,
            },
            PlannedLeg {
                leg_index: 1,
                exchange: short_s.primary_exchange,
                symbol: short_s.symbol.clone(),
                instrument: InstrumentType::Perp,
                side: Side::Sell,
                expected_price: f64_to_dec(short_s.best_bid, 6),
                quantity: short_qty,
            },
        ],
        detected_at_ms: now_ms,
    })
}

/// 规则量化策略 2 (`quant_obi:`): 微观盘口失衡与短时超调均值回归（Z-Score 极端偏离 + 前 10 档逆向挂单吸收确认）。
fn evaluate_micro_obi_reversal(
    s: &SymbolFeatureSnapshot,
    now_ms: i64,
) -> Option<ArbitrageOpportunity> {
    let is_long_rev = s.zscore_5m <= -OBI_ZSCORE_THRESHOLD
        && s.ret_1m_bps <= -OBI_MIN_1M_MOVE_BPS
        && s.obi_top10 >= OBI_BOOK_RATIO_THRESHOLD
        && s.book_pressure_bps >= 0.0;
    let is_short_rev = s.zscore_5m >= OBI_ZSCORE_THRESHOLD
        && s.ret_1m_bps >= OBI_MIN_1M_MOVE_BPS
        && s.obi_top10 <= -OBI_BOOK_RATIO_THRESHOLD
        && s.book_pressure_bps <= 0.0;
    if !is_long_rev && !is_short_rev {
        return None;
    }

    let (side, dir_key, dir_zh, entry_px) = if is_long_rev {
        (Side::Buy, "long", "超跌买盘吸收做多", s.best_ask)
    } else {
        (Side::Sell, "short", "超买卖墙压制做空", s.best_bid)
    };
    let raw_overshoot_bps = (s.zscore_5m.abs() * s.realized_vol_5m_bps).max(s.ret_1m_bps.abs());
    let gross_bps = (raw_overshoot_bps * 0.65).clamp(15.0, 105.0);
    let cost_bps = 2.0 * s.perp_taker_fee_bps + s.spread_bps;
    let net_bps = gross_bps - cost_bps;
    if net_bps < OBI_MIN_NET_BPS || entry_px <= 0.0 {
        return None;
    }

    let qty = f64_to_dec(DEFAULT_QUANT_NOTIONAL_USD / entry_px, 6);
    let profit_usd = f64_to_dec(
        DEFAULT_QUANT_NOTIONAL_USD * ((net_bps as f64) / 10_000.0),
        4,
    );
    Some(ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        route_key: format!(
            "quant_obi:{}:{}:{}",
            s.symbol,
            s.primary_exchange.as_str(),
            dir_key
        ),
        summary: format!(
            "{} {} {} @ {:.4} (Z={:+.2}, OBI10={:+.2} => 预期 +{:.2} bps)",
            s.symbol, s.primary_exchange, dir_zh, entry_px, s.zscore_5m, s.obi_top10, net_bps
        ),
        gross_edge_bps: f64_to_dec(gross_bps as f64, 2),
        estimated_fees_bps: f64_to_dec(cost_bps as f64, 2),
        net_edge_bps: f64_to_dec(net_bps as f64, 2),
        notional_usd: f64_to_dec(DEFAULT_QUANT_NOTIONAL_USD, 2),
        expected_profit_usd: profit_usd,
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: s.primary_exchange,
            symbol: s.symbol.clone(),
            instrument: InstrumentType::Perp,
            side,
            expected_price: f64_to_dec(entry_px, 6),
            quantity: qty,
        }],
        detected_at_ms: now_ms,
    })
}

/// 规则量化策略 3 (`quant_breakout:`): 15 分钟波动率通道突破 + 多所共识与盘口顺向推力 CTA 策略。
fn evaluate_volatility_breakout(
    s: &SymbolFeatureSnapshot,
    now_ms: i64,
) -> Option<ArbitrageOpportunity> {
    let cur_mid = s.mid_price_usd as f64;
    let req_move = (s.realized_vol_5m_bps * BREAKOUT_VOL_MULT).max(BREAKOUT_MIN_5M_MOVE_BPS);
    let is_up_break = cur_mid > s.prev_high_15m
        && s.ret_5m_bps >= req_move
        && s.obi_top5 >= BREAKOUT_OBI_CONFIRM
        && s.funding_rate_bps <= BREAKOUT_MAX_CROWDED_FUNDING_BPS;
    let is_down_break = cur_mid < s.prev_low_15m
        && s.ret_5m_bps <= -req_move
        && s.obi_top5 <= -BREAKOUT_OBI_CONFIRM
        && s.funding_rate_bps >= -BREAKOUT_MAX_CROWDED_FUNDING_BPS;
    if !is_up_break && !is_down_break {
        return None;
    }

    let (side, dir_key, dir_zh, entry_px) = if is_up_break {
        (Side::Buy, "long", "向上突破通道做多", s.best_ask)
    } else {
        (Side::Sell, "short", "向下跌破通道做空", s.best_bid)
    };
    let gross_bps = (s.ret_5m_bps.abs() * 0.78).clamp(18.0, 140.0);
    let cost_bps = 2.0 * s.perp_taker_fee_bps + s.spread_bps;
    let net_bps = gross_bps - cost_bps;
    if net_bps < BREAKOUT_MIN_NET_BPS || entry_px <= 0.0 {
        return None;
    }

    let qty = f64_to_dec(DEFAULT_QUANT_NOTIONAL_USD / entry_px, 6);
    let profit_usd = f64_to_dec(
        DEFAULT_QUANT_NOTIONAL_USD * ((net_bps as f64) / 10_000.0),
        4,
    );
    Some(ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: StrategyKind::Dislocation,
        route_key: format!(
            "quant_breakout:{}:{}:{}",
            s.symbol,
            s.primary_exchange.as_str(),
            dir_key
        ),
        summary: format!(
            "{} {} {} @ {:.4} (5m动量 {:+.1}bps, {}所共振 => 预期 +{:.2} bps)",
            s.symbol,
            s.primary_exchange,
            dir_zh,
            entry_px,
            s.ret_5m_bps,
            s.consensus_venues.max(1),
            net_bps
        ),
        gross_edge_bps: f64_to_dec(gross_bps as f64, 2),
        estimated_fees_bps: f64_to_dec(cost_bps as f64, 2),
        net_edge_bps: f64_to_dec(net_bps as f64, 2),
        notional_usd: f64_to_dec(DEFAULT_QUANT_NOTIONAL_USD, 2),
        expected_profit_usd: profit_usd,
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: s.primary_exchange,
            symbol: s.symbol.clone(),
            instrument: InstrumentType::Perp,
            side,
            expected_price: f64_to_dec(entry_px, 6),
            quantity: qty,
        }],
        detected_at_ms: now_ms,
    })
}

fn decimal_to_f64(d: Decimal) -> f64 {
    use rust_decimal::prelude::ToPrimitive;
    d.to_f64().unwrap_or(0.0)
}

fn f64_to_dec(v: f64, dp: u32) -> Decimal {
    if !v.is_finite() {
        return Decimal::ZERO;
    }
    Decimal::from_f64(v).unwrap_or(dec!(0)).round_dp(dp)
}
