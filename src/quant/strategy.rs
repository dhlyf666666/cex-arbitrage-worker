use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use parking_lot::Mutex;
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use uuid::Uuid;

use crate::config::ExchangesConfig;
use crate::market::store::MarketStore;
use crate::quant::ml_trainer::{
    extract_ml_features_from_snapshot, QuantAutoTrainer, QuantGbdtModel,
};
use crate::quant::{
    QuantPaperStrategyStat, RollingFeatureTracker, SymbolFeatureSnapshot,
    FEATURE_SAMPLE_INTERVAL_MS, LABEL_HORIZON_15M_MS, LABEL_HORIZON_5M_MS,
};
use crate::types::{
    ArbitrageOpportunity, ExchangeId, InstrumentType, PlannedLeg, Side, StrategyKind,
};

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
const CASCADE_FLUSH_MIN_1M_MOVE_BPS: f32 = 16.0;
const CASCADE_FLUSH_MIN_OI_DROP_PCT: f32 = 0.60;
const CASCADE_FLUSH_OBI_ABSORB: f32 = 0.15;
const CASCADE_CROWDED_HOURLY_FUNDING_BPS: f32 = 0.90;
const CASCADE_CROWDED_5M_OI_BUILD_PCT: f32 = 0.80;
const CASCADE_CROWDED_1M_REVERSAL_BPS: f32 = 8.0;
const CASCADE_MIN_NET_BPS: f32 = 6.0;
const ML_MAX_SIGNALS_PER_CYCLE: usize = 2;
const ML_MIN_NET_FLOOR_BPS: f32 = 4.0;
const MAX_OPEN_PAPER_TICKETS: usize = 512;
/// GBDT 模型触发跨所套利逆向选择拦截的最低单边预测扣费净收益阈值（bps）。
const GBDT_TOXIC_VETO_NET_BPS: f32 = 10.0;
/// 配合 GBDT 触发套利毒流拦截的五档盘口失衡强度阈值。
const GBDT_TOXIC_OBI5_CONFIRM: f32 = 0.35;
/// GBDT 特征快照用于套利毒流过滤的最大有效窗口（毫秒）。
const GBDT_SHIELD_MAX_FEATURE_AGE_MS: i64 = 30_000;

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
    latest_features: HashMap<String, SymbolFeatureSnapshot>,
    ml_trainer: Option<QuantAutoTrainer>,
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
                latest_features: HashMap::new(),
                ml_trainer: None,
            })),
        }
    }

    /// 绑定自动机器学习训练器句柄，使后续每个 15s 评估周期自动使用最新通过门禁的 GBDT 模型推理发单。
    pub fn bind_auto_trainer(&self, trainer: QuantAutoTrainer) {
        self.inner.lock().ml_trainer = Some(trainer);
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
        for snap in &snapshots {
            g.latest_features.insert(snap.symbol.clone(), snap.clone());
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
                let first_side = obi_opp.legs.first().map_or(Side::Buy, |l| l.side);
                let against_waterfall = store
                    .detect_adverse_toxic_jump(
                        snap.primary_exchange,
                        &snap.symbol,
                        first_side.opposite(),
                        now_ms,
                    )
                    .is_some();
                if !against_waterfall {
                    signals.push(obi_opp);
                }
            }
            if let Some(brk_opp) = evaluate_volatility_breakout(snap, now_ms) {
                signals.push(brk_opp);
            }
            if let Some(hl_opp) =
                evaluate_onchain_liquidation_cascade(snap, store, exchanges, now_ms)
            {
                signals.push(hl_opp);
            }
        }
        if let Some(active_ml) = g.ml_trainer.as_ref().and_then(|t| t.active_model()) {
            signals.extend(evaluate_gbdt_ml_signals(&snapshots, &active_ml, now_ms));
        }
        Some((snapshots, signals))
    }

    /// 使用内存热加载的 GBDT 模型与五档盘口失衡对跨所套利机会执行微秒级逆向选择毒流拦截。
    /// 返回 `true` 表示主盘存在强烈反向趋势延续风险（如从盘买单即将遭遇主盘瀑布击穿），应立即拦截开仓。
    pub fn is_adverse_for_arbitrage(&self, opp: &ArbitrageOpportunity, now_ms: i64) -> bool {
        if opp.legs.len() != 2 || opp.route_key.starts_with("quant_") {
            return false;
        }
        if !matches!(opp.strategy, StrategyKind::Spatial | StrategyKind::Dislocation) {
            return false;
        }
        let g = self.inner.lock();
        let Some(model) = g.ml_trainer.as_ref().and_then(|t| t.active_model()) else {
            return false;
        };
        let first_leg = &opp.legs[0];
        let Some(snap) = g.latest_features.get(&first_leg.symbol) else {
            return false;
        };
        if now_ms.saturating_sub(snap.timestamp_ms) > GBDT_SHIELD_MAX_FEATURE_AGE_MS
            || snap.bars_count < MIN_WARM_BARS_FOR_SIGNALS
        {
            return false;
        }
        let feats = extract_ml_features_from_snapshot(snap);
        match first_leg.side {
            Side::Buy => {
                let pred_anchor_dump = model.predict_short_bps(&feats);
                pred_anchor_dump >= GBDT_TOXIC_VETO_NET_BPS
                    && snap.obi_top5 <= -GBDT_TOXIC_OBI5_CONFIRM
            }
            Side::Sell => {
                let pred_anchor_pump = model.predict_long_bps(&feats);
                pred_anchor_pump >= GBDT_TOXIC_VETO_NET_BPS
                    && snap.obi_top5 >= GBDT_TOXIC_OBI5_CONFIRM
            }
        }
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
        let horizon = if matches!(algo_key, "quant_obi" | "quant_hl_cascade") {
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
            (
                "quant_ml",
                "量化-机器学习自进化 GBDT",
                "Quant Self-Evolving GBDT",
                (self.horizon_trend_ms / 1000) as u64,
            ),
            (
                "quant_hl_cascade",
                "量化-链上强平瀑布与拥挤反转",
                "Quant On-Chain Liquidation Cascade",
                (self.horizon_obi_ms / 1000) as u64,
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
    } else if route_key.starts_with("quant_ml:") {
        Some("quant_ml")
    } else if route_key.starts_with("quant_hl_cascade:") {
        Some("quant_hl_cascade")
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

/// 规则量化策略 5 (`quant_hl_cascade:`): 基于 Hyperliquid 链上透明持仓量（OI）骤降与 1h 极端资金费拥挤度的强平瀑布反转与拥挤平仓狙击。
pub fn evaluate_onchain_liquidation_cascade(
    s: &SymbolFeatureSnapshot,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    now_ms: i64,
) -> Option<ArbitrageOpportunity> {
    let long_flush_rebound = s.ret_1m_bps <= -CASCADE_FLUSH_MIN_1M_MOVE_BPS
        && s.hl_oi_change_1m_pct <= -CASCADE_FLUSH_MIN_OI_DROP_PCT
        && s.obi_top10 >= CASCADE_FLUSH_OBI_ABSORB;
    let short_flush_rebound = s.ret_1m_bps >= CASCADE_FLUSH_MIN_1M_MOVE_BPS
        && s.hl_oi_change_1m_pct <= -CASCADE_FLUSH_MIN_OI_DROP_PCT
        && s.obi_top10 <= -CASCADE_FLUSH_OBI_ABSORB;
    let crowded_long_unwind = s.hl_hourly_funding_bps >= CASCADE_CROWDED_HOURLY_FUNDING_BPS
        && s.hl_oi_change_5m_pct >= CASCADE_CROWDED_5M_OI_BUILD_PCT
        && s.ret_1m_bps <= -CASCADE_CROWDED_1M_REVERSAL_BPS;
    let crowded_short_unwind = s.hl_hourly_funding_bps <= -CASCADE_CROWDED_HOURLY_FUNDING_BPS
        && s.hl_oi_change_5m_pct >= CASCADE_CROWDED_5M_OI_BUILD_PCT
        && s.ret_1m_bps >= CASCADE_CROWDED_1M_REVERSAL_BPS;

    let (side, dir_key, reason_zh, raw_gross_bps) = if long_flush_rebound {
        let g = (s.ret_1m_bps.abs() * 0.72 + s.hl_oi_change_1m_pct.abs() * 6.0).clamp(18.0, 120.0);
        (Side::Buy, "long", "链上多头连环强平洗盘反转做多", g)
    } else if short_flush_rebound {
        let g = (s.ret_1m_bps.abs() * 0.72 + s.hl_oi_change_1m_pct.abs() * 6.0).clamp(18.0, 120.0);
        (Side::Sell, "short", "链上空头轧空衰竭反转做空", g)
    } else if crowded_long_unwind {
        let g = (s.hl_hourly_funding_bps.abs() * 11.0 + s.ret_1m_bps.abs() * 0.55).clamp(16.0, 95.0);
        (Side::Sell, "short", "1h高资金费多头拥挤踩踏做空", g)
    } else if crowded_short_unwind {
        let g = (s.hl_hourly_funding_bps.abs() * 11.0 + s.ret_1m_bps.abs() * 0.55).clamp(16.0, 95.0);
        (Side::Buy, "long", "1h负资金费空头拥挤逼空做多", g)
    } else {
        return None;
    };

    let (exec_ex, entry_px, fee_bps, spread_bps) =
        select_cascade_exec_venue(s, side, store, exchanges, now_ms)?;
    let cost_bps = 2.0 * fee_bps + spread_bps;
    let net_bps = raw_gross_bps - cost_bps;
    if net_bps < CASCADE_MIN_NET_BPS || entry_px <= 0.0 {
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
            "quant_hl_cascade:{}:{}:{}",
            s.symbol,
            exec_ex.as_str(),
            dir_key
        ),
        summary: format!(
            "{} {} {} @ {:.4} (OI_1m {:+.2}%, 1h费率 {:+.2}bps, 溢价 {:+.1}bps => 预期 +{:.2} bps)",
            s.symbol,
            exec_ex,
            reason_zh,
            entry_px,
            s.hl_oi_change_1m_pct,
            s.hl_hourly_funding_bps,
            s.hl_oracle_premium_bps,
            net_bps
        ),
        gross_edge_bps: f64_to_dec(raw_gross_bps as f64, 2),
        estimated_fees_bps: f64_to_dec(cost_bps as f64, 2),
        net_edge_bps: f64_to_dec(net_bps as f64, 2),
        notional_usd: f64_to_dec(DEFAULT_QUANT_NOTIONAL_USD, 2),
        expected_profit_usd: profit_usd,
        annualized_yield_pct: None,
        legs: vec![PlannedLeg {
            leg_index: 0,
            exchange: exec_ex,
            symbol: s.symbol.clone(),
            instrument: InstrumentType::Perp,
            side,
            expected_price: f64_to_dec(entry_px, 6),
            quantity: qty,
        }],
        detected_at_ms: now_ms,
    })
}

fn select_cascade_exec_venue(
    s: &SymbolFeatureSnapshot,
    side: Side,
    store: &MarketStore,
    exchanges: &ExchangesConfig,
    now_ms: i64,
) -> Option<(ExchangeId, f64, f32, f32)> {
    use rust_decimal::prelude::ToPrimitive;
    let fallback_entry = if side == Side::Buy { s.best_ask } else { s.best_bid };
    let fallback = (s.primary_exchange, fallback_entry, s.perp_taker_fee_bps, s.spread_bps);
    if !exchanges.get(ExchangeId::Hyperliquid).enabled {
        return Some(fallback);
    }
    let Some(hl_book) = store.get_book(ExchangeId::Hyperliquid, &s.symbol, InstrumentType::Perp)
    else {
        return Some(fallback);
    };
    if now_ms.saturating_sub(hl_book.timestamp_ms) > 15_000 {
        return Some(fallback);
    }
    let bid = hl_book.best_bid().and_then(|l| l.price.to_f64()).unwrap_or(0.0);
    let ask = hl_book.best_ask().and_then(|l| l.price.to_f64()).unwrap_or(0.0);
    if bid <= 0.0 || ask < bid {
        return Some(fallback);
    }
    let entry = if side == Side::Buy { ask } else { bid };
    let sp = (((ask - bid) / (0.5 * (bid + ask))) * 10_000.0) as f32;
    let fee = exchanges
        .get(ExchangeId::Hyperliquid)
        .perp_taker_fee_bps
        .to_f32()
        .unwrap_or(4.5);
    Some((ExchangeId::Hyperliquid, entry, fee, sp))
}

/// 机器学习自进化策略 4 (`quant_ml:`): 使用通过样本外门禁热加载的直方图 GBDT 模型直接预测 15m 扣费净收益。
fn evaluate_gbdt_ml_signals(
    snapshots: &[SymbolFeatureSnapshot],
    model: &QuantGbdtModel,
    now_ms: i64,
) -> Vec<ArbitrageOpportunity> {
    let min_thr = model.entry_threshold_bps.max(ML_MIN_NET_FLOOR_BPS);
    let mut ranked: Vec<(&SymbolFeatureSnapshot, Side, f32)> = Vec::new();
    for s in snapshots {
        if s.bars_count < MIN_WARM_BARS_FOR_SIGNALS || s.best_ask <= 0.0 || s.best_bid <= 0.0 {
            continue;
        }
        let feats = extract_ml_features_from_snapshot(s);
        let pred_long = model.predict_long_bps(&feats);
        let pred_short = model.predict_short_bps(&feats);
        if pred_long >= min_thr && pred_long >= pred_short {
            ranked.push((s, Side::Buy, pred_long));
        } else if pred_short >= min_thr && pred_short > pred_long {
            ranked.push((s, Side::Sell, pred_short));
        }
    }
    ranked.sort_by(|a, b| b.2.partial_cmp(&a.2).unwrap_or(std::cmp::Ordering::Equal));

    ranked
        .into_iter()
        .take(ML_MAX_SIGNALS_PER_CYCLE)
        .map(|(s, side, pred_net_bps)| build_ml_opportunity(s, side, pred_net_bps, model, now_ms))
        .collect()
}

fn build_ml_opportunity(
    s: &SymbolFeatureSnapshot,
    side: Side,
    pred_net_bps: f32,
    model: &QuantGbdtModel,
    now_ms: i64,
) -> ArbitrageOpportunity {
    let (dir_key, dir_zh, entry_px) = match side {
        Side::Buy => ("long", "GBDT预测做多", s.best_ask),
        Side::Sell => ("short", "GBDT预测做空", s.best_bid),
    };
    let net_bps = pred_net_bps.clamp(ML_MIN_NET_FLOOR_BPS, 160.0);
    let cost_bps = 2.0 * s.perp_taker_fee_bps + s.spread_bps;
    let gross_bps = net_bps + cost_bps;
    let qty = f64_to_dec(DEFAULT_QUANT_NOTIONAL_USD / entry_px, 6);
    let profit_usd = f64_to_dec(
        DEFAULT_QUANT_NOTIONAL_USD * ((net_bps as f64) / 10_000.0),
        4,
    );
    ArbitrageOpportunity {
        id: Uuid::new_v4(),
        strategy: StrategyKind::Spatial,
        route_key: format!(
            "quant_ml:{}:{}:{}",
            s.symbol,
            s.primary_exchange.as_str(),
            dir_key
        ),
        summary: format!(
            "[GBDT v{}] {} {} {} @ {:.4} (样本外胜率 {:.1}% => 预测扣费净利 +{:.2} bps)",
            model.generation,
            s.symbol,
            s.primary_exchange,
            dir_zh,
            entry_px,
            model.oos_win_rate_pct,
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
    }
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
