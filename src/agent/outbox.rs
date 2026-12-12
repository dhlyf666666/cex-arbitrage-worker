use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::market::store::MarketStore;
use crate::types::{ArbitrageOpportunity, ExecutionReport, Side, StrategyKind};

const DECAY_PROBE_FIRST_MS: u64 = 50;
const DECAY_PROBE_SECOND_DELTA_MS: u64 = 100;
const BPS_SCALE: Decimal = dec!(10000);
const MAKER_ANCHOR_LEAD_FLOOR: Decimal = dec!(0.9992);
const MAX_MAKER_BOOK_SPREAD_BPS: Decimal = dec!(22.0);
const EXPIRED_MAKER_SIGNAL_PENALTY_BPS: Decimal = dec!(-5.0);

/// 执行节点在信号诞生时刻原位复测的 `t+50ms / t+150ms` 盘口存活率样本。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlphaDecaySample {
    pub opportunity_id: Uuid,
    pub symbol: String,
    pub route_key: String,
    pub initial_net_edge_bps: Decimal,
    pub edge_after_50ms_bps: Decimal,
    pub edge_after_150ms_bps: Decimal,
    pub survived_50ms: bool,
    pub timestamp_ms: i64,
}

/// 同一次加锁读取的待发送快照，归属随回报一起确认出队。
#[derive(Default)]
pub struct PendingBatch {
    pub opportunities: Vec<ArbitrageOpportunity>,
    pub executions: Vec<ExecutionReport>,
    pub execution_owners: std::collections::HashMap<Uuid, String>,
}

struct OutboxInner {
    opps: VecDeque<ArbitrageOpportunity>,
    execs: VecDeque<(ExecutionReport, Option<String>)>,
    decays: VecDeque<AlphaDecaySample>,
    seen_opps: HashSet<Uuid>,
    seen_execs: HashSet<Uuid>,
    max_capacity: usize,
}

/// 具备有界去重能力的工作节点本地遥测发送缓冲区，保障控制面短暂重启期间遥测零丢失。
#[derive(Clone)]
pub struct ResilientOutbox {
    inner: Arc<Mutex<OutboxInner>>,
}

impl ResilientOutbox {
    /// 创建指定容量的有界遥测发送缓冲区。
    pub fn new(max_capacity: usize) -> Self {
        let cap = max_capacity.max(32);
        Self {
            inner: Arc::new(Mutex::new(OutboxInner {
                opps: VecDeque::with_capacity(cap),
                execs: VecDeque::with_capacity(cap),
                decays: VecDeque::with_capacity(cap),
                seen_opps: HashSet::with_capacity(cap * 2),
                seen_execs: HashSet::with_capacity(cap * 2),
                max_capacity: cap,
            })),
        }
    }

    /// 将新捕获的套利机会去重写入待上报队列；返回是否为首次入队的新机会。
    pub fn enqueue_opportunity(&self, opp: ArbitrageOpportunity) -> bool {
        let mut g = self.inner.lock();
        if !g.seen_opps.insert(opp.id) {
            return false;
        }
        if g.opps.len() >= g.max_capacity {
            g.opps.pop_front();
        }
        g.opps.push_back(opp);
        true
    }

    /// 将回报和实际执行租约一起去重入队，重试时保持原始归属。
    pub fn enqueue_execution(&self, exec: ExecutionReport, instance: Option<&str>) {
        let mut g = self.inner.lock();
        if g.seen_execs.insert(exec.execution_id) {
            if g.execs.len() >= g.max_capacity {
                g.execs.pop_front();
            }
            g.execs.push_back((exec, instance.map(str::to_owned)));
        }
    }

    /// 将原位采样完成的 `50ms / 150ms` 信号衰减样本写入待上报队列。
    pub fn enqueue_decay_sample(&self, sample: AlphaDecaySample) {
        let mut g = self.inner.lock();
        if g.decays.len() >= g.max_capacity {
            g.decays.pop_front();
        }
        g.decays.push_back(sample);
    }

    /// 获取待上报的机会、执行回报及按执行编号关联的策略实例。
    pub fn pending_batch(&self) -> PendingBatch {
        let g = self.inner.lock();
        let mut batch = PendingBatch {
            opportunities: g.opps.iter().cloned().collect(),
            ..Default::default()
        };
        for (report, owner) in &g.execs {
            batch.executions.push(report.clone());
            if let Some(id) = owner {
                batch.execution_owners.insert(report.execution_id, id.clone());
            }
        }
        batch
    }

    /// 获取当前待上报的原位信号衰减样本快照。
    pub fn pending_decay_samples(&self) -> Vec<AlphaDecaySample> {
        self.inner.lock().decays.iter().cloned().collect()
    }

    /// 返回当前待上报的遥测条目总数。
    pub fn len(&self) -> usize {
        let g = self.inner.lock();
        g.opps.len() + g.execs.len() + g.decays.len()
    }

    /// 判断缓冲区当前是否为空。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 按本次已成功推送并获控制面确认的条数精确弹出队首元素，保留飞行期间新入队的条目。
    pub fn clear_flushed_counts(&self, opps_sent: usize, execs_sent: usize, decays_sent: usize) {
        let mut g = self.inner.lock();
        for _ in 0..opps_sent.min(g.opps.len()) {
            g.opps.pop_front();
        }
        for _ in 0..execs_sent.min(g.execs.len()) {
            g.execs.pop_front();
        }
        for _ in 0..decays_sent.min(g.decays.len()) {
            g.decays.pop_front();
        }
    }

    /// 清空全部待上报缓冲队列（如遭遇租约脑裂围栏重置时调用）。
    pub fn clear_flushed(&self) {
        let mut g = self.inner.lock();
        g.opps.clear();
        g.execs.clear();
        g.decays.clear();
    }
}

/// 在执行节点信号诞生时刻启动异步 `t+50ms / t+150ms` 零跳盘口复测任务，完成后推入遥测发送队列。
pub fn spawn_worker_decay_probe(
    outbox: ResilientOutbox,
    opp: ArbitrageOpportunity,
    store: MarketStore,
) {
    if opp.legs.is_empty() || (opp.legs.len() < 2 && !opp.route_key.starts_with("quant_")) {
        return;
    }
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(DECAY_PROBE_FIRST_MS)).await;
        let Some(edge_50) = measure_opportunity_current_net_bps(&store, &opp) else {
            return;
        };
        tokio::time::sleep(Duration::from_millis(DECAY_PROBE_SECOND_DELTA_MS)).await;
        let edge_150 = measure_opportunity_current_net_bps(&store, &opp).unwrap_or(edge_50);
        let primary_symbol = opp
            .legs
            .first()
            .map(|l| l.symbol.clone())
            .unwrap_or_default();
        outbox.enqueue_decay_sample(AlphaDecaySample {
            opportunity_id: opp.id,
            symbol: primary_symbol,
            route_key: opp.route_key.clone(),
            initial_net_edge_bps: opp.net_edge_bps,
            edge_after_50ms_bps: edge_50.round_dp(2),
            edge_after_150ms_bps: edge_150.round_dp(2),
            survived_50ms: edge_50 > Decimal::ZERO,
            timestamp_ms: Utc::now().timestamp_millis(),
        });
    });
}

/// 按套利机会所属算法及各腿真实市场类型（Spot/Perp），基于执行节点本地实时盘口与费率重算剩余净边际（bps）。
pub fn measure_opportunity_current_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    if opp.route_key.starts_with("quant_") {
        measure_quant_entry_survival_net_bps(store, opp)
    } else if opp.route_key.starts_with("cross_funding:") {
        measure_cross_funding_net_bps(store, opp)
    } else if opp.route_key.starts_with("funding:") || opp.strategy == StrategyKind::FundingRate {
        measure_single_funding_net_bps(store, opp)
    } else if opp.route_key.starts_with("maker_taker:") {
        measure_maker_taker_net_bps(store, opp)
    } else if opp.route_key.starts_with("basis_mr:") {
        measure_basis_mr_net_bps(store, opp)
    } else if opp.legs.len() == 3 {
        measure_three_leg_cycle_net_bps(store, opp)
    } else {
        measure_dual_taker_net_bps(store, opp)
    }
}

fn measure_quant_entry_survival_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    if opp.legs.is_empty() {
        return None;
    }
    let mut sum_drift = Decimal::ZERO;
    for leg in &opp.legs {
        if leg.expected_price <= Decimal::ZERO {
            return None;
        }
        let book = store.get_book(leg.exchange, &leg.symbol, leg.instrument)?;
        let drift_bps = match leg.side {
            Side::Buy => {
                let cur_ask = book.best_ask()?.price;
                ((leg.expected_price - cur_ask) / leg.expected_price) * BPS_SCALE
            }
            Side::Sell => {
                let cur_bid = book.best_bid()?.price;
                ((cur_bid - leg.expected_price) / leg.expected_price) * BPS_SCALE
            }
        };
        sum_drift += drift_bps;
    }
    let avg_drift = sum_drift / Decimal::from(opp.legs.len() as u64);
    Some(opp.net_edge_bps + avg_drift)
}

fn measure_cross_funding_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    let long_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
    let short_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
    let long_tick = store.get_funding(long_leg.exchange, &long_leg.symbol)?;
    let short_tick = store.get_funding(short_leg.exchange, &short_leg.symbol)?;
    let long_ask = store
        .get_book(long_leg.exchange, &long_leg.symbol, long_leg.instrument)?
        .best_ask()?
        .price;
    let short_bid = store
        .get_book(short_leg.exchange, &short_leg.symbol, short_leg.instrument)?
        .best_bid()?
        .price;
    if long_ask <= Decimal::ZERO {
        return None;
    }
    let long_hrs = store.funding_interval_hours(long_leg.exchange, &long_leg.symbol);
    let short_hrs = store.funding_interval_hours(short_leg.exchange, &short_leg.symbol);
    let short_48h_bps =
        short_tick.funding_rate_bps() * (Decimal::from(48) / Decimal::from(short_hrs));
    let long_48h_bps = long_tick.funding_rate_bps() * (Decimal::from(48) / Decimal::from(long_hrs));
    let entry_spread_bps = ((short_bid - long_ask) / long_ask) * BPS_SCALE;
    Some((short_48h_bps - long_48h_bps) + entry_spread_bps - opp.estimated_fees_bps)
}

fn measure_single_funding_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    let buy_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
    let sell_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
    let tick = store.get_funding(sell_leg.exchange, &sell_leg.symbol)?;
    let buy_ask = store
        .get_book(buy_leg.exchange, &buy_leg.symbol, buy_leg.instrument)?
        .best_ask()?
        .price;
    let sell_bid = store
        .get_book(sell_leg.exchange, &sell_leg.symbol, sell_leg.instrument)?
        .best_bid()?
        .price;
    if buy_ask <= Decimal::ZERO {
        return None;
    }
    let hours = store.funding_interval_hours(sell_leg.exchange, &sell_leg.symbol);
    let cycles_24h = Decimal::from(24) / Decimal::from(hours);
    let basis_bps = ((sell_bid - buy_ask) / buy_ask) * BPS_SCALE;
    Some(tick.funding_rate_bps() * cycles_24h + basis_bps - opp.estimated_fees_bps)
}

pub fn measure_maker_taker_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    let maker_leg = opp.legs.first()?;
    let anchor_leg = opp.legs.get(1)?;
    let maker_book = store.get_book(maker_leg.exchange, &maker_leg.symbol, maker_leg.instrument)?;
    let maker_bid = maker_book.best_bid()?.price;
    let maker_ask = maker_book.best_ask()?.price;
    let maker_spread = maker_book.spread_bps()?;
    let anchor_book = store.get_book(
        anchor_leg.exchange,
        &anchor_leg.symbol,
        anchor_leg.instrument,
    )?;
    if maker_bid <= Decimal::ZERO || maker_ask <= Decimal::ZERO {
        return None;
    }
    let is_spread_wide = maker_spread < Decimal::ZERO || maker_spread > MAX_MAKER_BOOK_SPREAD_BPS;
    match maker_leg.side {
        Side::Buy => {
            let anchor_bid = anchor_book.best_bid()?.price;
            let is_lead_lost = anchor_bid < maker_ask * MAKER_ANCHOR_LEAD_FLOOR;
            if is_spread_wide || is_lead_lost {
                return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
            }
            let gross_bps = ((anchor_bid - maker_bid) / maker_bid) * BPS_SCALE;
            Some(gross_bps - opp.estimated_fees_bps)
        }
        Side::Sell => {
            let anchor_ask = anchor_book.best_ask()?.price;
            if anchor_ask <= Decimal::ZERO {
                return None;
            }
            let is_lead_lost = anchor_ask * MAKER_ANCHOR_LEAD_FLOOR > maker_bid;
            if is_spread_wide || is_lead_lost {
                return Some(EXPIRED_MAKER_SIGNAL_PENALTY_BPS);
            }
            let gross_bps = ((maker_ask - anchor_ask) / anchor_ask) * BPS_SCALE;
            Some(gross_bps - opp.estimated_fees_bps)
        }
    }
}

fn measure_basis_mr_net_bps(store: &MarketStore, opp: &ArbitrageOpportunity) -> Option<Decimal> {
    let buy_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
    let sell_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
    if buy_leg.expected_price <= Decimal::ZERO {
        return None;
    }
    let init_exec_spread_bps =
        ((sell_leg.expected_price - buy_leg.expected_price) / buy_leg.expected_price) * BPS_SCALE;
    let baseline_mean_bps = init_exec_spread_bps - opp.gross_edge_bps;
    let buy_ask = store
        .get_book(buy_leg.exchange, &buy_leg.symbol, buy_leg.instrument)?
        .best_ask()?
        .price;
    let sell_bid = store
        .get_book(sell_leg.exchange, &sell_leg.symbol, sell_leg.instrument)?
        .best_bid()?
        .price;
    if buy_ask <= Decimal::ZERO {
        return None;
    }
    let cur_spread_bps = ((sell_bid - buy_ask) / buy_ask) * BPS_SCALE;
    Some((cur_spread_bps - baseline_mean_bps) - opp.estimated_fees_bps)
}

fn measure_three_leg_cycle_net_bps(
    store: &MarketStore,
    opp: &ArbitrageOpportunity,
) -> Option<Decimal> {
    let mut gross_mult = Decimal::ONE;
    for leg in &opp.legs {
        let book = store.get_book(leg.exchange, &leg.symbol, leg.instrument)?;
        match leg.side {
            Side::Buy => {
                let ask = book.best_ask()?.price;
                if ask <= Decimal::ZERO {
                    return None;
                }
                gross_mult /= ask;
            }
            Side::Sell => {
                let bid = book.best_bid()?.price;
                if bid <= Decimal::ZERO {
                    return None;
                }
                gross_mult *= bid;
            }
        }
    }
    let gross_bps = (gross_mult - Decimal::ONE) * BPS_SCALE;
    Some(gross_bps - opp.estimated_fees_bps)
}

fn measure_dual_taker_net_bps(store: &MarketStore, opp: &ArbitrageOpportunity) -> Option<Decimal> {
    let buy_leg = opp.legs.iter().find(|l| l.side == Side::Buy)?;
    let sell_leg = opp.legs.iter().find(|l| l.side == Side::Sell)?;
    let b_ask = store
        .get_book(buy_leg.exchange, &buy_leg.symbol, buy_leg.instrument)?
        .best_ask()?
        .price;
    let s_bid = store
        .get_book(sell_leg.exchange, &sell_leg.symbol, sell_leg.instrument)?
        .best_bid()?
        .price;
    if b_ask <= Decimal::ZERO {
        return None;
    }
    let gross_bps = ((s_bid - b_ask) / b_ask) * BPS_SCALE;
    Some(gross_bps - opp.estimated_fees_bps)
}

#[cfg(test)]
mod attribution_tests {
    use super::*;
    use serde_json::json;

    /// 同一成交重试时保留首次入队的实例，确认后一起移除。
    #[test]
    fn retry_retains_original_execution_owner() {
        let id = Uuid::new_v4();
        let report: ExecutionReport = serde_json::from_value(json!({
            "execution_id": id, "opportunity_id": Uuid::new_v4(), "strategy": "funding_rate",
            "summary": "", "status": "filled", "notional_usd": "1", "expected_profit_usd": "0",
            "realized_pnl_usd": "0", "total_fees_usd": "0", "leg_results": [], "rollback_results": [],
            "total_latency_us": 1, "timestamp_ms": 1, "notes": ""
        })).unwrap();
        let outbox = ResilientOutbox::new(32);
        outbox.enqueue_execution(report.clone(), Some("first"));
        outbox.enqueue_execution(report, Some("other"));
        assert_eq!(outbox.pending_batch().executions.len(), 1);
        assert_eq!(outbox.pending_batch().execution_owners[&id], "first");
        outbox.clear_flushed_counts(0, 1, 0);
        assert!(outbox.pending_batch().execution_owners.is_empty());
    }
}
