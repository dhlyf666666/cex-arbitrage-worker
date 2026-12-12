use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::config::{ExchangesConfig, SystemConfig};
use crate::execution::ExchangeExecutor;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::risk::RiskEngine;
use crate::types::{
    ArbitrageOpportunity, ExecutionReport, ExecutionStatus, LegExecutionResult, OrderRequest,
    OrderType, PlannedLeg, Side, StrategyKind,
};

/// 被动做市挂单在从盘撮合队列中的最大驻留窗口（毫秒）。
const MAKER_MAX_REST_MS: u64 = 1_100;
/// 被动做市驻留期间监控一线主盘跳价与毒流的轮询周期（毫秒）。
const MAKER_GUARD_POLL_MS: u64 = 15;
/// 被动做市驻留期间触发主盘保护性撤单的剩余净边际底线（bps）。
const MAKER_CANCEL_FLOOR_NET_BPS: Decimal = dec!(-0.5);
/// 主动吃单与对冲腿的 IOC 限价滑点保护上限（bps）。
const TAKER_IOC_SLIPPAGE_CAP_BPS: Decimal = dec!(25.0);

/// 被动做市对冲单次执行周期上下文（收敛方法入参 <= 5 个）。
struct MakerExecContext<'a> {
    opp: &'a ArbitrageOpportunity,
    exec_id: Uuid,
    now_ms: i64,
    start: Instant,
}

#[derive(Clone)]
pub struct ExecutionCoordinator {
    executor: Arc<dyn ExchangeExecutor>,
    risk: RiskEngine,
    store: MarketStore,
    config_mgr: ConfigManager,
}

impl ExecutionCoordinator {
    pub fn new_with_manager(
        executor: Arc<dyn ExchangeExecutor>,
        risk: RiskEngine,
        store: MarketStore,
        config_mgr: ConfigManager,
    ) -> Self {
        Self {
            executor,
            risk,
            store,
            config_mgr,
        }
    }

    pub fn new(
        executor: Arc<dyn ExchangeExecutor>,
        risk: RiskEngine,
        store: MarketStore,
        exchanges: ExchangesConfig,
    ) -> Self {
        let sys = SystemConfig {
            exchanges,
            ..Default::default()
        };
        Self::new_with_manager(executor, risk, store, ConfigManager::new(sys, None))
    }

    pub async fn execute_opportunity(&self, opp: &ArbitrageOpportunity) -> ExecutionReport {
        if opp.legs.len() == 1 {
            return self.execute_single_leg_directional(opp).await;
        }
        if opp.route_key.starts_with("maker_taker:") && opp.legs.len() == 2 {
            return self.execute_maker_first_hedge(opp).await;
        }
        match opp.strategy {
            StrategyKind::Spatial | StrategyKind::FundingRate | StrategyKind::Dislocation => {
                self.execute_concurrent_two_leg(opp).await
            }
            StrategyKind::Triangular => self.execute_sequential_triangular(opp).await,
        }
    }

    async fn execute_single_leg_directional(&self, opp: &ArbitrageOpportunity) -> ExecutionReport {
        let start = Instant::now();
        let exec_id = Uuid::new_v4();
        let now_ms = Utc::now().timestamp_millis();
        let leg0 = &opp.legs[0];
        let req0 = Self::build_request(leg0, leg0.quantity, false);
        let res0 = self.executor.execute_order(0, req0).await;
        let status = if res0.success {
            self.risk.record_execution_success();
            ExecutionStatus::Filled
        } else {
            self.risk
                .record_execution_failure("Single-leg directional quant order failed");
            ExecutionStatus::RolledBack
        };
        let total_fees = res0.fee_usd.round_dp(4);
        ExecutionReport {
            execution_id: exec_id,
            opportunity_id: opp.id,
            strategy: opp.strategy,
            summary: opp.summary.clone(),
            status,
            notional_usd: opp.notional_usd,
            expected_profit_usd: opp.expected_profit_usd,
            realized_pnl_usd: (-total_fees).round_dp(4),
            total_fees_usd: total_fees,
            leg_results: vec![res0],
            rollback_results: Vec::new(),
            total_latency_us: start.elapsed().as_micros() as u64,
            timestamp_ms: now_ms,
            notes: "Directional quant Perp leg executed".to_string(),
        }
    }

    fn build_request(leg: &PlannedLeg, qty: Decimal, is_rollback: bool) -> OrderRequest {
        let (order_type, limit_price) = if is_rollback || leg.expected_price <= Decimal::ZERO {
            (OrderType::Market, Some(leg.expected_price))
        } else {
            let side = leg.side;
            let slip = TAKER_IOC_SLIPPAGE_CAP_BPS / dec!(10000);
            let cap_px = match side {
                Side::Buy => (leg.expected_price * (Decimal::ONE + slip)).round_dp(6),
                Side::Sell => (leg.expected_price * (Decimal::ONE - slip)).round_dp(6),
            };
            (OrderType::IocLimit, Some(cap_px))
        };
        OrderRequest {
            client_order_id: format!("arb-{}", &Uuid::new_v4().to_string()[..12]),
            exchange: leg.exchange,
            symbol: leg.symbol.clone(),
            instrument: leg.instrument,
            side: if is_rollback {
                leg.side.opposite()
            } else {
                leg.side
            },
            order_type,
            quantity: qty,
            limit_price,
            is_rollback,
        }
    }

    fn build_post_only_request(leg: &PlannedLeg) -> OrderRequest {
        OrderRequest {
            client_order_id: format!("mkr-{}", &Uuid::new_v4().to_string()[..12]),
            exchange: leg.exchange,
            symbol: leg.symbol.clone(),
            instrument: leg.instrument,
            side: leg.side,
            order_type: OrderType::PostOnly,
            quantity: leg.quantity,
            limit_price: Some(leg.expected_price),
            is_rollback: false,
        }
    }

    /// 执行「从盘 Post-Only 被动挂单驻留 -> 主盘反向跳价/毒流秒撤 -> 确认成交后毫秒级主盘对冲」状态机。
    async fn execute_maker_first_hedge(&self, opp: &ArbitrageOpportunity) -> ExecutionReport {
        let ctx = MakerExecContext {
            opp,
            exec_id: Uuid::new_v4(),
            now_ms: Utc::now().timestamp_millis(),
            start: Instant::now(),
        };
        let maker_leg = &opp.legs[0];
        let anchor_leg = &opp.legs[1];

        let maker_req = Self::build_post_only_request(maker_leg);
        let init_res0 = self.executor.execute_order(0, maker_req.clone()).await;
        if !init_res0.success {
            return Self::build_zero_exposure_maker_skip_report(
                &ctx,
                init_res0,
                "Post-Only passive order skipped/GTX-rejected before fill; zero fee & zero delta",
            );
        }

        let res0 = self
            .await_or_cancel_resting_maker(opp, &maker_req, init_res0)
            .await;
        if res0.filled_qty <= Decimal::ZERO {
            return Self::build_zero_exposure_maker_skip_report(
                &ctx,
                res0,
                "Post-Only passive order canceled on anchor move/timeout before fill; zero fee",
            );
        }

        self.hedge_filled_maker_leg(&ctx, res0, maker_leg, anchor_leg)
            .await
    }

    async fn await_or_cancel_resting_maker(
        &self,
        opp: &ArbitrageOpportunity,
        maker_req: &OrderRequest,
        mut res0: LegExecutionResult,
    ) -> LegExecutionResult {
        if res0.filled_qty >= maker_req.quantity {
            return res0;
        }
        let Some(ord_id) = res0.exchange_order_id.clone() else {
            return res0;
        };
        let rest_start = Instant::now();
        let mut ticks = 0u32;

        loop {
            if !self.is_anchor_hedge_still_viable(opp)
                || rest_start.elapsed().as_millis() as u64 >= MAKER_MAX_REST_MS
            {
                if let Some(prog) = self.executor.cancel_maker_order(maker_req, &ord_id).await {
                    self.apply_maker_progress_to_result(&mut res0, maker_req, &prog);
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(MAKER_GUARD_POLL_MS)).await;
            ticks += 1;
            if ticks.is_multiple_of(4) {
                if let Some(prog) = self.executor.query_maker_order(maker_req, &ord_id).await {
                    self.apply_maker_progress_to_result(&mut res0, maker_req, &prog);
                    if prog.is_terminal || res0.filled_qty >= maker_req.quantity {
                        break;
                    }
                }
            }
        }
        res0
    }

    fn apply_maker_progress_to_result(
        &self,
        res0: &mut LegExecutionResult,
        maker_req: &OrderRequest,
        prog: &crate::types::MakerOrderProgress,
    ) {
        res0.filled_qty = prog.filled_qty.round_dp(6);
        if prog.avg_fill_price > Decimal::ZERO {
            res0.avg_fill_price = prog.avg_fill_price.round_dp(6);
        }
        let fee_rate = self
            .config_mgr
            .get()
            .exchanges
            .maker_fee_rate(maker_req.exchange, maker_req.instrument);
        let notional_usd = self
            .store
            .quote_to_usd(&maker_req.symbol, res0.filled_qty * res0.avg_fill_price);
        res0.fee_usd = (notional_usd * fee_rate).round_dp(6);
    }

    fn is_anchor_hedge_still_viable(&self, opp: &ArbitrageOpportunity) -> bool {
        let (Some(maker_leg), Some(anchor_leg)) = (opp.legs.first(), opp.legs.get(1)) else {
            return false;
        };
        let now_ms = Utc::now().timestamp_millis();
        if self
            .store
            .detect_adverse_toxic_jump(anchor_leg.exchange, &anchor_leg.symbol, anchor_leg.side, now_ms)
            .is_some()
        {
            return false;
        }
        let Some(anchor_book) =
            self.store
                .get_book(anchor_leg.exchange, &anchor_leg.symbol, anchor_leg.instrument)
        else {
            return false;
        };
        let gross_bps = match maker_leg.side {
            Side::Buy => {
                let Some(bid) = anchor_book.best_bid() else {
                    return false;
                };
                ((bid.price - maker_leg.expected_price) / maker_leg.expected_price) * dec!(10000)
            }
            Side::Sell => {
                let Some(ask) = anchor_book.best_ask() else {
                    return false;
                };
                if ask.price <= Decimal::ZERO {
                    return false;
                }
                ((maker_leg.expected_price - ask.price) / ask.price) * dec!(10000)
            }
        };
        (gross_bps - opp.estimated_fees_bps) >= MAKER_CANCEL_FLOOR_NET_BPS
    }

    fn build_zero_exposure_maker_skip_report(
        ctx: &MakerExecContext<'_>,
        res0: LegExecutionResult,
        note: &str,
    ) -> ExecutionReport {
        ExecutionReport {
            execution_id: ctx.exec_id,
            opportunity_id: ctx.opp.id,
            strategy: ctx.opp.strategy,
            summary: ctx.opp.summary.clone(),
            status: ExecutionStatus::RejectedByRisk,
            notional_usd: ctx.opp.notional_usd,
            expected_profit_usd: ctx.opp.expected_profit_usd,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: Decimal::ZERO,
            leg_results: vec![res0],
            rollback_results: Vec::new(),
            total_latency_us: ctx.start.elapsed().as_micros() as u64,
            timestamp_ms: ctx.now_ms,
            notes: note.to_string(),
        }
    }

    async fn hedge_filled_maker_leg(
        &self,
        ctx: &MakerExecContext<'_>,
        res0: LegExecutionResult,
        maker_leg: &PlannedLeg,
        anchor_leg: &PlannedLeg,
    ) -> ExecutionReport {
        let hedge_qty = res0.filled_qty;
        let hedge_req = Self::build_request(anchor_leg, hedge_qty, false);
        let mut res1 = self.executor.execute_order(1, hedge_req).await;

        let is_sim_drill = res1
            .error
            .as_deref()
            .is_some_and(|e| e.contains("simulated leg timeout"));
        if !res1.success && !is_sim_drill {
            let mut mkt_fallback = Self::build_request(anchor_leg, hedge_qty, false);
            mkt_fallback.order_type = OrderType::Market;
            res1 = self.executor.execute_order(1, mkt_fallback).await;
        }

        if res1.success {
            self.risk.record_execution_success();
            let total_fees = res0.fee_usd + res1.fee_usd;
            let realized_pnl =
                Self::compute_two_leg_pnl(ctx.opp.strategy, &res0, &res1, total_fees);
            let filled_notional = (hedge_qty * res0.avg_fill_price).round_dp(2);
            info!(
                "[MAKER-TAKER FILLED] {} | Qty: {} | PnL: ${:.4} | Latency: {}us",
                ctx.opp.summary,
                hedge_qty,
                realized_pnl,
                ctx.start.elapsed().as_micros()
            );
            return ExecutionReport {
                execution_id: ctx.exec_id,
                opportunity_id: ctx.opp.id,
                strategy: ctx.opp.strategy,
                summary: ctx.opp.summary.clone(),
                status: ExecutionStatus::Filled,
                notional_usd: filled_notional,
                expected_profit_usd: ctx.opp.expected_profit_usd,
                realized_pnl_usd: realized_pnl.round_dp(4),
                total_fees_usd: total_fees.round_dp(4),
                leg_results: vec![res0, res1],
                rollback_results: Vec::new(),
                total_latency_us: ctx.start.elapsed().as_micros() as u64,
                timestamp_ms: ctx.now_ms,
                notes: "Passive Post-Only Maker filled -> instant Anchor hedge completed"
                    .to_string(),
            };
        }

        self.rollback_unhedged_maker_leg(ctx, res0, res1, maker_leg)
            .await
    }

    async fn rollback_unhedged_maker_leg(
        &self,
        ctx: &MakerExecContext<'_>,
        res0: LegExecutionResult,
        res1: LegExecutionResult,
        maker_leg: &PlannedLeg,
    ) -> ExecutionReport {
        let hedge_qty = res0.filled_qty;
        let rb_req = Self::build_request(maker_leg, hedge_qty, true);
        let rb_res = self.executor.execute_order(0, rb_req).await;
        let rb_ok = rb_res.success;
        let total_fees = res0.fee_usd + rb_res.fee_usd;
        let raw_diff = match res0.side {
            Side::Buy => (rb_res.avg_fill_price - res0.avg_fill_price) * hedge_qty,
            Side::Sell => (res0.avg_fill_price - rb_res.avg_fill_price) * hedge_qty,
        };
        let realized_pnl = if rb_ok {
            self.store.quote_to_usd(&res0.symbol, raw_diff) - total_fees
        } else {
            -total_fees
        };
        let (status, note) = if rb_ok {
            if let Some(err) = res1.error.as_deref() {
                self.risk.record_venue_auth_failure(res1.exchange, err);
            }
            self.risk
                .record_execution_failure("Anchor hedge failed after Maker fill; rolled back");
            (
                ExecutionStatus::RolledBack,
                "Anchor hedge failed; emergency unwind on Maker venue completed".to_string(),
            )
        } else {
            self.risk
                .trip_circuit_breaker("Maker-Taker emergency unwind failed");
            (
                ExecutionStatus::RollbackFailed,
                "CRITICAL: Anchor hedge and Maker unwind both failed".to_string(),
            )
        };
        ExecutionReport {
            execution_id: ctx.exec_id,
            opportunity_id: ctx.opp.id,
            strategy: ctx.opp.strategy,
            summary: ctx.opp.summary.clone(),
            status,
            notional_usd: (hedge_qty * res0.avg_fill_price).round_dp(2),
            expected_profit_usd: ctx.opp.expected_profit_usd,
            realized_pnl_usd: realized_pnl.round_dp(4),
            total_fees_usd: total_fees.round_dp(4),
            leg_results: vec![res0, res1],
            rollback_results: vec![rb_res],
            total_latency_us: ctx.start.elapsed().as_micros() as u64,
            timestamp_ms: ctx.now_ms,
            notes: note,
        }
    }

    async fn execute_concurrent_two_leg(&self, opp: &ArbitrageOpportunity) -> ExecutionReport {
        let start = Instant::now();
        let exec_id = Uuid::new_v4();
        let now_ms = Utc::now().timestamp_millis();

        let leg0 = &opp.legs[0];
        let leg1 = &opp.legs[1];

        let req0 = Self::build_request(leg0, leg0.quantity, false);
        let req1 = Self::build_request(leg1, leg1.quantity, false);

        let (res0, res1) = tokio::join!(
            self.executor.execute_order(0, req0),
            self.executor.execute_order(1, req1),
        );

        let leg_results = vec![res0.clone(), res1.clone()];
        let mut rollback_results = Vec::new();

        if res0.success && res1.success {
            self.risk.record_execution_success();
            let total_fees = res0.fee_usd + res1.fee_usd;
            let realized_pnl = Self::compute_two_leg_pnl(opp.strategy, &res0, &res1, total_fees);

            info!(
                "[FILLED] {} | PnL: ${:.4} | Latency: {}us",
                opp.summary,
                realized_pnl,
                start.elapsed().as_micros()
            );

            return ExecutionReport {
                execution_id: exec_id,
                opportunity_id: opp.id,
                strategy: opp.strategy,
                summary: opp.summary.clone(),
                status: ExecutionStatus::Filled,
                notional_usd: opp.notional_usd,
                expected_profit_usd: opp.expected_profit_usd,
                realized_pnl_usd: realized_pnl.round_dp(4),
                total_fees_usd: total_fees.round_dp(4),
                leg_results,
                rollback_results,
                total_latency_us: start.elapsed().as_micros() as u64,
                timestamp_ms: now_ms,
                notes: "All legs filled concurrently".to_string(),
            };
        }

        if res0.success != res1.success {
            let (filled_leg, filled_res, failed_res) = if res0.success {
                (leg0, &res0, &res1)
            } else {
                (leg1, &res1, &res0)
            };

            warn!(
                "[LEG FAILURE] Leg {} on {} failed ({:?}) while Leg {} on {} filled {} {}. Triggering emergency rollback!",
                failed_res.leg_index,
                failed_res.exchange,
                failed_res.error,
                filled_res.leg_index,
                filled_res.exchange,
                filled_res.filled_qty,
                filled_res.symbol
            );

            let rb_req = Self::build_request(filled_leg, filled_res.filled_qty, true);
            let rb_res = self
                .executor
                .execute_order(filled_res.leg_index, rb_req)
                .await;
            let rb_ok = rb_res.success;
            let total_fees = filled_res.fee_usd + rb_res.fee_usd;

            let realized_pnl = if rb_ok {
                let raw_diff = match filled_res.side {
                    Side::Buy => {
                        (rb_res.avg_fill_price - filled_res.avg_fill_price) * filled_res.filled_qty
                    }
                    Side::Sell => {
                        (filled_res.avg_fill_price - rb_res.avg_fill_price) * filled_res.filled_qty
                    }
                };
                self.store.quote_to_usd(&filled_res.symbol, raw_diff) - total_fees
            } else {
                -total_fees
            };

            rollback_results.push(rb_res);

            if rb_ok {
                if let Some(err) = failed_res.error.as_deref() {
                    self.risk
                        .record_venue_auth_failure(failed_res.exchange, err);
                }
                self.risk
                    .record_execution_failure("Single-leg failure rolled back");
                return ExecutionReport {
                    execution_id: exec_id,
                    opportunity_id: opp.id,
                    strategy: opp.strategy,
                    summary: opp.summary.clone(),
                    status: ExecutionStatus::RolledBack,
                    notional_usd: opp.notional_usd,
                    expected_profit_usd: opp.expected_profit_usd,
                    realized_pnl_usd: realized_pnl.round_dp(4),
                    total_fees_usd: total_fees.round_dp(4),
                    leg_results,
                    rollback_results,
                    total_latency_us: start.elapsed().as_micros() as u64,
                    timestamp_ms: now_ms,
                    notes: format!(
                        "Leg {} failed ({}); emergency unwind on {} completed to neutralize delta",
                        failed_res.leg_index,
                        failed_res.error.as_deref().unwrap_or("unknown"),
                        filled_res.exchange
                    ),
                };
            } else {
                error!("CRITICAL: Emergency rollback order failed! Tripping circuit breaker.");
                self.risk
                    .trip_circuit_breaker("Emergency rollback unwind failed");
                return ExecutionReport {
                    execution_id: exec_id,
                    opportunity_id: opp.id,
                    strategy: opp.strategy,
                    summary: opp.summary.clone(),
                    status: ExecutionStatus::RollbackFailed,
                    notional_usd: opp.notional_usd,
                    expected_profit_usd: opp.expected_profit_usd,
                    realized_pnl_usd: realized_pnl.round_dp(4),
                    total_fees_usd: total_fees.round_dp(4),
                    leg_results,
                    rollback_results,
                    total_latency_us: start.elapsed().as_micros() as u64,
                    timestamp_ms: now_ms,
                    notes: "CRITICAL: Both leg and rollback failed; circuit breaker engaged"
                        .to_string(),
                };
            }
        }

        for res in &leg_results {
            if !res.success {
                if let Some(err) = res.error.as_deref() {
                    self.risk.record_venue_auth_failure(res.exchange, err);
                }
            }
        }
        self.risk.record_execution_failure("Both legs rejected");
        ExecutionReport {
            execution_id: exec_id,
            opportunity_id: opp.id,
            strategy: opp.strategy,
            summary: opp.summary.clone(),
            status: ExecutionStatus::RolledBack,
            notional_usd: opp.notional_usd,
            expected_profit_usd: opp.expected_profit_usd,
            realized_pnl_usd: Decimal::ZERO,
            total_fees_usd: Decimal::ZERO,
            leg_results,
            rollback_results,
            total_latency_us: start.elapsed().as_micros() as u64,
            timestamp_ms: now_ms,
            notes: "Both legs rejected cleanly; zero delta exposure".to_string(),
        }
    }

    async fn execute_sequential_triangular(&self, opp: &ArbitrageOpportunity) -> ExecutionReport {
        let start = Instant::now();
        let exec_id = Uuid::new_v4();
        let now_ms = Utc::now().timestamp_millis();

        let leg0 = &opp.legs[0];
        let leg1 = &opp.legs[1];
        let leg2 = &opp.legs[2];
        let fee_rate = self
            .config_mgr
            .get()
            .exchanges
            .taker_fee_rate(leg0.exchange, leg0.instrument);

        let mut leg_results = Vec::with_capacity(3);
        let mut rollback_results = Vec::new();

        let res0 = self
            .executor
            .execute_order(0, Self::build_request(leg0, leg0.quantity, false))
            .await;
        leg_results.push(res0.clone());

        if !res0.success {
            self.risk
                .record_execution_failure("Triangular leg 0 failed");
            return ExecutionReport {
                execution_id: exec_id,
                opportunity_id: opp.id,
                strategy: opp.strategy,
                summary: opp.summary.clone(),
                status: ExecutionStatus::RolledBack,
                notional_usd: opp.notional_usd,
                expected_profit_usd: opp.expected_profit_usd,
                realized_pnl_usd: Decimal::ZERO,
                total_fees_usd: Decimal::ZERO,
                leg_results,
                rollback_results,
                total_latency_us: start.elapsed().as_micros() as u64,
                timestamp_ms: now_ms,
                notes: "Leg 0 rejected cleanly; no capital committed".to_string(),
            };
        }

        let initial_usdt_spent = res0.filled_qty * res0.avg_fill_price;
        let held_after_leg0 = res0.filled_qty * (dec!(1) - fee_rate);

        let leg1_qty = match leg1.side {
            Side::Buy => {
                let px = self
                    .store
                    .get_book(leg1.exchange, &leg1.symbol, leg1.instrument)
                    .and_then(|b| b.vwap_buy_by_quote(held_after_leg0))
                    .map(|f| f.base_qty)
                    .unwrap_or(leg1.quantity);
                px.round_dp(6)
            }
            Side::Sell => held_after_leg0.round_dp(6),
        };

        let res1 = self
            .executor
            .execute_order(1, Self::build_request(leg1, leg1_qty, false))
            .await;
        leg_results.push(res1.clone());

        if !res1.success {
            warn!("Triangular Leg 1 failed; unwinding Leg 0 holding back to USDT");
            let rb0 = self
                .executor
                .execute_order(0, Self::build_request(leg0, res0.filled_qty, true))
                .await;
            let rb_ok = rb0.success;
            let total_fees = res0.fee_usd + rb0.fee_usd;
            let recovered_usdt = rb0.filled_qty * rb0.avg_fill_price;
            let pnl = (recovered_usdt - initial_usdt_spent) - total_fees;
            rollback_results.push(rb0);

            if rb_ok {
                self.risk
                    .record_execution_failure("Triangular leg 1 rolled back");
                return ExecutionReport {
                    execution_id: exec_id,
                    opportunity_id: opp.id,
                    strategy: opp.strategy,
                    summary: opp.summary.clone(),
                    status: ExecutionStatus::RolledBack,
                    notional_usd: opp.notional_usd,
                    expected_profit_usd: opp.expected_profit_usd,
                    realized_pnl_usd: pnl.round_dp(4),
                    total_fees_usd: total_fees.round_dp(4),
                    leg_results,
                    rollback_results,
                    total_latency_us: start.elapsed().as_micros() as u64,
                    timestamp_ms: now_ms,
                    notes: "Leg 1 failed; Leg 0 position unwound back to USDT".to_string(),
                };
            } else {
                self.risk
                    .trip_circuit_breaker("Triangular rollback unwind failed");
                return ExecutionReport {
                    execution_id: exec_id,
                    opportunity_id: opp.id,
                    strategy: opp.strategy,
                    summary: opp.summary.clone(),
                    status: ExecutionStatus::RollbackFailed,
                    notional_usd: opp.notional_usd,
                    expected_profit_usd: opp.expected_profit_usd,
                    realized_pnl_usd: (-total_fees).round_dp(4),
                    total_fees_usd: total_fees.round_dp(4),
                    leg_results,
                    rollback_results,
                    total_latency_us: start.elapsed().as_micros() as u64,
                    timestamp_ms: now_ms,
                    notes: "CRITICAL: Triangular Leg 0 unwind failed".to_string(),
                };
            }
        }

        let leg2_qty = match leg1.side {
            Side::Buy => (res1.filled_qty * (dec!(1) - fee_rate)).round_dp(6),
            Side::Sell => {
                (res1.filled_qty * res1.avg_fill_price * (dec!(1) - fee_rate)).round_dp(6)
            }
        };

        let res2 = self
            .executor
            .execute_order(2, Self::build_request(leg2, leg2_qty, false))
            .await;
        leg_results.push(res2.clone());

        if !res2.success {
            warn!("Triangular Leg 2 failed; unwinding Leg 1 and Leg 0 back to USDT");
            let rb1 = self
                .executor
                .execute_order(1, Self::build_request(leg1, res1.filled_qty, true))
                .await;
            let rb0 = self
                .executor
                .execute_order(0, Self::build_request(leg0, res0.filled_qty, true))
                .await;
            let rb_ok = rb1.success && rb0.success;
            let total_fees = res0.fee_usd + res1.fee_usd + rb1.fee_usd + rb0.fee_usd;
            let recovered_usdt = rb0.filled_qty * rb0.avg_fill_price;
            let pnl = (recovered_usdt - initial_usdt_spent) - total_fees;
            rollback_results.push(rb1);
            rollback_results.push(rb0);

            if rb_ok {
                self.risk
                    .record_execution_failure("Triangular leg 2 rolled back");
                return ExecutionReport {
                    execution_id: exec_id,
                    opportunity_id: opp.id,
                    strategy: opp.strategy,
                    summary: opp.summary.clone(),
                    status: ExecutionStatus::RolledBack,
                    notional_usd: opp.notional_usd,
                    expected_profit_usd: opp.expected_profit_usd,
                    realized_pnl_usd: pnl.round_dp(4),
                    total_fees_usd: total_fees.round_dp(4),
                    leg_results,
                    rollback_results,
                    total_latency_us: start.elapsed().as_micros() as u64,
                    timestamp_ms: now_ms,
                    notes: "Leg 2 failed; reverse unwind across Leg 1 & Leg 0 completed"
                        .to_string(),
                };
            } else {
                self.risk
                    .trip_circuit_breaker("Triangular multi-hop rollback failed");
                return ExecutionReport {
                    execution_id: exec_id,
                    opportunity_id: opp.id,
                    strategy: opp.strategy,
                    summary: opp.summary.clone(),
                    status: ExecutionStatus::RollbackFailed,
                    notional_usd: opp.notional_usd,
                    expected_profit_usd: opp.expected_profit_usd,
                    realized_pnl_usd: (-total_fees).round_dp(4),
                    total_fees_usd: total_fees.round_dp(4),
                    leg_results,
                    rollback_results,
                    total_latency_us: start.elapsed().as_micros() as u64,
                    timestamp_ms: now_ms,
                    notes: "CRITICAL: Triangular multi-hop rollback failed".to_string(),
                };
            }
        }

        self.risk.record_execution_success();
        let final_usdt = res2.filled_qty * res2.avg_fill_price;
        let total_fees = res0.fee_usd + res1.fee_usd + res2.fee_usd;
        let realized_pnl = (final_usdt - initial_usdt_spent) - res2.fee_usd - res0.fee_usd;

        info!(
            "[FILLED TRIANGULAR] {} | PnL: ${:.4} | Latency: {}us",
            opp.summary,
            realized_pnl,
            start.elapsed().as_micros()
        );

        ExecutionReport {
            execution_id: exec_id,
            opportunity_id: opp.id,
            strategy: opp.strategy,
            summary: opp.summary.clone(),
            status: ExecutionStatus::Filled,
            notional_usd: opp.notional_usd,
            expected_profit_usd: opp.expected_profit_usd,
            realized_pnl_usd: realized_pnl.round_dp(4),
            total_fees_usd: total_fees.round_dp(4),
            leg_results,
            rollback_results,
            total_latency_us: start.elapsed().as_micros() as u64,
            timestamp_ms: now_ms,
            notes: "3-leg triangular cycle completed".to_string(),
        }
    }

    fn compute_two_leg_pnl(
        strategy: StrategyKind,
        res0: &LegExecutionResult,
        res1: &LegExecutionResult,
        total_fees: Decimal,
    ) -> Decimal {
        if res0.symbol != res1.symbol {
            return -total_fees;
        }
        let (buy_res, sell_res) = if res0.side == Side::Buy {
            (res0, res1)
        } else {
            (res1, res0)
        };
        let qty = buy_res.filled_qty.min(sell_res.filled_qty);
        let spread_capture = (sell_res.avg_fill_price - buy_res.avg_fill_price) * qty;

        match strategy {
            StrategyKind::Spatial | StrategyKind::FundingRate | StrategyKind::Dislocation => {
                spread_capture - total_fees
            }
            StrategyKind::Triangular => Decimal::ZERO,
        }
    }
}
