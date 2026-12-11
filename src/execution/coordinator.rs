use std::sync::Arc;
use std::time::Instant;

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
            order_type: OrderType::Market,
            quantity: qty,
            limit_price: Some(leg.expected_price),
            is_rollback,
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
