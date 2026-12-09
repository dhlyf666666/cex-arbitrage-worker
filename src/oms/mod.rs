use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::types::{ExchangeId, ExecutionReport, ExecutionStatus, StrategyKind};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DustItemView {
    pub exchange: ExchangeId,
    pub asset: String,
    pub dust_qty: Decimal,
    pub estimated_usd: Decimal,
    pub sweepable: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PnlWaterfallSnapshot {
    pub gross_spread_usd: Decimal,
    pub funding_income_usd: Decimal,
    pub maker_rebates_usd: Decimal,
    pub basis_convergence_usd: Decimal,
    pub taker_fees_usd: Decimal,
    pub slippage_cost_usd: Decimal,
    pub rollback_friction_usd: Decimal,
    pub borrow_interest_usd: Decimal,
    pub net_realized_pnl_usd: Decimal,
    pub by_strategy: HashMap<String, Decimal>,
    pub by_symbol: HashMap<String, Decimal>,
    pub by_exchange: HashMap<String, Decimal>,
}

/// Manages fractional base-asset dust from step quantization / fee-in-base rounding
/// and computes institutional PnL waterfall attribution across strategies, symbols, and venues.
#[derive(Clone, Default)]
pub struct OmsAccountingEngine {
    dust_balances: Arc<RwLock<HashMap<(ExchangeId, String), Decimal>>>,
    waterfall: Arc<RwLock<PnlWaterfallSnapshot>>,
}

impl OmsAccountingEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_dust(&self, exchange: ExchangeId, asset: &str, qty: Decimal) {
        if qty <= Decimal::ZERO {
            return;
        }
        let mut guard = self.dust_balances.write();
        let entry = guard
            .entry((exchange, asset.to_uppercase()))
            .or_insert(Decimal::ZERO);
        *entry = (*entry + qty).round_dp(8);
    }

    pub fn list_dust(&self, store: &MarketStore) -> Vec<DustItemView> {
        let guard = self.dust_balances.read();
        let mut out = Vec::new();
        for ((ex, asset), &qty) in guard.iter() {
            if qty <= Decimal::ZERO {
                continue;
            }
            let px = store.estimate_usd_price(asset).unwrap_or(Decimal::ZERO);
            let usd = (qty * px).round_dp(4);
            out.push(DustItemView {
                exchange: *ex,
                asset: asset.clone(),
                dust_qty: qty,
                estimated_usd: usd,
                sweepable: usd >= dec!(5.0),
            });
        }
        out.sort_by_key(|b| std::cmp::Reverse(b.estimated_usd));
        out
    }

    /// Sweeps accumulated dust items whose USD value meets exchange `min_notional` ($5) back into USDT!
    pub fn sweep_ready_dust(
        &self,
        store: &MarketStore,
        portfolio: &AccountPortfolio,
    ) -> (usize, Decimal) {
        let mut guard = self.dust_balances.write();
        let mut swept_count = 0usize;
        let mut total_recovered_usd = Decimal::ZERO;

        let keys: Vec<(ExchangeId, String)> = guard.keys().cloned().collect();
        for (ex, asset) in keys {
            let qty = guard
                .get(&(ex, asset.clone()))
                .copied()
                .unwrap_or(Decimal::ZERO);
            let px = store.estimate_usd_price(&asset).unwrap_or(Decimal::ZERO);
            let usd = qty * px;
            if usd >= dec!(5.0) {
                let net_usdt = (usd * dec!(0.999)).round_dp(4);
                let cur_usdt = portfolio.spot_balance(ex, "USDT");
                portfolio.set_spot_balance(ex, "USDT", cur_usdt + net_usdt);
                guard.insert((ex, asset), Decimal::ZERO);
                swept_count += 1;
                total_recovered_usd += net_usdt;
            }
        }

        (swept_count, total_recovered_usd.round_dp(4))
    }

    pub fn record_execution_attribution(&self, report: &ExecutionReport) {
        let mut w = self.waterfall.write();

        match report.status {
            ExecutionStatus::Filled => {
                let gross = report.realized_pnl_usd + report.total_fees_usd;
                match report.strategy {
                    StrategyKind::Spatial
                    | StrategyKind::Triangular
                    | StrategyKind::Dislocation => {
                        w.gross_spread_usd =
                            (w.gross_spread_usd + gross.max(Decimal::ZERO)).round_dp(4);
                    }
                    StrategyKind::FundingRate => {
                        w.basis_convergence_usd = (w.basis_convergence_usd + gross).round_dp(4);
                    }
                }
                if report.total_fees_usd < Decimal::ZERO {
                    w.maker_rebates_usd =
                        (w.maker_rebates_usd + report.total_fees_usd.abs()).round_dp(4);
                } else {
                    w.taker_fees_usd = (w.taker_fees_usd + report.total_fees_usd).round_dp(4);
                }
                let slip = (report.expected_profit_usd - report.realized_pnl_usd)
                    .max(Decimal::ZERO)
                    .round_dp(4);
                w.slippage_cost_usd = (w.slippage_cost_usd + slip).round_dp(4);
            }
            ExecutionStatus::RolledBack | ExecutionStatus::RollbackFailed => {
                let friction = report.realized_pnl_usd.abs();
                w.rollback_friction_usd = (w.rollback_friction_usd + friction).round_dp(4);
                if report.total_fees_usd > Decimal::ZERO {
                    w.taker_fees_usd = (w.taker_fees_usd + report.total_fees_usd).round_dp(4);
                }
            }
            ExecutionStatus::RejectedByRisk => return,
        }

        w.net_realized_pnl_usd = (w.net_realized_pnl_usd + report.realized_pnl_usd).round_dp(4);

        let strat_key = format!("{:?}", report.strategy);
        let s_entry = w.by_strategy.entry(strat_key).or_insert(Decimal::ZERO);
        *s_entry = (*s_entry + report.realized_pnl_usd).round_dp(4);

        if let Some(first_leg) = report.leg_results.first() {
            let sym_entry = w
                .by_symbol
                .entry(first_leg.symbol.clone())
                .or_insert(Decimal::ZERO);
            *sym_entry = (*sym_entry + report.realized_pnl_usd).round_dp(4);
        }

        let leg_count = Decimal::from(report.leg_results.len().max(1) as u64);
        let per_leg_pnl = (report.realized_pnl_usd / leg_count).round_dp(4);
        for leg in &report.leg_results {
            let ex_entry = w
                .by_exchange
                .entry(leg.exchange.display_name().to_string())
                .or_insert(Decimal::ZERO);
            *ex_entry = (*ex_entry + per_leg_pnl).round_dp(4);
        }
    }

    pub fn record_funding_settlement(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        payout_usd: Decimal,
    ) {
        let mut w = self.waterfall.write();
        w.funding_income_usd = (w.funding_income_usd + payout_usd).round_dp(4);
        w.net_realized_pnl_usd = (w.net_realized_pnl_usd + payout_usd).round_dp(4);

        let s_entry = w
            .by_strategy
            .entry("FundingRate".to_string())
            .or_insert(Decimal::ZERO);
        *s_entry = (*s_entry + payout_usd).round_dp(4);

        let sym_entry = w
            .by_symbol
            .entry(symbol.to_string())
            .or_insert(Decimal::ZERO);
        *sym_entry = (*sym_entry + payout_usd).round_dp(4);

        let ex_entry = w
            .by_exchange
            .entry(exchange.display_name().to_string())
            .or_insert(Decimal::ZERO);
        *ex_entry = (*ex_entry + payout_usd).round_dp(4);
    }

    pub fn waterfall_snapshot(&self) -> PnlWaterfallSnapshot {
        self.waterfall.read().clone()
    }

    pub fn reset(&self) {
        self.dust_balances.write().clear();
        *self.waterfall.write() = PnlWaterfallSnapshot::default();
    }
}
