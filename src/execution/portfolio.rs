use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::config::PaperConfig;
use crate::market::store::MarketStore;
use crate::types::{split_symbol, ExchangeId, InstrumentType, Side};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeWalletView {
    pub exchange: ExchangeId,
    pub spot_balances: HashMap<String, Decimal>,
    pub perp_positions: HashMap<String, Decimal>,
    pub estimated_equity_usd: Decimal,
}

#[derive(Clone)]
pub struct AccountPortfolio {
    inner: Arc<RwLock<PortfolioInner>>,
}

struct PortfolioInner {
    spot_balances: HashMap<(ExchangeId, String), Decimal>,
    perp_positions: HashMap<(ExchangeId, String), Decimal>,
}

impl AccountPortfolio {
    pub fn new_paper(paper_cfg: &PaperConfig, enabled_exchanges: &[ExchangeId]) -> Self {
        let portfolio = Self {
            inner: Arc::new(RwLock::new(PortfolioInner {
                spot_balances: HashMap::new(),
                perp_positions: HashMap::new(),
            })),
        };
        portfolio.reset_to_paper_config(paper_cfg, enabled_exchanges);
        portfolio
    }

    pub fn reset_to_paper_config(&self, paper_cfg: &PaperConfig, exchanges: &[ExchangeId]) {
        let mut guard = self.inner.write();
        guard.spot_balances.clear();
        guard.perp_positions.clear();
        let initial = paper_cfg.initial_balances();
        let targets = if exchanges.is_empty() {
            &ExchangeId::ALL[..]
        } else {
            exchanges
        };
        for &ex in targets {
            for (asset, qty) in &initial {
                if *qty > Decimal::ZERO {
                    guard.spot_balances.insert((ex, asset.clone()), *qty);
                }
            }
        }
    }

    pub fn spot_balance(&self, exchange: ExchangeId, asset: &str) -> Decimal {
        self.inner
            .read()
            .spot_balances
            .get(&(exchange, asset.to_uppercase()))
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    pub fn set_spot_balance(&self, exchange: ExchangeId, asset: &str, amount: Decimal) {
        self.inner
            .write()
            .spot_balances
            .insert((exchange, asset.to_uppercase()), amount.max(Decimal::ZERO));
    }

    pub fn perp_position(&self, exchange: ExchangeId, symbol: &str) -> Decimal {
        self.inner
            .read()
            .perp_positions
            .get(&(exchange, symbol.to_string()))
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    pub fn clear_perp_positions(&self) {
        self.inner.write().perp_positions.clear();
    }

    /// 用控制面同步的交易所真实永续合约净头寸快照覆盖本地持仓视图，保障重启后防重复开仓与配额计算精确一致。
    pub fn sync_live_perp_positions(&self, positions: &[(ExchangeId, String, Decimal)]) {
        let mut guard = self.inner.write();
        guard.perp_positions.clear();
        for (ex, sym, qty) in positions {
            if !qty.is_zero() {
                guard.perp_positions.insert((*ex, sym.clone()), *qty);
            }
        }
    }

    /// 计算指定策略租约绑定交易所与监控币对范围内的单边对冲已占用持仓名义金额（每币对取 `max(多头名义, 空头名义)`）。
    pub fn single_side_perp_exposure_for_scope(
        &self,
        allowed_exchanges: &[ExchangeId],
        symbols: &[String],
        store: &MarketStore,
    ) -> Decimal {
        let guard = self.inner.read();
        let mut per_sym: HashMap<&str, (Decimal, Decimal)> = HashMap::new();
        for ((ex, sym), &qty) in &guard.perp_positions {
            if qty.is_zero() {
                continue;
            }
            if !allowed_exchanges.is_empty() && !allowed_exchanges.contains(ex) {
                continue;
            }
            if !symbols.is_empty() && !symbols.contains(sym) {
                continue;
            }
            let px = store
                .get_book(*ex, sym, InstrumentType::Perp)
                .and_then(|b| b.mid_price())
                .or_else(|| split_symbol(sym).and_then(|(base, _)| store.estimate_usd_price(base)))
                .unwrap_or(Decimal::ZERO);
            let leg_usd = qty.abs() * px;
            let entry = per_sym
                .entry(sym.as_str())
                .or_insert((Decimal::ZERO, Decimal::ZERO));
            if qty > Decimal::ZERO {
                entry.0 += leg_usd;
            } else {
                entry.1 += leg_usd;
            }
        }
        per_sym
            .values()
            .map(|(long_usd, short_usd)| (*long_usd).max(*short_usd))
            .sum()
    }

    pub fn total_perp_exposure_usd(&self, store: &MarketStore) -> Decimal {
        let guard = self.inner.read();
        let mut total = Decimal::ZERO;
        for ((ex, sym), &qty) in &guard.perp_positions {
            if qty.is_zero() {
                continue;
            }
            let price = store
                .get_book(*ex, sym, InstrumentType::Perp)
                .and_then(|b| b.mid_price())
                .or_else(|| {
                    let (base, _) = split_symbol(sym)?;
                    store.estimate_usd_price(base)
                })
                .unwrap_or(Decimal::ZERO);
            total += qty.abs() * price;
        }
        total
    }

    /// Updates virtual balances/positions upon a confirmed leg fill.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_fill(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        side: Side,
        base_qty: Decimal,
        avg_price: Decimal,
        fee_usd: Decimal,
    ) {
        let Some((base, quote)) = split_symbol(symbol) else {
            return;
        };
        let mut guard = self.inner.write();
        let quote_qty = base_qty * avg_price;

        match instrument {
            InstrumentType::Spot => {
                match side {
                    Side::Buy => {
                        let q_bal = guard
                            .spot_balances
                            .entry((exchange, quote.to_string()))
                            .or_insert(Decimal::ZERO);
                        *q_bal = (*q_bal - quote_qty).max(Decimal::ZERO);

                        let b_bal = guard
                            .spot_balances
                            .entry((exchange, base.to_string()))
                            .or_insert(Decimal::ZERO);
                        *b_bal += base_qty;
                    }
                    Side::Sell => {
                        let b_bal = guard
                            .spot_balances
                            .entry((exchange, base.to_string()))
                            .or_insert(Decimal::ZERO);
                        *b_bal = (*b_bal - base_qty).max(Decimal::ZERO);

                        let q_bal = guard
                            .spot_balances
                            .entry((exchange, quote.to_string()))
                            .or_insert(Decimal::ZERO);
                        *q_bal += quote_qty;
                    }
                }
                let usdt_bal = guard
                    .spot_balances
                    .entry((exchange, "USDT".to_string()))
                    .or_insert(Decimal::ZERO);
                *usdt_bal = (*usdt_bal - fee_usd).max(Decimal::ZERO);
            }
            InstrumentType::Perp => {
                let pos = guard
                    .perp_positions
                    .entry((exchange, symbol.to_string()))
                    .or_insert(Decimal::ZERO);
                match side {
                    Side::Buy => *pos += base_qty,
                    Side::Sell => *pos -= base_qty,
                }
                let usdt_bal = guard
                    .spot_balances
                    .entry((exchange, "USDT".to_string()))
                    .or_insert(Decimal::ZERO);
                *usdt_bal = (*usdt_bal - fee_usd).max(Decimal::ZERO);
            }
        }
    }

    pub fn snapshot_wallets(&self, store: &MarketStore) -> Vec<ExchangeWalletView> {
        let guard = self.inner.read();
        let mut views = Vec::new();

        for ex in ExchangeId::ALL {
            let mut spot_map = HashMap::new();
            let mut perp_map = HashMap::new();
            let mut equity_usd = Decimal::ZERO;

            for ((e, asset), &qty) in &guard.spot_balances {
                if *e == ex {
                    spot_map.insert(asset.clone(), qty.round_dp(6));
                    let px = store.estimate_usd_price(asset).unwrap_or(Decimal::ZERO);
                    equity_usd += qty * px;
                }
            }

            for ((e, sym), &qty) in &guard.perp_positions {
                if *e == ex && qty.abs() > dec!(0.0000001) {
                    perp_map.insert(sym.clone(), qty.round_dp(6));
                }
            }

            if !spot_map.is_empty() || !perp_map.is_empty() {
                views.push(ExchangeWalletView {
                    exchange: ex,
                    spot_balances: spot_map,
                    perp_positions: perp_map,
                    estimated_equity_usd: equity_usd.round_dp(2),
                });
            }
        }

        views
    }
}
