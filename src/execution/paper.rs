use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use rand::Rng;
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::config::{ExchangesConfig, SystemConfig};
use crate::execution::portfolio::AccountPortfolio;
use crate::execution::ExchangeExecutor;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{LegExecutionResult, OrderBookSnapshot, OrderRequest, OrderType, Side, VwapFill};

/// 模拟盘口被动做市单允许贴离买一/卖一的最大偏离比例（超过 15 bps 视为深档挂单无法即时成交）。
const PAPER_MAKER_TOP_QUEUE_TOLERANCE: Decimal = Decimal::from_parts(15, 0, 0, false, 4);

#[derive(Clone)]
pub struct PaperExecutor {
    store: MarketStore,
    config_mgr: ConfigManager,
    portfolio: AccountPortfolio,
    armed_fault: Arc<AtomicBool>,
    armed_fault_leg: Arc<AtomicUsize>,
}

impl PaperExecutor {
    pub fn new_with_manager(
        store: MarketStore,
        config_mgr: ConfigManager,
        portfolio: AccountPortfolio,
    ) -> Self {
        Self {
            store,
            config_mgr,
            portfolio,
            armed_fault: Arc::new(AtomicBool::new(false)),
            armed_fault_leg: Arc::new(AtomicUsize::new(1)),
        }
    }

    pub fn new(
        store: MarketStore,
        exchanges: ExchangesConfig,
        portfolio: AccountPortfolio,
        random_failure_rate: f64,
    ) -> Self {
        let mut sys = SystemConfig {
            exchanges,
            ..Default::default()
        };
        sys.risk.simulated_leg_failure_rate = random_failure_rate.clamp(0.0, 1.0);
        Self::new_with_manager(store, ConfigManager::new(sys, None), portfolio)
    }

    /// Arms a deterministic one-shot leg failure on `leg_index` (never affects rollback orders).
    pub fn arm_one_shot_leg_failure(&self, leg_index: usize) {
        self.armed_fault_leg.store(leg_index, Ordering::SeqCst);
        self.armed_fault.store(true, Ordering::SeqCst);
    }

    fn armed_or_simulated_reject(&self, leg_index: usize, is_rollback: bool, random_rate: f64) -> bool {
        if is_rollback {
            return false;
        }
        if self.armed_fault.load(Ordering::SeqCst)
            && self.armed_fault_leg.load(Ordering::SeqCst) == leg_index
            && self
                .armed_fault
                .compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return true;
        }
        let clamped = random_rate.clamp(0.0, 1.0);
        if clamped > 0.0 {
            let mut rng = rand::thread_rng();
            return rng.gen_bool(clamped);
        }
        false
    }

    fn rejected_leg(
        leg_index: usize,
        req: OrderRequest,
        reason: &str,
        latency_us: u64,
    ) -> LegExecutionResult {
        LegExecutionResult {
            leg_index,
            exchange: req.exchange,
            symbol: req.symbol,
            instrument: req.instrument,
            side: req.side,
            requested_qty: req.quantity,
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            fee_usd: Decimal::ZERO,
            success: false,
            is_rollback: req.is_rollback,
            exchange_order_id: None,
            error: Some(reason.to_string()),
            latency_us,
        }
    }

    /// 按订单执行类型（Post-Only 被动挂单、IOC 滑点保护限价单、市价单）模拟真实盘口撮合与拒单边界。
    fn simulate_book_fill(
        book: &OrderBookSnapshot,
        req: &OrderRequest,
    ) -> std::result::Result<VwapFill, &'static str> {
        match req.order_type {
            OrderType::PostOnly => {
                let limit_px = req
                    .limit_price
                    .filter(|p| *p > Decimal::ZERO)
                    .ok_or("Post-Only order missing valid limit_price")?;
                match req.side {
                    Side::Buy => {
                        if let Some(best_ask) = book.best_ask() {
                            if limit_px >= best_ask.price {
                                return Err("Post-Only (GTX) rejected: buy limit crosses best ask");
                            }
                        }
                        if let Some(best_bid) = book.best_bid() {
                            let floor_px =
                                best_bid.price * (Decimal::ONE - PAPER_MAKER_TOP_QUEUE_TOLERANCE);
                            if limit_px < floor_px {
                                return Err("Post-Only buy quote drifted behind top queue");
                            }
                        }
                    }
                    Side::Sell => {
                        if let Some(best_bid) = book.best_bid() {
                            if limit_px <= best_bid.price {
                                return Err("Post-Only (GTX) rejected: sell limit crosses best bid");
                            }
                        }
                        if let Some(best_ask) = book.best_ask() {
                            let ceil_px =
                                best_ask.price * (Decimal::ONE + PAPER_MAKER_TOP_QUEUE_TOLERANCE);
                            if limit_px > ceil_px {
                                return Err("Post-Only sell quote drifted behind top queue");
                            }
                        }
                    }
                }
                Ok(VwapFill {
                    avg_price: limit_px,
                    base_qty: req.quantity,
                    quote_qty: req.quantity * limit_px,
                    worst_price: limit_px,
                })
            }
            OrderType::IocLimit => {
                let fill = match req.side {
                    Side::Buy => book.vwap_buy_base(req.quantity),
                    Side::Sell => book.vwap_sell_base(req.quantity),
                }
                .ok_or("Insufficient L2 orderbook depth to fill requested quantity")?;
                if let Some(limit_px) = req.limit_price.filter(|p| *p > Decimal::ZERO) {
                    let slipped = match req.side {
                        Side::Buy => fill.avg_price > limit_px,
                        Side::Sell => fill.avg_price < limit_px,
                    };
                    if slipped {
                        return Err("IOC limit slippage protection rejected order");
                    }
                }
                Ok(fill)
            }
            OrderType::Market => match req.side {
                Side::Buy => book.vwap_buy_base(req.quantity),
                Side::Sell => book.vwap_sell_base(req.quantity),
            }
            .ok_or("Insufficient L2 orderbook depth to fill requested quantity"),
        }
    }
}

#[async_trait]
impl ExchangeExecutor for PaperExecutor {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
        let start = Instant::now();
        let sys_cfg = self.config_mgr.get();

        if self.armed_or_simulated_reject(
            leg_index,
            req.is_rollback,
            sys_cfg.risk.simulated_leg_failure_rate,
        ) {
            return Self::rejected_leg(
                leg_index,
                req,
                "Exchange IOC liquidity rejected / simulated leg timeout",
                start.elapsed().as_micros() as u64 + 180,
            );
        }

        let Some(book) = self
            .store
            .get_book(req.exchange, &req.symbol, req.instrument)
        else {
            return Self::rejected_leg(
                leg_index,
                req,
                "No active orderbook snapshot for venue/symbol",
                start.elapsed().as_micros() as u64,
            );
        };

        let fill = match Self::simulate_book_fill(&book, &req) {
            Ok(f) => f,
            Err(reason) => {
                return Self::rejected_leg(
                    leg_index,
                    req,
                    reason,
                    start.elapsed().as_micros() as u64,
                );
            }
        };

        let fee_rate = match req.order_type {
            OrderType::PostOnly => sys_cfg.exchanges.maker_fee_rate(req.exchange, req.instrument),
            OrderType::Market | OrderType::IocLimit => {
                sys_cfg.exchanges.taker_fee_rate(req.exchange, req.instrument)
            }
        };
        let quote_notional_usd = self.store.quote_to_usd(&req.symbol, fill.quote_qty);
        let fee_usd = (quote_notional_usd * fee_rate).round_dp(6);

        self.portfolio.apply_fill(
            req.exchange,
            &req.symbol,
            req.instrument,
            req.side,
            fill.base_qty,
            fill.avg_price,
            fee_usd,
        );

        let sim_network_us = if req.is_rollback { 240 } else { 145 };
        LegExecutionResult {
            leg_index,
            exchange: req.exchange,
            symbol: req.symbol,
            instrument: req.instrument,
            side: req.side,
            requested_qty: req.quantity,
            filled_qty: fill.base_qty.round_dp(6),
            avg_fill_price: fill.avg_price.round_dp(6),
            fee_usd,
            success: true,
            is_rollback: req.is_rollback,
            exchange_order_id: Some(format!("paper-{}", &Uuid::new_v4().to_string()[..8])),
            error: None,
            latency_us: start.elapsed().as_micros() as u64 + sim_network_us,
        }
    }
}
