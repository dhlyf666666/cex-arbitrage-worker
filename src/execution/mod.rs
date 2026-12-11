pub mod coordinator;
pub mod hyperliquid_signer;
pub mod live;
pub mod paper;
pub mod portfolio;
pub mod ws_trade;

use async_trait::async_trait;
use rust_decimal::Decimal;

use crate::config::ExecutionMode;
use crate::execution::live::LiveRestExecutor;
use crate::execution::paper::PaperExecutor;
use crate::persistence::ConfigManager;
use crate::types::{LegExecutionResult, MakerOrderProgress, OrderRequest};

#[async_trait]
pub trait ExchangeExecutor: Send + Sync {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult;

    /// 查询被动做市挂单在交易所撮合引擎中的最新累计成交量与终态标记。
    async fn query_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        Some(MakerOrderProgress {
            exchange_order_id: exchange_order_id.to_string(),
            filled_qty: req.quantity,
            avg_fill_price: req.limit_price.unwrap_or_default(),
            is_terminal: true,
        })
    }

    /// 撤销仍在盘口驻留的被动做市限价单，并返回撤单完成时刻的最终累计成交进度。
    async fn cancel_maker_order(
        &self,
        _req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        Some(MakerOrderProgress {
            exchange_order_id: exchange_order_id.to_string(),
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            is_terminal: true,
        })
    }
}

/// Dynamically routes order execution to PaperExecutor or LiveRestExecutor
/// based on the current runtime `execution_mode` in `ConfigManager`.
#[derive(Clone)]
pub struct DynamicModeExecutor {
    config_mgr: ConfigManager,
    paper: PaperExecutor,
    live: LiveRestExecutor,
}

impl DynamicModeExecutor {
    pub fn new(config_mgr: ConfigManager, paper: PaperExecutor, live: LiveRestExecutor) -> Self {
        Self {
            config_mgr,
            paper,
            live,
        }
    }
}

#[async_trait]
impl ExchangeExecutor for DynamicModeExecutor {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
        match self.config_mgr.get().execution_mode {
            ExecutionMode::Paper => self.paper.execute_order(leg_index, req).await,
            ExecutionMode::Live => self.live.execute_order(leg_index, req).await,
        }
    }

    async fn query_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        match self.config_mgr.get().execution_mode {
            ExecutionMode::Paper => self.paper.query_maker_order(req, exchange_order_id).await,
            ExecutionMode::Live => self.live.query_maker_order(req, exchange_order_id).await,
        }
    }

    async fn cancel_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        match self.config_mgr.get().execution_mode {
            ExecutionMode::Paper => self.paper.cancel_maker_order(req, exchange_order_id).await,
            ExecutionMode::Live => self.live.cancel_maker_order(req, exchange_order_id).await,
        }
    }
}
