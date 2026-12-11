pub mod coordinator;
pub mod live;
pub mod paper;
pub mod portfolio;
pub mod ws_trade;

use async_trait::async_trait;

use crate::config::ExecutionMode;
use crate::execution::live::LiveRestExecutor;
use crate::execution::paper::PaperExecutor;
use crate::persistence::ConfigManager;
use crate::types::{LegExecutionResult, OrderRequest};

#[async_trait]
pub trait ExchangeExecutor: Send + Sync {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult;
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
}
