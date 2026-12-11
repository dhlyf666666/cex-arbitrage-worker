use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::types::{ExchangeId, InstrumentType};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Paper,
    Live,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedMode {
    Simulated,
    HybridAuto,
    Live,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemConfig {
    pub execution_mode: ExecutionMode,
    pub feed_mode: FeedMode,
    pub symbols: Vec<String>,
    pub server: ServerConfig,
    #[serde(default)]
    pub cluster: ClusterRuntimeConfig,
    pub exchanges: ExchangesConfig,
    pub strategies: StrategiesConfig,
    pub risk: RiskConfig,
    #[serde(default)]
    pub alerts: AlertsConfig,
    pub paper: PaperConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterRuntimeConfig {
    #[serde(default)]
    pub node_role: crate::types::NodeRole,
    pub worker_shards: usize,
    pub wal_queue_capacity: usize,
    pub wal_batch_size: usize,
    pub wal_flush_interval_ms: u64,
    pub strategy_sla_budget_us: u64,
    pub rcu_books_cap: usize,
}

impl Default for ClusterRuntimeConfig {
    fn default() -> Self {
        Self {
            node_role: crate::types::NodeRole::AllInOne,
            worker_shards: 4,
            wal_queue_capacity: 8192,
            wal_batch_size: 64,
            wal_flush_interval_ms: 40,
            strategy_sla_budget_us: 8000,
            rcu_books_cap: 48,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub ws_push_interval_ms: u64,
}

fn default_astralx_endpoint() -> ExchangeEndpointConfig {
    ExchangeEndpointConfig {
        enabled: true,
        spot_ws_url: "wss://ws.astralx.com/market/openapi/spot/websocket".to_string(),
        perp_ws_url: "wss://ws.astralx.com/market/openapi/future/websocket".to_string(),
        spot_rest_url: "https://www.astralx.com".to_string(),
        perp_rest_url: "https://www.astralx.com".to_string(),
        maker_fee_bps: dec!(8.0),
        taker_fee_bps: dec!(10.0),
        perp_taker_fee_bps: dec!(5.0),
    }
}

fn default_hotcoin_endpoint() -> ExchangeEndpointConfig {
    ExchangeEndpointConfig {
        enabled: true,
        spot_ws_url: "wss://wss.hotcoinfin.com/trade/multiple".to_string(),
        perp_ws_url: "wss://wss-ct.hotcoin.fit".to_string(),
        spot_rest_url: "https://api.hotcoinfin.com".to_string(),
        perp_rest_url: "https://api-ct.hotcoin.fit".to_string(),
        maker_fee_bps: dec!(10.0),
        taker_fee_bps: dec!(20.0),
        perp_taker_fee_bps: dec!(6.0),
    }
}

fn default_hyperliquid_endpoint() -> ExchangeEndpointConfig {
    ExchangeEndpointConfig {
        enabled: true,
        spot_ws_url: "wss://api.hyperliquid.xyz/ws".to_string(),
        perp_ws_url: "wss://api.hyperliquid.xyz/ws".to_string(),
        spot_rest_url: "https://api.hyperliquid.xyz".to_string(),
        perp_rest_url: "https://api.hyperliquid.xyz".to_string(),
        maker_fee_bps: dec!(1.5),
        taker_fee_bps: dec!(7.0),
        perp_taker_fee_bps: dec!(4.5),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangesConfig {
    pub binance: ExchangeEndpointConfig,
    pub okx: ExchangeEndpointConfig,
    pub bybit: ExchangeEndpointConfig,
    #[serde(default = "default_astralx_endpoint")]
    pub astralx: ExchangeEndpointConfig,
    #[serde(default = "default_hotcoin_endpoint")]
    pub hotcoin: ExchangeEndpointConfig,
    #[serde(default = "default_hyperliquid_endpoint")]
    pub hyperliquid: ExchangeEndpointConfig,
}

impl ExchangesConfig {
    pub fn get(&self, exchange: ExchangeId) -> &ExchangeEndpointConfig {
        match exchange {
            ExchangeId::Binance => &self.binance,
            ExchangeId::Okx => &self.okx,
            ExchangeId::Bybit => &self.bybit,
            ExchangeId::Astralx => &self.astralx,
            ExchangeId::Hotcoin => &self.hotcoin,
            ExchangeId::Hyperliquid => &self.hyperliquid,
        }
    }

    pub fn enabled_exchanges(&self) -> Vec<ExchangeId> {
        let mut out = Vec::with_capacity(6);
        if self.binance.enabled {
            out.push(ExchangeId::Binance);
        }
        if self.okx.enabled {
            out.push(ExchangeId::Okx);
        }
        if self.bybit.enabled {
            out.push(ExchangeId::Bybit);
        }
        if self.astralx.enabled {
            out.push(ExchangeId::Astralx);
        }
        if self.hotcoin.enabled {
            out.push(ExchangeId::Hotcoin);
        }
        if self.hyperliquid.enabled {
            out.push(ExchangeId::Hyperliquid);
        }
        out
    }

    pub fn taker_fee_rate(&self, exchange: ExchangeId, instrument: InstrumentType) -> Decimal {
        let cfg = self.get(exchange);
        let bps = match instrument {
            InstrumentType::Spot => cfg.taker_fee_bps,
            InstrumentType::Perp => cfg.perp_taker_fee_bps,
        };
        bps / dec!(10000)
    }

    /// 计算指定交易所与品种的被动做市（Post-Only Maker）手续费率（小数）。
    pub fn maker_fee_rate(&self, exchange: ExchangeId, instrument: InstrumentType) -> Decimal {
        let cfg = self.get(exchange);
        let bps = match instrument {
            InstrumentType::Spot => cfg.maker_fee_bps,
            InstrumentType::Perp => cfg.maker_fee_bps.min(dec!(2.0)),
        };
        bps / dec!(10000)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeEndpointConfig {
    pub enabled: bool,
    pub spot_ws_url: String,
    pub perp_ws_url: String,
    pub spot_rest_url: String,
    pub perp_rest_url: String,
    pub maker_fee_bps: Decimal,
    pub taker_fee_bps: Decimal,
    pub perp_taker_fee_bps: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategiesConfig {
    pub spatial: SpatialStrategyConfig,
    pub funding: FundingStrategyConfig,
    pub triangular: TriangularStrategyConfig,
    #[serde(default)]
    pub dislocation: DislocationStrategyConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DislocationStrategyConfig {
    pub enabled: bool,
    /// Max allowed divergence (bps) between the two healthy anchor exchanges (e.g. Binance & OKX)
    pub max_anchor_divergence_bps: Decimal,
    /// Minimum flash-wick / stale-quote divergence (bps) from dual-anchor consensus to trigger sniping
    pub min_dislocation_bps: Decimal,
    /// Maximum rational dislocation ceiling (bps); larger drops are blocked as likely token exploits / insolvencies
    pub max_dislocation_bps: Decimal,
    /// Isolated per-order capital cap (USD) when sniping illiquid/lagging venues
    pub target_notional_usd: Decimal,
    /// Immediately lock directional Beta with 1x Perp hedge on primary anchor venue
    pub hedge_with_anchor_perp: bool,
    pub symbols: Vec<String>,
}

impl Default for DislocationStrategyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_anchor_divergence_bps: dec!(25.0),
            min_dislocation_bps: dec!(160.0),
            max_dislocation_bps: dec!(1200.0),
            target_notional_usd: dec!(800.0),
            hedge_with_anchor_perp: true,
            symbols: vec![
                "BTC/USDT".to_string(),
                "ETH/USDT".to_string(),
                "SOL/USDT".to_string(),
                "ARB/USDT".to_string(),
            ],
        }
    }
}

fn default_depth_ratio() -> Decimal {
    dec!(1.5)
}
fn default_skew_bias() -> Decimal {
    dec!(1.8)
}
fn default_auto_exit_apr() -> Decimal {
    dec!(5.0)
}
fn default_max_open_pos() -> usize {
    6
}
fn default_daily_dd() -> Decimal {
    dec!(500)
}
fn default_max_skew_pct() -> Decimal {
    dec!(78.0)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpatialStrategyConfig {
    pub enabled: bool,
    pub min_net_spread_bps: Decimal,
    pub target_notional_usd: Decimal,
    pub slippage_buffer_bps: Decimal,
    #[serde(default = "default_depth_ratio")]
    pub min_depth_coverage_ratio: Decimal,
    #[serde(default = "default_skew_bias")]
    pub inventory_skew_bias_bps: Decimal,
    pub symbols: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingStrategyConfig {
    pub enabled: bool,
    pub min_funding_rate_bps: Decimal,
    pub min_annualized_yield_pct: Decimal,
    #[serde(default = "default_auto_exit_apr")]
    pub auto_exit_annualized_yield_pct: Decimal,
    pub max_adverse_basis_bps: Decimal,
    pub target_notional_usd: Decimal,
    #[serde(default = "default_max_open_pos")]
    pub max_open_positions: usize,
    pub symbols: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriangularStrategyConfig {
    pub enabled: bool,
    pub min_net_profit_bps: Decimal,
    pub target_notional_usd: Decimal,
    pub cycles: Vec<TriangularCycleConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriangularCycleConfig {
    pub name: String,
    pub quote_asset: String,
    pub intermediate_a: String,
    pub intermediate_b: String,
    pub leg1_symbol: String,
    pub leg2_symbol: String,
    pub leg3_symbol: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskConfig {
    pub max_order_notional_usd: Decimal,
    pub max_total_exposure_usd: Decimal,
    #[serde(default = "default_daily_dd")]
    pub max_daily_drawdown_usd: Decimal,
    #[serde(default = "default_max_skew_pct")]
    pub max_inventory_skew_pct: Decimal,
    pub max_book_staleness_ms: i64,
    pub max_consecutive_failures: u32,
    pub cooldown_ms_per_route: i64,
    pub simulated_leg_failure_rate: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertsConfig {
    pub enabled: bool,
    pub feishu_webhook_url: String,
    pub slack_webhook_url: String,
    pub telegram_bot_token: String,
    pub telegram_chat_id: String,
    pub notify_on_rollback: bool,
    pub notify_on_circuit_breaker: bool,
    pub notify_on_skew: bool,
}

impl Default for AlertsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            feishu_webhook_url: String::new(),
            slack_webhook_url: String::new(),
            telegram_bot_token: String::new(),
            telegram_chat_id: String::new(),
            notify_on_rollback: true,
            notify_on_circuit_breaker: true,
            notify_on_skew: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaperConfig {
    pub initial_usdt: Decimal,
    pub initial_btc: Decimal,
    pub initial_eth: Decimal,
    pub initial_sol: Decimal,
}

impl PaperConfig {
    /// 返回全零初始模拟盘资金配置，确保生产节点未分配实盘额度前不持有任何虚拟资金。
    pub fn zero() -> Self {
        Self {
            initial_usdt: Decimal::ZERO,
            initial_btc: Decimal::ZERO,
            initial_eth: Decimal::ZERO,
            initial_sol: Decimal::ZERO,
        }
    }

    /// 返回离线单元测试专用的沙盒模拟资金配置。
    pub fn sandbox_default() -> Self {
        Self {
            initial_usdt: dec!(50000),
            initial_btc: dec!(0.50),
            initial_eth: dec!(8.0),
            initial_sol: dec!(120.0),
        }
    }

    pub fn initial_balances(&self) -> HashMap<String, Decimal> {
        let mut map = HashMap::new();
        map.insert("USDT".to_string(), self.initial_usdt);
        map.insert("BTC".to_string(), self.initial_btc);
        map.insert("ETH".to_string(), self.initial_eth);
        map.insert("SOL".to_string(), self.initial_sol);
        map
    }
}

impl Default for SystemConfig {
    fn default() -> Self {
        toml::from_str(include_str!("../config/worker.default.toml"))
            .expect("embedded config/worker.default.toml must be valid")
    }
}

impl SystemConfig {
    /// 构建离线单元测试专用的沙盒配置实例。
    pub fn paper_sandbox_default() -> Self {
        Self {
            feed_mode: FeedMode::HybridAuto,
            paper: PaperConfig::sandbox_default(),
            ..Self::default()
        }
    }

    pub fn load(config_path: Option<&Path>) -> Result<Self> {
        let _ = dotenvy::dotenv();

        let mut cfg = if let Some(path) = config_path {
            if path.exists() {
                let raw = fs::read_to_string(path)
                    .with_context(|| format!("failed to read config file {}", path.display()))?;
                toml::from_str(&raw)
                    .with_context(|| format!("failed to parse TOML in {}", path.display()))?
            } else {
                Self::default()
            }
        } else {
            let default_path = Path::new("config/worker.default.toml");
            if default_path.exists() {
                let raw = fs::read_to_string(default_path)?;
                toml::from_str(&raw)?
            } else {
                Self::default()
            }
        };

        if let Ok(mode) = env::var("ARB_EXECUTION_MODE") {
            match mode.to_lowercase().as_str() {
                "paper" => cfg.execution_mode = ExecutionMode::Paper,
                "live" => cfg.execution_mode = ExecutionMode::Live,
                _ => {}
            }
        }

        if let Ok(feed) = env::var("ARB_FEED_MODE") {
            match feed.to_lowercase().as_str() {
                "simulated" | "sim" => cfg.feed_mode = FeedMode::Simulated,
                "hybrid_auto" | "hybrid" | "auto" => cfg.feed_mode = FeedMode::HybridAuto,
                "live" => cfg.feed_mode = FeedMode::Live,
                _ => {}
            }
        }

        if let Ok(host) = env::var("ARB_SERVER_HOST") {
            if !host.trim().is_empty() {
                cfg.server.host = host;
            }
        }

        if let Ok(port_str) = env::var("ARB_SERVER_PORT") {
            if let Ok(port) = port_str.parse::<u16>() {
                cfg.server.port = port;
            }
        }

        if let Ok(clean_prod) = env::var("ARB_CLEAN_PRODUCTION") {
            if matches!(
                clean_prod.trim().to_lowercase().as_str(),
                "true" | "1" | "yes"
            ) {
                cfg.feed_mode = FeedMode::Live;
                cfg.paper = PaperConfig::zero();
            }
        }

        Ok(cfg)
    }
}
