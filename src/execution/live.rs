use std::collections::{BTreeMap, HashMap};
use std::env;
use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine;
use chrono::{SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;

use crate::config::FeedMode;
use crate::execution::hyperliquid_signer::{
    format_hl_wire_decimal, normalize_eth_address, HyperliquidEip712Signer, HyperliquidOrderWire,
};
use crate::execution::portfolio::AccountPortfolio;
use crate::execution::ws_trade::WsTradeMultiplexer;
use crate::execution::ExchangeExecutor;
use crate::market::okx::okx_swap_contract_multiplier;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{
    split_symbol, to_exchange_symbol, ExchangeId, InstrumentType, LegExecutionResult,
    MakerOrderProgress, OrderRequest, OrderType, Side,
};
use dashmap::DashMap;
use tokio::sync::watch;
use tokio::task::JoinHandle;

const HTTP_ORDER_TIMEOUT_MS: u64 = 3_500;
const HTTP_POOL_IDLE_SECS: u64 = 90;
const HTTP_TCP_KEEPALIVE_SECS: u64 = 15;
const HTTP_PREWARM_INTERVAL_SECS: u64 = 20;

type HmacSha256 = Hmac<Sha256>;

/// Computes Binance HMAC-SHA256 hex signature over a query string.
pub fn sign_binance_query(secret: &str, query: &str) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(query.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Computes OKX V5 Base64 HMAC-SHA256 signature over `timestamp + method + request_path + body`.
pub fn sign_okx_request(
    secret: &str,
    iso_timestamp: &str,
    method: &str,
    request_path: &str,
    body: &str,
) -> String {
    let prehash = format!(
        "{}{}{}{}",
        iso_timestamp,
        method.to_uppercase(),
        request_path,
        body
    );
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(prehash.as_bytes());
    BASE64_STD.encode(mac.finalize().into_bytes())
}

/// Computes Bybit V5 Hex HMAC-SHA256 signature over `timestamp + api_key + recv_window + payload`.
pub fn sign_bybit_v5_request(
    secret: &str,
    timestamp_ms: i64,
    api_key: &str,
    recv_window: u64,
    payload: &str,
) -> String {
    let prehash = format!("{}{}{}{}", timestamp_ms, api_key, recv_window, payload);
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(prehash.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Computes AstralX OpenAPI V10 lowercase-hex HMAC-SHA256 signature over ASCII-lexicographically
/// sorted non-empty query parameters (including `timestamp`, excluding `signature`).
pub fn sign_astralx_query(params: &BTreeMap<String, String>, secret: &str) -> (String, String) {
    let query = params
        .iter()
        .filter(|(k, v)| k.as_str() != "signature" && !v.trim().is_empty())
        .map(|(k, v)| format!("{}={}", k, v.trim()))
        .collect::<Vec<_>>()
        .join("&");
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(query.as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    (query, sig)
}

/// Computes AstralX OpenAPI V10 Private User WebSocket handshake signature over
/// `"{timestamp}\n{nonce}\n{api_key}\n{path}"` (lowercase hex HMAC-SHA256).
pub fn sign_astralx_user_ws_handshake(
    secret: &str,
    timestamp_ms: i64,
    nonce: &str,
    api_key: &str,
    path: &str,
) -> String {
    let payload = format!("{}\n{}\n{}\n{}", timestamp_ms, nonce, api_key, path);
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(payload.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

fn astralx_perp_contract_multiplier(symbol: &str) -> Decimal {
    match split_symbol(symbol).map(|(b, _)| b).unwrap_or(symbol) {
        "BTC" => dec!(0.001),
        "ETH" | "BNB" => dec!(0.01),
        "SOL" => dec!(1),
        "ARB" => dec!(10),
        "XRP" => dec!(100),
        "DOGE" => dec!(1000),
        _ => dec!(1),
    }
}

/// 按 Hotcoin SignatureVersion 2 规范执行 RFC 3986 UTF-8 URL 编码（保留 `- _ . ~`，十六进制字母强制大写如 `%3A`）。
pub fn hotcoin_percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 8);
    for &b in input.as_bytes() {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
        if unreserved {
            out.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{:02X}", b);
        }
    }
    out
}

/// 计算 Hotcoin 官方 SignatureVersion 2 (`HmacSHA256` + `Base64`) 签名。
pub fn sign_hotcoin_v2(
    method: &str,
    host: &str,
    path: &str,
    params: &BTreeMap<String, String>,
    secret: &str,
) -> (String, String) {
    let canonical_query = params
        .iter()
        .filter(|(k, _)| k.as_str() != "Signature")
        .map(|(k, v)| {
            format!(
                "{}={}",
                hotcoin_percent_encode(k),
                hotcoin_percent_encode(v)
            )
        })
        .collect::<Vec<_>>()
        .join("&");
    let pre_sign = format!(
        "{}\n{}\n{}\n{}",
        method.trim().to_uppercase(),
        host.trim().to_lowercase(),
        path.trim(),
        canonical_query
    );
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key size");
    mac.update(pre_sign.as_bytes());
    let sig_b64 = BASE64_STD.encode(mac.finalize().into_bytes());
    (canonical_query, sig_b64)
}

fn extract_host_from_base_url(base_url: &str, fallback_host: &str) -> String {
    url::Url::parse(base_url)
        .ok()
        .and_then(|u| match (u.host_str(), u.port()) {
            (Some(h), Some(p)) => Some(format!("{}:{}", h.to_lowercase(), p)),
            (Some(h), None) => Some(h.to_lowercase()),
            _ => None,
        })
        .unwrap_or_else(|| fallback_host.to_string())
}

fn mask_secret(opt: &Option<String>) -> String {
    let Some(s) = opt else {
        return String::new();
    };
    let chars: Vec<char> = s.chars().collect();
    if chars.len() <= 6 {
        "******".to_string()
    } else {
        let prefix: String = chars[..3].iter().collect();
        let suffix: String = chars[chars.len() - 3..].iter().collect();
        format!("{}****{}", prefix, suffix)
    }
}

#[derive(Clone, Default)]
pub struct ExchangeCredentials {
    pub binance_key: Option<String>,
    pub binance_secret: Option<String>,
    pub okx_key: Option<String>,
    pub okx_secret: Option<String>,
    pub okx_passphrase: Option<String>,
    pub bybit_key: Option<String>,
    pub bybit_secret: Option<String>,
    pub astralx_key: Option<String>,
    pub astralx_secret: Option<String>,
    pub hotcoin_key: Option<String>,
    pub hotcoin_secret: Option<String>,
    pub hyperliquid_key: Option<String>,
    pub hyperliquid_secret: Option<String>,
}

impl ExchangeCredentials {
    pub fn from_env() -> Self {
        let non_empty = |k: &str| {
            env::var(k)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        Self {
            binance_key: non_empty("BINANCE_API_KEY"),
            binance_secret: non_empty("BINANCE_API_SECRET"),
            okx_key: non_empty("OKX_API_KEY"),
            okx_secret: non_empty("OKX_API_SECRET"),
            okx_passphrase: non_empty("OKX_PASSPHRASE"),
            bybit_key: non_empty("BYBIT_API_KEY"),
            bybit_secret: non_empty("BYBIT_API_SECRET"),
            astralx_key: non_empty("ASTRALX_API_KEY"),
            astralx_secret: non_empty("ASTRALX_API_SECRET"),
            hotcoin_key: non_empty("HOTCOIN_API_KEY"),
            hotcoin_secret: non_empty("HOTCOIN_API_SECRET"),
            hyperliquid_key: non_empty("HYPERLIQUID_WALLET_ADDRESS"),
            hyperliquid_secret: non_empty("HYPERLIQUID_PRIVATE_KEY"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CredentialsStatusSnapshot {
    pub binance_configured: bool,
    pub binance_key_masked: String,
    pub okx_configured: bool,
    pub okx_key_masked: String,
    pub bybit_configured: bool,
    pub bybit_key_masked: String,
    #[serde(default)]
    pub astralx_configured: bool,
    #[serde(default)]
    pub astralx_key_masked: String,
    #[serde(default)]
    pub hotcoin_configured: bool,
    #[serde(default)]
    pub hotcoin_key_masked: String,
    #[serde(default)]
    pub hyperliquid_configured: bool,
    #[serde(default)]
    pub hyperliquid_key_masked: String,
    pub any_live_ready: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct UpdateCredentialsPayload {
    pub binance_key: Option<String>,
    pub binance_secret: Option<String>,
    pub okx_key: Option<String>,
    pub okx_secret: Option<String>,
    pub okx_passphrase: Option<String>,
    pub bybit_key: Option<String>,
    pub bybit_secret: Option<String>,
    #[serde(default)]
    pub astralx_key: Option<String>,
    #[serde(default)]
    pub astralx_secret: Option<String>,
    #[serde(default)]
    pub hotcoin_key: Option<String>,
    #[serde(default)]
    pub hotcoin_secret: Option<String>,
    #[serde(default)]
    pub hyperliquid_key: Option<String>,
    #[serde(default)]
    pub hyperliquid_secret: Option<String>,
    #[serde(default)]
    pub clear_exchange: Option<ExchangeId>,
}

/// 控制面下发的单个实盘子账户独立签名凭据。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubAccountCredential {
    pub account_id: String,
    pub exchange: ExchangeId,
    #[serde(default)]
    pub is_testnet: bool,
    pub api_key: String,
    pub api_secret: String,
    #[serde(default)]
    pub passphrase: String,
    #[serde(default)]
    pub clock_offset_ms: i64,
}

tokio::task_local! {
    static SCOPED_LEASE_ACCOUNTS: HashMap<ExchangeId, String>;
}

#[derive(Clone)]
pub struct CredentialVault {
    inner: Arc<RwLock<ExchangeCredentials>>,
    sub_accounts: Arc<RwLock<HashMap<String, SubAccountCredential>>>,
}

impl Default for CredentialVault {
    fn default() -> Self {
        Self::from_env()
    }
}

impl CredentialVault {
    pub fn from_env() -> Self {
        Self {
            inner: Arc::new(RwLock::new(ExchangeCredentials::from_env())),
            sub_accounts: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// 同步控制面分配给当前工作节点的子账户凭据字典。
    pub fn sync_sub_accounts(&self, accounts: HashMap<String, SubAccountCredential>) {
        *self.sub_accounts.write() = accounts;
    }

    /// 在指定异步执行上下文中绑定当前策略租约抢占到的交易所子账户映射。
    pub async fn with_scoped_accounts<F, T>(
        &self,
        scoped: HashMap<ExchangeId, String>,
        fut: F,
    ) -> T
    where
        F: Future<Output = T>,
    {
        if scoped.is_empty() {
            fut.await
        } else {
            SCOPED_LEASE_ACCOUNTS.scope(scoped, fut).await
        }
    }

    /// 判断当前异步任务在指定交易所上是否切换到了不同于默认主凭据的独立子账户（若是则走独立签名 REST 通道）。
    pub fn has_scoped_subaccount_override(&self, ex: ExchangeId) -> bool {
        SCOPED_LEASE_ACCOUNTS
            .try_with(|map| {
                let Some(acc_id) = map.get(&ex) else {
                    return false;
                };
                let subs = self.sub_accounts.read();
                let Some(sub) = subs.get(acc_id) else {
                    return false;
                };
                let base = self.inner.read();
                let primary_key = match ex {
                    ExchangeId::Binance => base.binance_key.as_deref(),
                    ExchangeId::Okx => base.okx_key.as_deref(),
                    ExchangeId::Bybit => base.bybit_key.as_deref(),
                    ExchangeId::Astralx => base.astralx_key.as_deref(),
                    ExchangeId::Hotcoin => base.hotcoin_key.as_deref(),
                    ExchangeId::Hyperliquid => base.hyperliquid_key.as_deref(),
                };
                primary_key != Some(sub.api_key.as_str())
            })
            .unwrap_or(false)
    }

    pub fn get(&self) -> ExchangeCredentials {
        let mut creds = self.inner.read().clone();
        let _ = SCOPED_LEASE_ACCOUNTS.try_with(|map| {
            let subs = self.sub_accounts.read();
            for (&ex, acc_id) in map {
                let Some(sub) = subs.get(acc_id) else {
                    continue;
                };
                let non_empty = |s: &str| {
                    let t = s.trim();
                    (!t.is_empty()).then(|| t.to_string())
                };
                match ex {
                    ExchangeId::Binance => {
                        if let Some(k) = non_empty(&sub.api_key) {
                            creds.binance_key = Some(k);
                        }
                        if let Some(s) = non_empty(&sub.api_secret) {
                            creds.binance_secret = Some(s);
                        }
                    }
                    ExchangeId::Okx => {
                        if let Some(k) = non_empty(&sub.api_key) {
                            creds.okx_key = Some(k);
                        }
                        if let Some(s) = non_empty(&sub.api_secret) {
                            creds.okx_secret = Some(s);
                        }
                        if let Some(p) = non_empty(&sub.passphrase) {
                            creds.okx_passphrase = Some(p);
                        }
                    }
                    ExchangeId::Bybit => {
                        if let Some(k) = non_empty(&sub.api_key) {
                            creds.bybit_key = Some(k);
                        }
                        if let Some(s) = non_empty(&sub.api_secret) {
                            creds.bybit_secret = Some(s);
                        }
                    }
                    ExchangeId::Astralx => {
                        if let Some(k) = non_empty(&sub.api_key) {
                            creds.astralx_key = Some(k);
                        }
                        if let Some(s) = non_empty(&sub.api_secret) {
                            creds.astralx_secret = Some(s);
                        }
                    }
                    ExchangeId::Hotcoin => {
                        if let Some(k) = non_empty(&sub.api_key) {
                            creds.hotcoin_key = Some(k);
                        }
                        if let Some(s) = non_empty(&sub.api_secret) {
                            creds.hotcoin_secret = Some(s);
                        }
                    }
                    ExchangeId::Hyperliquid => {
                        if let Some(k) = non_empty(&sub.api_key) {
                            creds.hyperliquid_key = Some(k);
                        }
                        if let Some(s) = non_empty(&sub.api_secret) {
                            creds.hyperliquid_secret = Some(s);
                        }
                    }
                }
            }
        });
        creds
    }

    pub fn masked_status(&self) -> CredentialsStatusSnapshot {
        let g = self.inner.read();
        let bin_ok = g.binance_key.is_some() && g.binance_secret.is_some();
        let okx_ok = g.okx_key.is_some() && g.okx_secret.is_some() && g.okx_passphrase.is_some();
        let byb_ok = g.bybit_key.is_some() && g.bybit_secret.is_some();
        let ast_ok = g.astralx_key.is_some();
        let hot_ok = g.hotcoin_key.is_some() && g.hotcoin_secret.is_some();
        let hl_ok = g.hyperliquid_secret.is_some();
        CredentialsStatusSnapshot {
            binance_configured: bin_ok,
            binance_key_masked: mask_secret(&g.binance_key),
            okx_configured: okx_ok,
            okx_key_masked: mask_secret(&g.okx_key),
            bybit_configured: byb_ok,
            bybit_key_masked: mask_secret(&g.bybit_key),
            astralx_configured: ast_ok,
            astralx_key_masked: mask_secret(&g.astralx_key),
            hotcoin_configured: hot_ok,
            hotcoin_key_masked: mask_secret(&g.hotcoin_key),
            hyperliquid_configured: hl_ok,
            hyperliquid_key_masked: mask_secret(&g.hyperliquid_key),
            any_live_ready: bin_ok || okx_ok || byb_ok || ast_ok || hot_ok || hl_ok,
        }
    }

    pub fn update(&self, payload: UpdateCredentialsPayload) {
        let mut g = self.inner.write();
        if let Some(ex) = payload.clear_exchange {
            match ex {
                ExchangeId::Binance => {
                    g.binance_key = None;
                    g.binance_secret = None;
                }
                ExchangeId::Okx => {
                    g.okx_key = None;
                    g.okx_secret = None;
                    g.okx_passphrase = None;
                }
                ExchangeId::Bybit => {
                    g.bybit_key = None;
                    g.bybit_secret = None;
                }
                ExchangeId::Astralx => {
                    g.astralx_key = None;
                    g.astralx_secret = None;
                }
                ExchangeId::Hotcoin => {
                    g.hotcoin_key = None;
                    g.hotcoin_secret = None;
                }
                ExchangeId::Hyperliquid => {
                    g.hyperliquid_key = None;
                    g.hyperliquid_secret = None;
                }
            }
        }
        let clean =
            |opt: Option<String>| opt.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        if let Some(v) = clean(payload.binance_key) {
            g.binance_key = Some(v);
        }
        if let Some(v) = clean(payload.binance_secret) {
            g.binance_secret = Some(v);
        }
        if let Some(v) = clean(payload.okx_key) {
            g.okx_key = Some(v);
        }
        if let Some(v) = clean(payload.okx_secret) {
            g.okx_secret = Some(v);
        }
        if let Some(v) = clean(payload.okx_passphrase) {
            g.okx_passphrase = Some(v);
        }
        if let Some(v) = clean(payload.bybit_key) {
            g.bybit_key = Some(v);
        }
        if let Some(v) = clean(payload.bybit_secret) {
            g.bybit_secret = Some(v);
        }
        if let Some(v) = clean(payload.astralx_key) {
            g.astralx_key = Some(v);
        }
        if let Some(v) = clean(payload.astralx_secret) {
            g.astralx_secret = Some(v);
        }
        if let Some(v) = clean(payload.hotcoin_key) {
            g.hotcoin_key = Some(v);
        }
        if let Some(v) = clean(payload.hotcoin_secret) {
            g.hotcoin_secret = Some(v);
        }
        if let Some(v) = clean(payload.hyperliquid_key) {
            g.hyperliquid_key = Some(v);
        }
        if let Some(v) = clean(payload.hyperliquid_secret) {
            g.hyperliquid_secret = Some(v);
        }
    }
}

/// 实盘多交易所执行引擎：优先路由至常驻鉴权 WebSocket 交易专线，并配备 `TCP_NODELAY` 常驻预热 HTTP 连接池。
#[derive(Clone)]
pub struct LiveRestExecutor {
    client: Client,
    config_mgr: ConfigManager,
    vault: CredentialVault,
    store: MarketStore,
    portfolio: AccountPortfolio,
    ws_trade: WsTradeMultiplexer,
    settled_maker_fills: Arc<DashMap<String, Decimal>>,
}

impl LiveRestExecutor {
    pub fn new(
        config_mgr: ConfigManager,
        vault: CredentialVault,
        store: MarketStore,
        portfolio: AccountPortfolio,
    ) -> Self {
        let client = Client::builder()
            .tcp_nodelay(true)
            .tcp_keepalive(Duration::from_secs(HTTP_TCP_KEEPALIVE_SECS))
            .timeout(Duration::from_millis(HTTP_ORDER_TIMEOUT_MS))
            .pool_idle_timeout(Duration::from_secs(HTTP_POOL_IDLE_SECS))
            .pool_max_idle_per_host(8)
            .build()
            .expect("failed to build reqwest client");
        let ws_trade = WsTradeMultiplexer::new(config_mgr.clone(), vault.clone());
        Self {
            client,
            config_mgr,
            vault,
            store,
            portfolio,
            ws_trade,
            settled_maker_fills: Arc::new(DashMap::new()),
        }
    }

    /// 暴露私有 WebSocket 成交通知唤醒句柄，供协调器在被动挂单驻留期间零轮询响应成交。
    pub fn ws_fill_notifier(&self) -> Arc<tokio::sync::Notify> {
        self.ws_trade.fill_notifier()
    }

    /// 收集当前已启用交易所的轻量心跳探针 URL，用于定期预热保持 TLS 连接池处于热就绪态。
    pub fn active_prewarm_urls(&self) -> Vec<String> {
        let cfg = self.config_mgr.get();
        if cfg.feed_mode == FeedMode::Simulated {
            return Vec::new();
        }
        let ex = &cfg.exchanges;
        let mut urls = Vec::with_capacity(7);
        if ex.binance.enabled {
            urls.push(format!(
                "{}/api/v3/ping",
                ex.binance.spot_rest_url.trim_end_matches('/')
            ));
            urls.push(format!(
                "{}/fapi/v1/ping",
                ex.binance.perp_rest_url.trim_end_matches('/')
            ));
        }
        if ex.okx.enabled {
            urls.push(format!(
                "{}/api/v5/public/time",
                ex.okx.spot_rest_url.trim_end_matches('/')
            ));
        }
        if ex.bybit.enabled {
            urls.push(format!(
                "{}/v5/market/time",
                ex.bybit.spot_rest_url.trim_end_matches('/')
            ));
        }
        if ex.astralx.enabled {
            urls.push(format!(
                "{}/openapi/v1/ping",
                ex.astralx.spot_rest_url.trim_end_matches('/')
            ));
        }
        if ex.hotcoin.enabled {
            urls.push(format!(
                "{}/v1/common/timestamp",
                ex.hotcoin.spot_rest_url.trim_end_matches('/')
            ));
            urls.push(format!(
                "{}/api/v1/perpetual/public/time",
                ex.hotcoin.perp_rest_url.trim_end_matches('/')
            ));
        }
        urls
    }

    /// 启动后台 `20s` TLS 连接池保活预热器与三大所常驻鉴权 WebSocket 交易专线，彻底消除首单冷启动握手延迟。
    pub fn spawn_low_latency_daemons(
        &self,
        shutdown: watch::Receiver<bool>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = self.ws_trade.spawn_sessions(shutdown.clone());
        let exec = self.clone();
        let mut sd = shutdown;
        handles.push(tokio::spawn(async move {
            exec.warm_http_pool_once().await;
            let mut ticker = tokio::time::interval(Duration::from_secs(HTTP_PREWARM_INTERVAL_SECS));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = sd.changed() => break,
                    _ = ticker.tick() => {
                        exec.warm_http_pool_once().await;
                    }
                }
            }
        }));
        handles
    }

    async fn warm_http_pool_once(&self) {
        let urls = self.active_prewarm_urls();
        let mut probes = Vec::with_capacity(urls.len());
        for url in urls {
            let client = self.client.clone();
            probes.push(tokio::spawn(async move {
                if let Ok(resp) = client.get(&url).send().await {
                    // 必须读取完响应体 EOF，hyper/reqwest 才会将底层 TLS 连接归还至空闲复用池
                    let _ = resp.bytes().await;
                }
            }));
        }
        for p in probes {
            let _ = p.await;
        }
    }

    async fn place_binance(&self, raw_req: &OrderRequest) -> Result<(String, Decimal, Decimal)> {
        let req = self.quantize_binance_order_request(raw_req).await?;
        if !self
            .vault
            .has_scoped_subaccount_override(ExchangeId::Binance)
        {
            if let Some(ws_res) = self.ws_trade.try_place_order(&req).await {
                return ws_res;
            }
        }
        let creds = self.vault.get();
        let api_key = creds
            .binance_key
            .as_deref()
            .context("missing BINANCE_API_KEY")?;
        let secret = creds
            .binance_secret
            .as_deref()
            .context("missing BINANCE_API_SECRET")?;

        let sys_cfg = self.config_mgr.get();
        let cfg = &sys_cfg.exchanges.binance;
        let (base_url, path) = match req.instrument {
            InstrumentType::Spot => (&cfg.spot_rest_url, "/api/v3/order"),
            InstrumentType::Perp => (&cfg.perp_rest_url, "/fapi/v1/order"),
        };

        let symbol = to_exchange_symbol(ExchangeId::Binance, &req.symbol, req.instrument);
        let ts = Utc::now().timestamp_millis();
        let reduce_clause = if req.instrument == InstrumentType::Perp && req.is_rollback {
            "&reduceOnly=true"
        } else {
            ""
        };
        let query = match (
            req.order_type,
            req.limit_price.filter(|p| *p > Decimal::ZERO),
        ) {
            (OrderType::PostOnly, Some(px)) if req.instrument == InstrumentType::Spot => format!(
                "symbol={}&side={}&type=LIMIT_MAKER&quantity={}&price={}&newClientOrderId={}&recvWindow=5000&timestamp={}",
                symbol,
                req.side.as_upper(),
                req.quantity.normalize(),
                px.normalize(),
                req.client_order_id,
                ts
            ),
            (OrderType::PostOnly, Some(px)) => format!(
                "symbol={}&side={}&type=LIMIT&timeInForce=GTX&quantity={}&price={}{}&newClientOrderId={}&recvWindow=5000&timestamp={}",
                symbol,
                req.side.as_upper(),
                req.quantity.normalize(),
                px.normalize(),
                reduce_clause,
                req.client_order_id,
                ts
            ),
            (OrderType::IocLimit, Some(px)) => format!(
                "symbol={}&side={}&type=LIMIT&timeInForce=IOC&quantity={}&price={}{}&newClientOrderId={}&newOrderRespType=RESULT&recvWindow=5000&timestamp={}",
                symbol,
                req.side.as_upper(),
                req.quantity.normalize(),
                px.normalize(),
                reduce_clause,
                req.client_order_id,
                ts
            ),
            _ => format!(
                "symbol={}&side={}&type=MARKET&quantity={}{}&newClientOrderId={}&newOrderRespType=RESULT&recvWindow=5000&timestamp={}",
                symbol,
                req.side.as_upper(),
                req.quantity.normalize(),
                reduce_clause,
                req.client_order_id,
                ts
            ),
        };
        let sig = sign_binance_query(secret, &query);
        let url = format!("{}{}?{}&signature={}", base_url, path, query, sig);

        let resp: Value = self
            .client
            .post(&url)
            .header("X-MBX-APIKEY", api_key)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;

        let order_id = resp["orderId"]
            .as_i64()
            .map(|id| id.to_string())
            .unwrap_or_else(|| "binance-live".to_string());
        let parsed_exec = resp
            .get("executedQty")
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok());
        let executed_qty = match parsed_exec {
            Some(q) => q,
            None if req.order_type == OrderType::PostOnly => Decimal::ZERO,
            None => req.quantity,
        };
        if req.order_type != OrderType::PostOnly && executed_qty <= Decimal::ZERO {
            anyhow::bail!("Binance Taker order returned zero fill: {}", resp);
        }
        let quote_qty = resp["cummulativeQuoteQty"]
            .as_str()
            .or_else(|| resp["cumQuote"].as_str())
            .and_then(|s| Decimal::from_str(s).ok())
            .unwrap_or(Decimal::ZERO);
        let avg_price = if executed_qty > Decimal::ZERO && quote_qty > Decimal::ZERO {
            quote_qty / executed_qty
        } else {
            resp["avgPrice"]
                .as_str()
                .and_then(|s| Decimal::from_str(s).ok())
                .filter(|p| *p > Decimal::ZERO)
                .unwrap_or_else(|| req.limit_price.unwrap_or(Decimal::ZERO))
        };

        Ok((order_id, executed_qty, avg_price))
    }

    async fn place_okx(&self, req: &OrderRequest) -> Result<(String, Decimal, Decimal)> {
        if !self.vault.has_scoped_subaccount_override(ExchangeId::Okx) {
            if let Some(ws_res) = self.ws_trade.try_place_order(req).await {
                return ws_res;
            }
        }
        let creds = self.vault.get();
        let api_key = creds.okx_key.as_deref().context("missing OKX_API_KEY")?;
        let secret = creds
            .okx_secret
            .as_deref()
            .context("missing OKX_API_SECRET")?;
        let passphrase = creds
            .okx_passphrase
            .as_deref()
            .context("missing OKX_PASSPHRASE")?;

        let sys_cfg = self.config_mgr.get();
        let inst_id = to_exchange_symbol(ExchangeId::Okx, &req.symbol, req.instrument);
        let (td_mode, sz_str) = match req.instrument {
            InstrumentType::Spot => ("cash", req.quantity.normalize().to_string()),
            InstrumentType::Perp => {
                let mult = okx_swap_contract_multiplier(&req.symbol);
                let contracts = (req.quantity / mult).floor().max(dec!(1));
                ("cross", contracts.normalize().to_string())
            }
        };
        let side = match req.side {
            Side::Buy => "buy",
            Side::Sell => "sell",
        };

        let mut body_json = json!({
            "instId": inst_id,
            "tdMode": td_mode,
            "clOrdId": req.client_order_id.replace('-', ""),
            "side": side,
            "sz": sz_str,
        });
        if req.instrument == InstrumentType::Perp && req.is_rollback {
            body_json["reduceOnly"] = json!(true);
        }
        match (
            req.order_type,
            req.limit_price.filter(|p| *p > Decimal::ZERO),
        ) {
            (OrderType::PostOnly, Some(px)) => {
                body_json["ordType"] = json!("post_only");
                body_json["px"] = json!(px.normalize().to_string());
            }
            (OrderType::IocLimit, Some(px)) => {
                body_json["ordType"] = json!("ioc");
                body_json["px"] = json!(px.normalize().to_string());
            }
            _ => {
                body_json["ordType"] = json!("market");
                if req.instrument == InstrumentType::Spot {
                    body_json["tgtCcy"] = json!("base_ccy");
                }
            }
        }
        let body_str = body_json.to_string();
        let path = "/api/v5/trade/order";
        let iso_ts = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let sig = sign_okx_request(secret, &iso_ts, "POST", path, &body_str);
        let url = format!("{}{}", sys_cfg.exchanges.okx.spot_rest_url, path);

        let resp: Value = self
            .client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("OK-ACCESS-KEY", api_key)
            .header("OK-ACCESS-SIGN", sig)
            .header("OK-ACCESS-TIMESTAMP", &iso_ts)
            .header("OK-ACCESS-PASSPHRASE", passphrase)
            .body(body_str)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;

        if resp["code"].as_str() != Some("0") {
            anyhow::bail!("OKX order rejected: {}", resp);
        }
        let ord_id = resp["data"][0]["ordId"]
            .as_str()
            .unwrap_or("okx-live")
            .to_string();
        let fallback_px = req.limit_price.unwrap_or(Decimal::ZERO);
        let init_qty = if req.order_type == OrderType::PostOnly {
            Decimal::ZERO
        } else {
            req.quantity
        };
        Ok((ord_id, init_qty, fallback_px))
    }

    async fn place_bybit(&self, req: &OrderRequest) -> Result<(String, Decimal, Decimal)> {
        if !self.vault.has_scoped_subaccount_override(ExchangeId::Bybit) {
            if let Some(ws_res) = self.ws_trade.try_place_order(req).await {
                return ws_res;
            }
        }
        let creds = self.vault.get();
        let api_key = creds
            .bybit_key
            .as_deref()
            .context("missing BYBIT_API_KEY")?;
        let secret = creds
            .bybit_secret
            .as_deref()
            .context("missing BYBIT_API_SECRET")?;

        let sys_cfg = self.config_mgr.get();
        let category = match req.instrument {
            InstrumentType::Spot => "spot",
            InstrumentType::Perp => "linear",
        };
        let side = match req.side {
            Side::Buy => "Buy",
            Side::Sell => "Sell",
        };
        let symbol = to_exchange_symbol(ExchangeId::Bybit, &req.symbol, req.instrument);

        let mut payload = json!({
            "category": category,
            "symbol": symbol,
            "side": side,
            "qty": req.quantity.normalize().to_string(),
            "orderLinkId": req.client_order_id,
        });
        if req.instrument == InstrumentType::Perp && req.is_rollback {
            payload["reduceOnly"] = json!(true);
        }
        match (
            req.order_type,
            req.limit_price.filter(|p| *p > Decimal::ZERO),
        ) {
            (OrderType::PostOnly, Some(px)) => {
                payload["orderType"] = json!("Limit");
                payload["timeInForce"] = json!("PostOnly");
                payload["price"] = json!(px.normalize().to_string());
            }
            (OrderType::IocLimit, Some(px)) => {
                payload["orderType"] = json!("Limit");
                payload["timeInForce"] = json!("IOC");
                payload["price"] = json!(px.normalize().to_string());
            }
            _ => {
                payload["orderType"] = json!("Market");
                if req.instrument == InstrumentType::Spot {
                    payload["marketUnit"] = json!("baseCoin");
                }
            }
        }

        let body_str = payload.to_string();
        let ts = Utc::now().timestamp_millis();
        let recv_window = 5000u64;
        let sig = sign_bybit_v5_request(secret, ts, api_key, recv_window, &body_str);
        let url = format!("{}/v5/order/create", sys_cfg.exchanges.bybit.spot_rest_url);

        let resp: Value = self
            .client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("X-BAPI-API-KEY", api_key)
            .header("X-BAPI-SIGN", sig)
            .header("X-BAPI-TIMESTAMP", ts.to_string())
            .header("X-BAPI-RECV-WINDOW", recv_window.to_string())
            .body(body_str)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;

        if resp["retCode"].as_i64() != Some(0) {
            anyhow::bail!("Bybit order rejected: {}", resp);
        }
        let ord_id = resp["result"]["orderId"]
            .as_str()
            .unwrap_or("bybit-live")
            .to_string();
        let fallback_px = req.limit_price.unwrap_or(Decimal::ZERO);
        let init_qty = if req.order_type == OrderType::PostOnly {
            Decimal::ZERO
        } else {
            req.quantity
        };
        Ok((ord_id, init_qty, fallback_px))
    }

    async fn place_astralx(&self, req: &OrderRequest) -> Result<(String, Decimal, Decimal)> {
        let creds = self.vault.get();
        let api_key = creds
            .astralx_key
            .as_deref()
            .context("missing ASTRALX_API_KEY")?;
        let secret = creds
            .astralx_secret
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(api_key);

        let sys_cfg = self.config_mgr.get();
        let cfg = &sys_cfg.exchanges.astralx;
        let symbol = to_exchange_symbol(ExchangeId::Astralx, &req.symbol, req.instrument);
        let ts = Utc::now().timestamp_millis();
        let clean_cid = req.client_order_id.replace('-', "");

        match req.instrument {
            InstrumentType::Spot => {
                let mut params = BTreeMap::new();
                params.insert("symbol".to_string(), symbol);
                params.insert("side".to_string(), req.side.as_upper().to_string());
                params.insert("quantity".to_string(), req.quantity.normalize().to_string());
                params.insert("newClientOrderId".to_string(), clean_cid);
                params.insert("recvWindow".to_string(), "5000".to_string());
                params.insert("timestamp".to_string(), ts.to_string());

                match (
                    req.order_type,
                    req.limit_price.filter(|p| *p > Decimal::ZERO),
                ) {
                    (OrderType::PostOnly, Some(px)) => {
                        params.insert("type".to_string(), "LIMIT".to_string());
                        params.insert("price".to_string(), px.normalize().to_string());
                        params.insert("timeInForce".to_string(), "GTX".to_string());
                    }
                    (OrderType::IocLimit, Some(px)) => {
                        params.insert("type".to_string(), "LIMIT".to_string());
                        params.insert("price".to_string(), px.normalize().to_string());
                        params.insert("timeInForce".to_string(), "IOC".to_string());
                    }
                    _ => {
                        params.insert("type".to_string(), "MARKET".to_string());
                    }
                }

                let (query, sig) = sign_astralx_query(&params, secret);
                let url = format!(
                    "{}/openapi/spot/order/create?{}&signature={}",
                    cfg.spot_rest_url.trim_end_matches('/'),
                    query,
                    sig
                );

                let resp: Value = self
                    .client
                    .post(&url)
                    .header("APIKEY-HEADER", api_key)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;

                if let Some(code_val) = resp.get("code") {
                    let ok = code_val.as_i64() == Some(0) || code_val.as_str() == Some("0");
                    if !ok {
                        anyhow::bail!("AstralX Spot order rejected: {}", resp);
                    }
                }
                let payload = resp.get("data").filter(|d| d.is_object()).unwrap_or(&resp);
                let ord_id = payload
                    .get("orderId")
                    .and_then(|v| {
                        v.as_str()
                            .map(String::from)
                            .or_else(|| v.as_i64().map(|n| n.to_string()))
                    })
                    .ok_or_else(|| {
                        anyhow::anyhow!("AstralX Spot order missing orderId: {}", resp)
                    })?;

                let parsed_exec = payload
                    .get("executedQty")
                    .and_then(Value::as_str)
                    .and_then(|s| Decimal::from_str(s).ok());
                let exec_qty = match parsed_exec {
                    Some(q) => q,
                    None if req.order_type == OrderType::PostOnly => Decimal::ZERO,
                    None => req.quantity,
                };
                let avg_px = payload
                    .get("avgPrice")
                    .or_else(|| payload.get("price"))
                    .and_then(Value::as_str)
                    .and_then(|s| Decimal::from_str(s).ok())
                    .filter(|p| *p > Decimal::ZERO)
                    .or(req.limit_price)
                    .unwrap_or(Decimal::ZERO);

                Ok((ord_id, exec_qty, avg_px))
            }
            InstrumentType::Perp => {
                let mult = astralx_perp_contract_multiplier(&req.symbol);
                let contracts = (req.quantity / mult).floor().max(dec!(1));
                let side = match (req.side, req.is_rollback) {
                    (Side::Buy, false) => "BUY_OPEN",
                    (Side::Sell, false) => "SELL_OPEN",
                    (Side::Buy, true) => "BUY_CLOSE",
                    (Side::Sell, true) => "SELL_CLOSE",
                };

                let tif = if req.order_type == OrderType::PostOnly {
                    "GTX"
                } else {
                    "IOC"
                };
                let mut params = BTreeMap::new();
                params.insert("symbol".to_string(), symbol);
                params.insert("side".to_string(), side.to_string());
                params.insert("orderType".to_string(), "LIMIT".to_string());
                params.insert("quantity".to_string(), contracts.normalize().to_string());
                params.insert("leverage".to_string(), "1".to_string());
                params.insert("timeInForce".to_string(), tif.to_string());
                params.insert("clientOrderId".to_string(), clean_cid);
                params.insert("isCross".to_string(), "true".to_string());
                params.insert("recvWindow".to_string(), "5000".to_string());
                params.insert("timestamp".to_string(), ts.to_string());

                if req.order_type != OrderType::Market {
                    if let Some(px) = req.limit_price.filter(|p| *p > Decimal::ZERO) {
                        params.insert("priceType".to_string(), "INPUT".to_string());
                        params.insert("price".to_string(), px.normalize().to_string());
                    } else {
                        params.insert("priceType".to_string(), "MARKET".to_string());
                        params.insert("price".to_string(), "0".to_string());
                    }
                } else {
                    params.insert("priceType".to_string(), "MARKET".to_string());
                    params.insert("price".to_string(), "0".to_string());
                }

                let (query, sig) = sign_astralx_query(&params, secret);
                let url = format!(
                    "{}/openapi/contract/order?{}&signature={}",
                    cfg.perp_rest_url.trim_end_matches('/'),
                    query,
                    sig
                );

                let resp: Value = self
                    .client
                    .post(&url)
                    .header("APIKEY-HEADER", api_key)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;

                let code_ok = resp
                    .get("code")
                    .map(|c| c.as_i64() == Some(0) || c.as_str() == Some("0"))
                    .unwrap_or(false);
                if !code_ok {
                    anyhow::bail!("AstralX Perp order rejected: {}", resp);
                }

                let data = &resp["data"];
                let ord_id = data
                    .get("orderId")
                    .and_then(|v| {
                        v.as_str()
                            .map(String::from)
                            .or_else(|| v.as_i64().map(|n| n.to_string()))
                    })
                    .unwrap_or_else(|| "astralx-perp-live".to_string());
                let parsed_contracts = data
                    .get("executeQty")
                    .and_then(Value::as_str)
                    .and_then(|s| Decimal::from_str(s).ok());
                let exec_contracts = match parsed_contracts {
                    Some(q) => q,
                    None if req.order_type == OrderType::PostOnly => Decimal::ZERO,
                    None => contracts,
                };
                let filled_base_qty = (exec_contracts * mult).normalize();
                let avg_px = data
                    .get("avgPrice")
                    .or_else(|| data.get("price"))
                    .and_then(Value::as_str)
                    .and_then(|s| Decimal::from_str(s).ok())
                    .filter(|p| *p > Decimal::ZERO)
                    .or(req.limit_price)
                    .unwrap_or(Decimal::ZERO);

                Ok((ord_id, filled_base_qty, avg_px))
            }
        }
    }

    /// 按 Hotcoin 官方 REST V1 现货与永续合约规范执行签名下单。
    async fn place_hotcoin(&self, req: &OrderRequest) -> Result<(String, Decimal, Decimal)> {
        let creds = self.vault.get();
        let api_key = creds
            .hotcoin_key
            .as_deref()
            .context("missing HOTCOIN_API_KEY")?;
        let secret = creds
            .hotcoin_secret
            .as_deref()
            .context("missing HOTCOIN_API_SECRET")?;
        let sys_cfg = self.config_mgr.get();
        let cfg = &sys_cfg.exchanges.hotcoin;
        let ts_iso = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);

        match req.instrument {
            InstrumentType::Spot => {
                self.place_hotcoin_spot(req, cfg.spot_rest_url.as_str(), api_key, secret, &ts_iso)
                    .await
            }
            InstrumentType::Perp => {
                self.place_hotcoin_perp(req, cfg.perp_rest_url.as_str(), api_key, secret, &ts_iso)
                    .await
            }
        }
    }

    async fn place_hotcoin_spot(
        &self,
        req: &OrderRequest,
        base_url: &str,
        api_key: &str,
        secret: &str,
        ts_iso: &str,
    ) -> Result<(String, Decimal, Decimal)> {
        let symbol = to_exchange_symbol(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Spot);
        let trade_px = req
            .limit_price
            .filter(|p| *p > Decimal::ZERO)
            .or_else(|| {
                self.store
                    .get_book(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Spot)
                    .and_then(|b| match req.side {
                        Side::Buy => b.best_ask().map(|l| l.price),
                        Side::Sell => b.best_bid().map(|l| l.price),
                    })
            })
            .unwrap_or(Decimal::ZERO);

        let mut params = BTreeMap::new();
        params.insert("AccessKeyId".to_string(), api_key.to_string());
        params.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        params.insert("SignatureVersion".to_string(), "2".to_string());
        params.insert("Timestamp".to_string(), ts_iso.to_string());
        params.insert("symbol".to_string(), symbol);
        params.insert(
            "type".to_string(),
            match req.side {
                Side::Buy => "buy".to_string(),
                Side::Sell => "sell".to_string(),
            },
        );
        params.insert(
            "tradeAmount".to_string(),
            req.quantity.normalize().to_string(),
        );
        params.insert("tradePrice".to_string(), trade_px.normalize().to_string());
        params.insert(
            "clientOrderId".to_string(),
            req.client_order_id.replace('-', ""),
        );

        let path = "/v1/order/place";
        let host = extract_host_from_base_url(base_url, "api.hotcoinfin.com");
        let (canonical_query, sig_b64) = sign_hotcoin_v2("POST", &host, path, &params, secret);
        let url = format!(
            "{}{}?{}&Signature={}",
            base_url.trim_end_matches('/'),
            path,
            canonical_query,
            hotcoin_percent_encode(&sig_b64)
        );
        let resp: Value = self
            .client
            .post(&url)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let code_ok = resp
            .get("code")
            .is_some_and(|c| c.as_i64() == Some(200) || c.as_str() == Some("200"));
        if !code_ok {
            anyhow::bail!("Hotcoin Spot order rejected: {}", resp);
        }
        let ord_id = extract_hotcoin_order_id(&resp, "ID", "orderId", "hotcoin-spot-live");
        let init_qty = if req.order_type == OrderType::PostOnly {
            Decimal::ZERO
        } else {
            req.quantity
        };
        Ok((ord_id, init_qty, trade_px))
    }

    async fn place_hotcoin_perp(
        &self,
        req: &OrderRequest,
        base_url: &str,
        api_key: &str,
        secret: &str,
        ts_iso: &str,
    ) -> Result<(String, Decimal, Decimal)> {
        let contract_code =
            to_exchange_symbol(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Perp);
        let mult = astralx_perp_contract_multiplier(&req.symbol);
        let contracts = (req.quantity / mult).floor().max(dec!(1));
        let side = match (req.side, req.is_rollback) {
            (Side::Buy, false) => "open_long",
            (Side::Sell, false) => "open_short",
            (Side::Buy, true) => "close_short",
            (Side::Sell, true) => "close_long",
        };
        let (ord_type, px_str, ioc_flag, be_maker_flag) = match (
            req.order_type,
            req.limit_price.filter(|p| *p > Decimal::ZERO),
        ) {
            (OrderType::PostOnly, Some(px)) => ("10", px.normalize().to_string(), 0, 1),
            (OrderType::IocLimit, Some(px)) => ("10", px.normalize().to_string(), 1, 0),
            _ => ("11", "0".to_string(), 1, 0),
        };

        let path = format!("/api/v1/perpetual/products/{}/order", contract_code);
        let host = extract_host_from_base_url(base_url, "api-ct.hotcoin.fit");
        let mut auth_params = BTreeMap::new();
        auth_params.insert("AccessKeyId".to_string(), api_key.to_string());
        auth_params.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        auth_params.insert("SignatureVersion".to_string(), "2".to_string());
        auth_params.insert("Timestamp".to_string(), ts_iso.to_string());
        let (canonical_query, sig_b64) =
            sign_hotcoin_v2("POST", &host, &path, &auth_params, secret);
        let url = format!(
            "{}{}?{}&Signature={}",
            base_url.trim_end_matches('/'),
            path,
            canonical_query,
            hotcoin_percent_encode(&sig_b64)
        );
        let body = json!({
            "type": ord_type,
            "side": side,
            "price": px_str,
            "amount": contracts.normalize().to_string(),
            "ioc": ioc_flag,
            "beMaker": be_maker_flag,
            "clientOid": req.client_order_id.replace('-', "")
        });
        let resp: Value = self
            .client
            .post(&url)
            .json(&body)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let code_ok = resp.get("code").is_none_or(|c| {
            matches!(c.as_i64(), Some(0 | 200)) || matches!(c.as_str(), Some("0" | "200"))
        });
        if !code_ok {
            anyhow::bail!("Hotcoin Perp order rejected: {}", resp);
        }
        let ord_id = extract_hotcoin_order_id(&resp, "orderId", "id", "hotcoin-perp-live");
        let filled_base_qty = if req.order_type == OrderType::PostOnly {
            Decimal::ZERO
        } else {
            (contracts * mult).normalize()
        };
        Ok((
            ord_id,
            filled_base_qty,
            req.limit_price.unwrap_or(Decimal::ZERO),
        ))
    }

    /// 通过 EIP-712 Agent 子钱包私钥离线签名向 Hyperliquid L1 `/exchange` 发送 `Alo`(Post-Only) 或 `Ioc` 实盘委托。
    async fn place_hyperliquid(&self, req: &OrderRequest) -> Result<(String, Decimal, Decimal)> {
        let creds = self.vault.get();
        let priv_key = creds
            .hyperliquid_secret
            .as_deref()
            .context("missing HYPERLIQUID_PRIVATE_KEY")?;
        let signer = HyperliquidEip712Signer::from_private_key_hex(priv_key)?;

        let sys_cfg = self.config_mgr.get();
        let base_url = sys_cfg
            .exchanges
            .hyperliquid
            .perp_rest_url
            .trim_end_matches('/');
        let is_mainnet = !base_url.to_lowercase().contains("testnet");
        let (asset_id, sz_decimals) = resolve_worker_hl_asset_meta(
            &self.client,
            base_url,
            is_mainnet,
            req.instrument,
            &req.symbol,
        )
        .await?;

        let raw_px = self.resolve_hyperliquid_order_price(req)?;
        let rounded_px = round_worker_hl_price_5sigfigs(
            raw_px,
            sz_decimals,
            req.instrument == InstrumentType::Perp,
        );
        let rounded_sz = req.quantity.round_dp(sz_decimals);
        if rounded_sz <= Decimal::ZERO || rounded_px <= Decimal::ZERO {
            anyhow::bail!("Hyperliquid quantized order size or price is zero");
        }

        let tif = match req.order_type {
            OrderType::PostOnly => "Alo",
            OrderType::IocLimit | OrderType::Market => "Ioc",
        };
        let wire = HyperliquidOrderWire {
            asset_id,
            is_buy: req.side == Side::Buy,
            limit_px: format_hl_wire_decimal(rounded_px),
            sz: format_hl_wire_decimal(rounded_sz),
            reduce_only: req.is_rollback,
            tif,
            cloid_hex: None,
        };
        let nonce_ms = Utc::now().timestamp_millis().max(1) as u64;
        let signed = signer.sign_order_action(&wire, nonce_ms, None, is_mainnet)?;

        let resp: Value = self
            .client
            .post(format!("{}/exchange", base_url))
            .json(&signed)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        parse_worker_hl_order_response(
            &resp,
            rounded_sz,
            rounded_px,
            req.order_type == OrderType::PostOnly,
        )
    }

    fn resolve_hyperliquid_order_price(&self, req: &OrderRequest) -> Result<Decimal> {
        if let Some(lp) = req.limit_price.filter(|p| *p > Decimal::ZERO) {
            if req.order_type == OrderType::Market {
                let slip = if req.side == Side::Buy {
                    dec!(1.005)
                } else {
                    dec!(0.995)
                };
                return Ok(lp * slip);
            }
            return Ok(lp);
        }
        let book = self
            .store
            .get_book(ExchangeId::Hyperliquid, &req.symbol, req.instrument)
            .context("missing live Hyperliquid orderbook for price reference")?;
        let base_px = match (req.side, req.order_type) {
            (Side::Buy, OrderType::PostOnly) => book.best_bid().context("empty bid")?.price,
            (Side::Sell, OrderType::PostOnly) => book.best_ask().context("empty ask")?.price,
            (Side::Buy, _) => book.best_ask().context("empty ask")?.price * dec!(1.005),
            (Side::Sell, _) => book.best_bid().context("empty bid")?.price * dec!(0.995),
        };
        Ok(base_px)
    }

    /// 按币安现货或 U 本位永续合约 `exchangeInfo` 精度过滤器量化下单数量与限价，防止触发 `-1111 Precision` 拒单。
    async fn quantize_binance_order_request(&self, raw: &OrderRequest) -> Result<OrderRequest> {
        let sys_cfg = self.config_mgr.get();
        let base_url = match raw.instrument {
            InstrumentType::Spot => sys_cfg.exchanges.binance.spot_rest_url.as_str(),
            InstrumentType::Perp => sys_cfg.exchanges.binance.perp_rest_url.as_str(),
        };
        let ex_sym = to_exchange_symbol(ExchangeId::Binance, &raw.symbol, raw.instrument);
        let Some(flt) =
            resolve_worker_bn_symbol_filter(&self.client, base_url, raw.instrument, &ex_sym).await
        else {
            return Ok(raw.clone());
        };
        let qty = quantize_down_to_step(raw.quantity, flt.step_size);
        if qty <= Decimal::ZERO || qty < flt.min_qty {
            anyhow::bail!(
                "Binance quantized qty {} below minQty {} for {}",
                qty,
                flt.min_qty,
                ex_sym
            );
        }
        let limit_price = raw
            .limit_price
            .filter(|p| *p > Decimal::ZERO)
            .map(|px| quantize_price_to_tick(px, flt.tick_size, raw.side, raw.order_type));
        let mut out = raw.clone();
        out.quantity = qty;
        out.limit_price = limit_price;
        Ok(out)
    }

    /// 在实盘发单前将双腿同币对套利单统一向下对齐至双所共同最小步长（粗粒度步长），并预检双边交易所最小名义金额门槛，消除单腿成交另一腿因精度或最小金额被拒的风险。
    pub async fn align_live_opportunity_lots(
        &self,
        opp: &mut crate::types::ArbitrageOpportunity,
    ) -> bool {
        if opp.legs.is_empty() {
            return false;
        }
        let sys_cfg = self.config_mgr.get();
        let mut common_step = dec!(0.000001);
        let mut min_qty_floor = Decimal::ZERO;
        let mut min_notional_floor = Decimal::ZERO;

        for leg in &opp.legs {
            let (step, min_qty, min_notional) = self
                .resolve_venue_lot_constraints(&sys_cfg, leg.exchange, leg.instrument, &leg.symbol)
                .await;
            if step > common_step {
                common_step = step;
            }
            if min_qty > min_qty_floor {
                min_qty_floor = min_qty;
            }
            if min_notional > min_notional_floor {
                min_notional_floor = min_notional;
            }
        }

        if opp.legs.len() == 2 && opp.legs[0].symbol == opp.legs[1].symbol {
            let raw_qty = opp.legs[0].quantity.min(opp.legs[1].quantity);
            let aligned_qty = quantize_down_to_step(raw_qty, common_step);
            if aligned_qty <= Decimal::ZERO || aligned_qty < min_qty_floor {
                return false;
            }
            for leg in &mut opp.legs {
                if leg.expected_price > Decimal::ZERO
                    && aligned_qty * leg.expected_price < min_notional_floor
                {
                    return false;
                }
                leg.quantity = aligned_qty;
            }
            if opp.legs[0].expected_price > Decimal::ZERO {
                opp.notional_usd = (aligned_qty * opp.legs[0].expected_price).round_dp(2);
            }
        }
        true
    }

    /// 查询单腿所在交易所的 `(数量步长, 最小下单量, 最小名义金额 USD)` 约束。
    async fn resolve_venue_lot_constraints(
        &self,
        sys_cfg: &crate::config::SystemConfig,
        exchange: ExchangeId,
        instrument: InstrumentType,
        symbol: &str,
    ) -> (Decimal, Decimal, Decimal) {
        match exchange {
            ExchangeId::Binance => {
                let base_url = match instrument {
                    InstrumentType::Spot => sys_cfg.exchanges.binance.spot_rest_url.as_str(),
                    InstrumentType::Perp => sys_cfg.exchanges.binance.perp_rest_url.as_str(),
                };
                let ex_sym = to_exchange_symbol(ExchangeId::Binance, symbol, instrument);
                if let Some(f) =
                    resolve_worker_bn_symbol_filter(&self.client, base_url, instrument, &ex_sym)
                        .await
                {
                    return (f.step_size, f.min_qty, f.min_notional);
                }
                (dec!(0.001), Decimal::ZERO, dec!(5))
            }
            ExchangeId::Hyperliquid => {
                let base_url = sys_cfg
                    .exchanges
                    .hyperliquid
                    .perp_rest_url
                    .trim_end_matches('/');
                let is_mainnet = !base_url.to_lowercase().contains("testnet");
                if let Ok((_, sz_dec)) = resolve_worker_hl_asset_meta(
                    &self.client,
                    base_url,
                    is_mainnet,
                    instrument,
                    symbol,
                )
                .await
                {
                    let step = Decimal::new(1, sz_dec);
                    // Hyperliquid L1 要求开仓委托最小名义价值 >= $10（留 $10.5 安全垫）
                    return (step, step, dec!(10.5));
                }
                (dec!(0.01), Decimal::ZERO, dec!(10.5))
            }
            _ => (dec!(0.0001), Decimal::ZERO, dec!(5)),
        }
    }
}

fn extract_hotcoin_order_id(resp: &Value, k1: &str, k2: &str, fallback: &str) -> String {
    resp.get("data")
        .and_then(|d| {
            let v = d.get(k1).or_else(|| d.get(k2)).unwrap_or(d);
            v.as_str()
                .map(String::from)
                .or_else(|| v.as_i64().map(|n| n.to_string()))
        })
        .unwrap_or_else(|| fallback.to_string())
}

impl LiveRestExecutor {
    /// 将被动挂单在驻留或撤单后新增的成交数量增量记入本地组合账本，确保部分成交场景零重算、零漏记。
    fn sync_incremental_maker_fill(&self, req: &OrderRequest, progress: &MakerOrderProgress) {
        let prev = self
            .settled_maker_fills
            .get(&progress.exchange_order_id)
            .map(|e| *e.value())
            .unwrap_or(Decimal::ZERO);
        let delta = (progress.filled_qty - prev).max(Decimal::ZERO);
        if delta > Decimal::ZERO {
            let px = if progress.avg_fill_price > Decimal::ZERO {
                progress.avg_fill_price
            } else {
                req.limit_price.unwrap_or(Decimal::ZERO)
            };
            let fee_rate = self
                .config_mgr
                .get()
                .exchanges
                .maker_fee_rate(req.exchange, req.instrument);
            let notional_usd = self.store.quote_to_usd(&req.symbol, delta * px);
            let fee_usd = (notional_usd * fee_rate).round_dp(6);
            self.portfolio.apply_fill(
                req.exchange,
                &req.symbol,
                req.instrument,
                req.side,
                delta,
                px,
                fee_usd,
            );
            self.settled_maker_fills
                .insert(progress.exchange_order_id.clone(), progress.filled_qty);
        }
        if progress.is_terminal {
            self.settled_maker_fills.remove(&progress.exchange_order_id);
        }
    }

    async fn binance_order_lifecycle(
        &self,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        let mut use_rest_delete = is_cancel;
        if is_cancel
            && self
                .ws_trade
                .try_cancel_order(req, order_id)
                .await
                .is_some_and(|r| r.is_ok())
        {
            use_rest_delete = false;
        }
        let creds = self.vault.get();
        let api_key = creds.binance_key.as_deref().context("missing BINANCE_API_KEY")?;
        let secret = creds.binance_secret.as_deref().context("missing BINANCE_API_SECRET")?;
        let sys_cfg = self.config_mgr.get();
        let cfg = &sys_cfg.exchanges.binance;
        let (base_url, path) = match req.instrument {
            InstrumentType::Spot => (&cfg.spot_rest_url, "/api/v3/order"),
            InstrumentType::Perp => (&cfg.perp_rest_url, "/fapi/v1/order"),
        };
        let symbol = to_exchange_symbol(ExchangeId::Binance, &req.symbol, req.instrument);
        let ts = Utc::now().timestamp_millis();
        let query = format!(
            "symbol={}&orderId={}&recvWindow=5000&timestamp={}",
            symbol, order_id, ts
        );
        let sig = sign_binance_query(secret, &query);
        let url = format!("{}{}?{}&signature={}", base_url, path, query, sig);
        let builder = if use_rest_delete {
            self.client.delete(&url)
        } else {
            self.client.get(&url)
        };
        let resp: Value = builder
            .header("X-MBX-APIKEY", api_key)
            .send()
            .await?
            .json()
            .await?;
        let filled = resp["executedQty"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .unwrap_or(Decimal::ZERO);
        let avg_px = resp["avgPrice"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .filter(|p| *p > Decimal::ZERO)
            .or(req.limit_price)
            .unwrap_or(Decimal::ZERO);
        let status = resp["status"].as_str().unwrap_or_default();
        let is_terminal = is_cancel
            || matches!(
                status,
                "FILLED" | "CANCELED" | "EXPIRED" | "REJECTED" | "EXPIRED_IN_MATCH"
            );
        Ok(MakerOrderProgress {
            exchange_order_id: order_id.to_string(),
            filled_qty: filled,
            avg_fill_price: avg_px,
            is_terminal,
        })
    }

    async fn okx_order_lifecycle(
        &self,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        if is_cancel {
            let _ = self.ws_trade.try_cancel_order(req, order_id).await;
        }
        if !is_cancel {
            if let Some(cached) = self.ws_trade.cached_maker_progress(order_id) {
                return Ok(cached);
            }
        }
        let creds = self.vault.get();
        let api_key = creds.okx_key.as_deref().context("missing OKX_API_KEY")?;
        let secret = creds.okx_secret.as_deref().context("missing OKX_API_SECRET")?;
        let passphrase = creds.okx_passphrase.as_deref().context("missing OKX_PASSPHRASE")?;
        let sys_cfg = self.config_mgr.get();
        let inst_id = to_exchange_symbol(ExchangeId::Okx, &req.symbol, req.instrument);
        let iso_ts = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);

        if is_cancel {
            let cancel_path = "/api/v5/trade/cancel-order";
            let body = json!({ "instId": inst_id, "ordId": order_id }).to_string();
            let sig = sign_okx_request(secret, &iso_ts, "POST", cancel_path, &body);
            let url = format!("{}{}", sys_cfg.exchanges.okx.spot_rest_url, cancel_path);
            let _ = self
                .client
                .post(&url)
                .header("Content-Type", "application/json")
                .header("OK-ACCESS-KEY", api_key)
                .header("OK-ACCESS-SIGN", sig)
                .header("OK-ACCESS-TIMESTAMP", &iso_ts)
                .header("OK-ACCESS-PASSPHRASE", passphrase)
                .body(body)
                .send()
                .await;
        }

        let query_path = format!("/api/v5/trade/order?instId={}&ordId={}", inst_id, order_id);
        let iso_q = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let sig_q = sign_okx_request(secret, &iso_q, "GET", &query_path, "");
        let url_q = format!("{}{}", sys_cfg.exchanges.okx.spot_rest_url, query_path);
        let resp: Value = self
            .client
            .get(&url_q)
            .header("OK-ACCESS-KEY", api_key)
            .header("OK-ACCESS-SIGN", sig_q)
            .header("OK-ACCESS-TIMESTAMP", &iso_q)
            .header("OK-ACCESS-PASSPHRASE", passphrase)
            .send()
            .await?
            .json()
            .await?;
        let item = &resp["data"][0];
        let raw_fill = item["accFillSz"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .unwrap_or(Decimal::ZERO);
        let filled_qty = if req.instrument == InstrumentType::Perp {
            (raw_fill * okx_swap_contract_multiplier(&req.symbol)).normalize()
        } else {
            raw_fill
        };
        let avg_px = item["avgPx"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .filter(|p| *p > Decimal::ZERO)
            .or(req.limit_price)
            .unwrap_or(Decimal::ZERO);
        let state = item["state"].as_str().unwrap_or_default();
        Ok(MakerOrderProgress {
            exchange_order_id: order_id.to_string(),
            filled_qty,
            avg_fill_price: avg_px,
            is_terminal: is_cancel || matches!(state, "filled" | "canceled" | "mmp_canceled"),
        })
    }

    async fn bybit_order_lifecycle(
        &self,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        let creds = self.vault.get();
        let api_key = creds.bybit_key.as_deref().context("missing BYBIT_API_KEY")?;
        let secret = creds.bybit_secret.as_deref().context("missing BYBIT_API_SECRET")?;
        let sys_cfg = self.config_mgr.get();
        let base_url = sys_cfg.exchanges.bybit.spot_rest_url.trim_end_matches('/');
        let category = match req.instrument {
            InstrumentType::Spot => "spot",
            InstrumentType::Perp => "linear",
        };
        let symbol = to_exchange_symbol(ExchangeId::Bybit, &req.symbol, req.instrument);
        let recv_window = 5000u64;

        if is_cancel && self.ws_trade.try_cancel_order(req, order_id).await.is_none() {
            let ts_c = Utc::now().timestamp_millis();
            let body_c = json!({
                "category": category,
                "symbol": symbol,
                "orderId": order_id
            })
            .to_string();
            let sig_c = sign_bybit_v5_request(secret, ts_c, api_key, recv_window, &body_c);
            let _ = self
                .client
                .post(format!("{}/v5/order/cancel", base_url))
                .header("Content-Type", "application/json")
                .header("X-BAPI-API-KEY", api_key)
                .header("X-BAPI-SIGN", sig_c)
                .header("X-BAPI-TIMESTAMP", ts_c.to_string())
                .header("X-BAPI-RECV-WINDOW", recv_window.to_string())
                .body(body_c)
                .send()
                .await;
        }

        let ts_q = Utc::now().timestamp_millis();
        let query = format!("category={}&symbol={}&orderId={}", category, symbol, order_id);
        let sig_q = sign_bybit_v5_request(secret, ts_q, api_key, recv_window, &query);
        let resp: Value = self
            .client
            .get(format!("{}/v5/order/realtime?{}", base_url, query))
            .header("X-BAPI-API-KEY", api_key)
            .header("X-BAPI-SIGN", sig_q)
            .header("X-BAPI-TIMESTAMP", ts_q.to_string())
            .header("X-BAPI-RECV-WINDOW", recv_window.to_string())
            .send()
            .await?
            .json()
            .await?;
        let item = &resp["result"]["list"][0];
        let filled = item["cumExecQty"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .unwrap_or(Decimal::ZERO);
        let avg_px = item["avgPrice"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .filter(|p| *p > Decimal::ZERO)
            .or(req.limit_price)
            .unwrap_or(Decimal::ZERO);
        let st = item["orderStatus"].as_str().unwrap_or_default();
        let is_terminal = is_cancel
            || item.is_null()
            || matches!(st, "Filled" | "Cancelled" | "Rejected" | "Deactivated");
        Ok(MakerOrderProgress {
            exchange_order_id: order_id.to_string(),
            filled_qty: filled,
            avg_fill_price: avg_px,
            is_terminal,
        })
    }

    async fn astralx_order_lifecycle(
        &self,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        let creds = self.vault.get();
        let api_key = creds.astralx_key.as_deref().context("missing ASTRALX_API_KEY")?;
        let secret = creds
            .astralx_secret
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(api_key);
        let sys_cfg = self.config_mgr.get();
        let cfg = &sys_cfg.exchanges.astralx;
        let symbol = to_exchange_symbol(ExchangeId::Astralx, &req.symbol, req.instrument);
        let ts = Utc::now().timestamp_millis();
        let mut params = BTreeMap::new();
        params.insert("symbol".to_string(), symbol);
        params.insert("orderId".to_string(), order_id.to_string());
        params.insert("recvWindow".to_string(), "5000".to_string());
        params.insert("timestamp".to_string(), ts.to_string());
        let (query, sig) = sign_astralx_query(&params, secret);

        let (base_url, query_path, cancel_path) = match req.instrument {
            InstrumentType::Spot => (
                cfg.spot_rest_url.trim_end_matches('/'),
                "/openapi/spot/order",
                "/openapi/spot/order/cancel",
            ),
            InstrumentType::Perp => (
                cfg.perp_rest_url.trim_end_matches('/'),
                "/openapi/contract/order",
                "/openapi/contract/cancelOrder",
            ),
        };
        if is_cancel {
            let _ = self
                .client
                .post(format!("{}{}?{}&signature={}", base_url, cancel_path, query, sig))
                .header("APIKEY-HEADER", api_key)
                .send()
                .await;
        }
        let ts2 = Utc::now().timestamp_millis();
        params.insert("timestamp".to_string(), ts2.to_string());
        let (q2, s2) = sign_astralx_query(&params, secret);
        let resp: Value = self
            .client
            .get(format!("{}{}?{}&signature={}", base_url, query_path, q2, s2))
            .header("APIKEY-HEADER", api_key)
            .send()
            .await?
            .json()
            .await?;
        let payload = resp.get("data").filter(|d| d.is_object()).unwrap_or(&resp);
        let raw_qty = payload
            .get("executedQty")
            .or_else(|| payload.get("executeQty"))
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok())
            .unwrap_or(Decimal::ZERO);
        let filled_qty = if req.instrument == InstrumentType::Perp {
            (raw_qty * astralx_perp_contract_multiplier(&req.symbol)).normalize()
        } else {
            raw_qty
        };
        let avg_px = payload
            .get("avgPrice")
            .or_else(|| payload.get("price"))
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok())
            .filter(|p| *p > Decimal::ZERO)
            .or(req.limit_price)
            .unwrap_or(Decimal::ZERO);
        let st = payload["status"].as_str().unwrap_or_default().to_uppercase();
        Ok(MakerOrderProgress {
            exchange_order_id: order_id.to_string(),
            filled_qty,
            avg_fill_price: avg_px,
            is_terminal: is_cancel
                || matches!(st.as_str(), "FILLED" | "CANCELED" | "CANCELLED" | "REJECTED"),
        })
    }

    async fn hotcoin_order_lifecycle(
        &self,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        match req.instrument {
            InstrumentType::Spot => {
                self.hotcoin_spot_order_lifecycle(req, order_id, is_cancel)
                    .await
            }
            InstrumentType::Perp => {
                self.hotcoin_perp_order_lifecycle(req, order_id, is_cancel)
                    .await
            }
        }
    }

    async fn hotcoin_spot_order_lifecycle(
        &self,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        let creds = self.vault.get();
        let api_key = creds.hotcoin_key.as_deref().context("missing HOTCOIN_API_KEY")?;
        let secret = creds.hotcoin_secret.as_deref().context("missing HOTCOIN_API_SECRET")?;
        let sys_cfg = self.config_mgr.get();
        let base_url = sys_cfg.exchanges.hotcoin.spot_rest_url.trim_end_matches('/');
        let host = extract_host_from_base_url(base_url, "api.hotcoinfin.com");
        if is_cancel {
            let mut cp = BTreeMap::new();
            cp.insert("AccessKeyId".to_string(), api_key.to_string());
            cp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
            cp.insert("SignatureVersion".to_string(), "2".to_string());
            cp.insert(
                "Timestamp".to_string(),
                Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            );
            cp.insert("id".to_string(), order_id.to_string());
            let (cq, cs) = sign_hotcoin_v2("POST", &host, "/v1/order/cancel", &cp, secret);
            let _ = self
                .client
                .post(format!(
                    "{}/v1/order/cancel?{}&Signature={}",
                    base_url,
                    cq,
                    hotcoin_percent_encode(&cs)
                ))
                .send()
                .await;
        }
        let mut qp = BTreeMap::new();
        qp.insert("AccessKeyId".to_string(), api_key.to_string());
        qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        qp.insert("SignatureVersion".to_string(), "2".to_string());
        qp.insert(
            "Timestamp".to_string(),
            Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
        );
        qp.insert("id".to_string(), order_id.to_string());
        let (qq, qs) = sign_hotcoin_v2("GET", &host, "/v1/order/detailById", &qp, secret);
        let resp: Value = self
            .client
            .get(format!(
                "{}/v1/order/detailById?{}&Signature={}",
                base_url,
                qq,
                hotcoin_percent_encode(&qs)
            ))
            .send()
            .await?
            .json()
            .await?;
        let d = &resp["data"];
        let filled = d["filledAmount"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .or_else(|| d["filledAmount"].as_f64().and_then(Decimal::from_f64_retain))
            .unwrap_or(Decimal::ZERO);
        let avg_px = d["filledPrice"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .filter(|p| *p > Decimal::ZERO)
            .or(req.limit_price)
            .unwrap_or(Decimal::ZERO);
        let st = d["status"].as_i64().unwrap_or(0);
        Ok(MakerOrderProgress {
            exchange_order_id: order_id.to_string(),
            filled_qty: filled,
            avg_fill_price: avg_px,
            is_terminal: is_cancel || matches!(st, 3 | 5 | 6),
        })
    }

    async fn hotcoin_perp_order_lifecycle(
        &self,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        let creds = self.vault.get();
        let api_key = creds.hotcoin_key.as_deref().context("missing HOTCOIN_API_KEY")?;
        let secret = creds.hotcoin_secret.as_deref().context("missing HOTCOIN_API_SECRET")?;
        let sys_cfg = self.config_mgr.get();
        let base_url = sys_cfg.exchanges.hotcoin.perp_rest_url.trim_end_matches('/');
        let host = extract_host_from_base_url(base_url, "api-ct.hotcoin.fit");
        let code = to_exchange_symbol(ExchangeId::Hotcoin, &req.symbol, InstrumentType::Perp);
        let mult = astralx_perp_contract_multiplier(&req.symbol);
        if is_cancel {
            let c_path = format!("/api/v1/perpetual/products/{}/cancel-order", code);
            let mut cp = BTreeMap::new();
            cp.insert("AccessKeyId".to_string(), api_key.to_string());
            cp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
            cp.insert("SignatureVersion".to_string(), "2".to_string());
            cp.insert(
                "Timestamp".to_string(),
                Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            );
            let (cq, cs) = sign_hotcoin_v2("POST", &host, &c_path, &cp, secret);
            let _ = self
                .client
                .post(format!(
                    "{}{}?{}&Signature={}",
                    base_url,
                    c_path,
                    cq,
                    hotcoin_percent_encode(&cs)
                ))
                .json(&json!({ "orderId": order_id }))
                .send()
                .await;
        }
        let q_path = format!("/api/v1/perpetual/products/{}/order/{}", code, order_id);
        let mut qp = BTreeMap::new();
        qp.insert("AccessKeyId".to_string(), api_key.to_string());
        qp.insert("SignatureMethod".to_string(), "HmacSHA256".to_string());
        qp.insert("SignatureVersion".to_string(), "2".to_string());
        qp.insert(
            "Timestamp".to_string(),
            Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
        );
        let (qq, qs) = sign_hotcoin_v2("GET", &host, &q_path, &qp, secret);
        let resp: Value = self
            .client
            .get(format!(
                "{}{}?{}&Signature={}",
                base_url,
                q_path,
                qq,
                hotcoin_percent_encode(&qs)
            ))
            .send()
            .await?
            .json()
            .await?;
        let d = resp.get("data").unwrap_or(&resp);
        let exec_contracts = d
            .get("filledAmount")
            .or_else(|| d.get("dealAmount"))
            .and_then(|v| {
                v.as_str()
                    .and_then(|s| Decimal::from_str(s).ok())
                    .or_else(|| v.as_f64().and_then(Decimal::from_f64_retain))
            })
            .unwrap_or(Decimal::ZERO);
        let avg_px = d
            .get("avgPrice")
            .or_else(|| d.get("price"))
            .and_then(Value::as_str)
            .and_then(|s| Decimal::from_str(s).ok())
            .filter(|p| *p > Decimal::ZERO)
            .or(req.limit_price)
            .unwrap_or(Decimal::ZERO);
        let st = d.get("status").and_then(Value::as_i64).unwrap_or(0);
        Ok(MakerOrderProgress {
            exchange_order_id: order_id.to_string(),
            filled_qty: (exec_contracts * mult).normalize(),
            avg_fill_price: avg_px,
            is_terminal: is_cancel || matches!(st, 2 | -1 | 4),
        })
    }

    /// 向 Hyperliquid `/exchange` 发送带重试与响应校验的撤单动作，返回撤单请求是否已被链上节点确认受理。
    async fn send_hyperliquid_cancel_with_retry(
        &self,
        signer: &HyperliquidEip712Signer,
        base_url: &str,
        is_mainnet: bool,
        asset_id: u32,
        oid_u64: u64,
    ) -> bool {
        for attempt in 0..2u8 {
            let nonce_ms = Utc::now().timestamp_millis().max(1) as u64 + u64::from(attempt);
            let Ok(cancel_payload) =
                signer.sign_cancel_action(asset_id, oid_u64, nonce_ms, None, is_mainnet)
            else {
                return false;
            };
            if let Ok(resp) = self
                .client
                .post(format!("{}/exchange", base_url))
                .json(&cancel_payload)
                .send()
                .await
            {
                if let Ok(val) = resp.json::<Value>().await {
                    if val.get("status").and_then(Value::as_str) == Some("ok") {
                        return true;
                    }
                    tracing::warn!(oid = oid_u64, attempt, response = %val, "Hyperliquid cancel returned non-ok");
                }
            }
            if attempt == 0 {
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        }
        false
    }

    /// 查询或撤销 Hyperliquid L1 `Alo` 被动做市挂单，返回精确的累计成交增量与终态标志。
    async fn hyperliquid_order_lifecycle(
        &self,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        let oid_u64 = order_id
            .trim()
            .parse::<u64>()
            .context("invalid Hyperliquid numeric oid")?;
        let creds = self.vault.get();
        let priv_key = creds
            .hyperliquid_secret
            .as_deref()
            .context("missing HYPERLIQUID_PRIVATE_KEY")?;
        let signer = HyperliquidEip712Signer::from_private_key_hex(priv_key)?;
        let user_addr = match creds
            .hyperliquid_key
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            Some(addr) => normalize_eth_address(addr)?,
            None => signer.address_hex().to_string(),
        };

        let sys_cfg = self.config_mgr.get();
        let base_url = sys_cfg
            .exchanges
            .hyperliquid
            .perp_rest_url
            .trim_end_matches('/');
        let is_mainnet = !base_url.to_lowercase().contains("testnet");

        let mut cancel_confirmed = false;
        if is_cancel {
            let (asset_id, _) = resolve_worker_hl_asset_meta(
                &self.client,
                base_url,
                is_mainnet,
                req.instrument,
                &req.symbol,
            )
            .await?;
            cancel_confirmed = self
                .send_hyperliquid_cancel_with_retry(&signer, base_url, is_mainnet, asset_id, oid_u64)
                .await;
        }

        let resp: Value = self
            .client
            .post(format!("{}/info", base_url))
            .json(&json!({
                "type": "orderStatus",
                "user": user_addr,
                "oid": oid_u64
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(parse_hyperliquid_order_status_progress(
            &resp,
            req,
            order_id,
            cancel_confirmed,
        ))
    }
}

#[async_trait]
impl ExchangeExecutor for LiveRestExecutor {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
        let start = Instant::now();
        let result = match req.exchange {
            ExchangeId::Binance => self.place_binance(&req).await,
            ExchangeId::Okx => self.place_okx(&req).await,
            ExchangeId::Bybit => self.place_bybit(&req).await,
            ExchangeId::Astralx => self.place_astralx(&req).await,
            ExchangeId::Hotcoin => self.place_hotcoin(&req).await,
            ExchangeId::Hyperliquid => self.place_hyperliquid(&req).await,
        };

        let sys_cfg = self.config_mgr.get();
        match result {
            Ok((order_id, filled_qty, avg_px)) => {
                if req.order_type != OrderType::PostOnly && filled_qty <= Decimal::ZERO {
                    return LegExecutionResult {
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
                        exchange_order_id: Some(order_id),
                        error: Some("Taker order returned zero filled quantity".to_string()),
                        latency_us: start.elapsed().as_micros() as u64,
                    };
                }
                let effective_px = if avg_px > Decimal::ZERO {
                    avg_px
                } else {
                    req.limit_price
                        .filter(|p| *p > Decimal::ZERO)
                        .or_else(|| {
                            self.store
                                .get_book(req.exchange, &req.symbol, req.instrument)
                                .and_then(|b| b.mid_price())
                        })
                        .unwrap_or(Decimal::ZERO)
                };
                let fee_rate = match req.order_type {
                    OrderType::PostOnly => {
                        sys_cfg.exchanges.maker_fee_rate(req.exchange, req.instrument)
                    }
                    OrderType::Market | OrderType::IocLimit => {
                        sys_cfg.exchanges.taker_fee_rate(req.exchange, req.instrument)
                    }
                };
                let notional_usd = self
                    .store
                    .quote_to_usd(&req.symbol, filled_qty * effective_px);
                let fee_usd = (notional_usd * fee_rate).round_dp(6);

                if req.order_type == OrderType::PostOnly {
                    self.settled_maker_fills
                        .insert(order_id.clone(), filled_qty);
                }
                if filled_qty > Decimal::ZERO {
                    self.portfolio.apply_fill(
                        req.exchange,
                        &req.symbol,
                        req.instrument,
                        req.side,
                        filled_qty,
                        effective_px,
                        fee_usd,
                    );
                }

                LegExecutionResult {
                    leg_index,
                    exchange: req.exchange,
                    symbol: req.symbol,
                    instrument: req.instrument,
                    side: req.side,
                    requested_qty: req.quantity,
                    filled_qty,
                    avg_fill_price: effective_px,
                    fee_usd,
                    success: true,
                    is_rollback: req.is_rollback,
                    exchange_order_id: Some(order_id),
                    error: None,
                    latency_us: start.elapsed().as_micros() as u64,
                }
            }
            Err(err) => LegExecutionResult {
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
                error: Some(err.to_string()),
                latency_us: start.elapsed().as_micros() as u64,
            },
        }
    }

    async fn query_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        let res = match req.exchange {
            ExchangeId::Binance => {
                self.binance_order_lifecycle(req, exchange_order_id, false)
                    .await
            }
            ExchangeId::Okx => self.okx_order_lifecycle(req, exchange_order_id, false).await,
            ExchangeId::Bybit => {
                self.bybit_order_lifecycle(req, exchange_order_id, false)
                    .await
            }
            ExchangeId::Astralx => {
                self.astralx_order_lifecycle(req, exchange_order_id, false)
                    .await
            }
            ExchangeId::Hotcoin => {
                self.hotcoin_order_lifecycle(req, exchange_order_id, false)
                    .await
            }
            ExchangeId::Hyperliquid => {
                self.hyperliquid_order_lifecycle(req, exchange_order_id, false)
                    .await
            }
        };
        let progress = res.ok()?;
        self.sync_incremental_maker_fill(req, &progress);
        Some(progress)
    }

    async fn cancel_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        let res = match req.exchange {
            ExchangeId::Binance => {
                self.binance_order_lifecycle(req, exchange_order_id, true)
                    .await
            }
            ExchangeId::Okx => self.okx_order_lifecycle(req, exchange_order_id, true).await,
            ExchangeId::Bybit => {
                self.bybit_order_lifecycle(req, exchange_order_id, true)
                    .await
            }
            ExchangeId::Astralx => {
                self.astralx_order_lifecycle(req, exchange_order_id, true)
                    .await
            }
            ExchangeId::Hotcoin => {
                self.hotcoin_order_lifecycle(req, exchange_order_id, true)
                    .await
            }
            ExchangeId::Hyperliquid => {
                self.hyperliquid_order_lifecycle(req, exchange_order_id, true)
                    .await
            }
        };
        let progress = res.ok()?;
        self.sync_incremental_maker_fill(req, &progress);
        Some(progress)
    }
}

type WorkerHlAssetCacheKey = (bool, InstrumentType, String);

#[derive(Debug, Clone, Copy)]
struct WorkerBinanceSymbolFilter {
    step_size: Decimal,
    min_qty: Decimal,
    tick_size: Decimal,
    min_notional: Decimal,
}

type WorkerBnFilterKey = (String, InstrumentType, String);

fn worker_bn_filter_cache() -> &'static DashMap<WorkerBnFilterKey, WorkerBinanceSymbolFilter> {
    static CACHE: std::sync::OnceLock<DashMap<WorkerBnFilterKey, WorkerBinanceSymbolFilter>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

/// 按步长向下取整数量，避免超出交易所 `LOT_SIZE` 小数位或可用余额。
fn quantize_down_to_step(val: Decimal, step: Decimal) -> Decimal {
    if val <= Decimal::ZERO || step <= Decimal::ZERO {
        return val.max(Decimal::ZERO);
    }
    ((val / step).floor() * step).normalize()
}

/// 按方向与委托类型将限价对齐至交易所 `PRICE_FILTER.tickSize`（被动挂单绝不穿盘，主动 IOC 保留成交容差）。
fn quantize_price_to_tick(
    px: Decimal,
    tick: Decimal,
    side: Side,
    order_type: OrderType,
) -> Decimal {
    if px <= Decimal::ZERO || tick <= Decimal::ZERO {
        return px;
    }
    let ratio = px / tick;
    let rounded_units = match (order_type, side) {
        (OrderType::PostOnly, Side::Buy) | (OrderType::IocLimit | OrderType::Market, Side::Sell) => {
            ratio.floor()
        }
        (OrderType::PostOnly, Side::Sell) | (OrderType::IocLimit | OrderType::Market, Side::Buy) => {
            ratio.ceil()
        }
    };
    (rounded_units * tick).normalize()
}

/// 拉取并内存缓存币安现货或 U 本位永续 `exchangeInfo` 的 `LOT_SIZE`、`PRICE_FILTER` 与 `MIN_NOTIONAL` 规则。
async fn resolve_worker_bn_symbol_filter(
    client: &Client,
    base_url: &str,
    instrument: InstrumentType,
    ex_symbol: &str,
) -> Option<WorkerBinanceSymbolFilter> {
    let norm_base = base_url.trim_end_matches('/').to_string();
    let sym_upper = ex_symbol.trim().to_uppercase();
    let key = (norm_base.clone(), instrument, sym_upper.clone());
    if let Some(hit) = worker_bn_filter_cache().get(&key) {
        return Some(*hit.value());
    }
    if norm_base.contains("127.0.0.1") || norm_base.contains("localhost") {
        return None;
    }
    let url = match instrument {
        InstrumentType::Perp => format!("{}/fapi/v1/exchangeInfo", norm_base),
        InstrumentType::Spot => format!("{}/api/v3/exchangeInfo?symbol={}", norm_base, sym_upper),
    };
    let resp: Value = client.get(&url).send().await.ok()?.json().await.ok()?;
    let symbols = resp["symbols"].as_array()?;
    for item in symbols {
        let Some(s_name) = item["symbol"].as_str() else {
            continue;
        };
        let mut step_size = dec!(0.001);
        let mut min_qty = Decimal::ZERO;
        let mut tick_size = dec!(0.0001);
        let mut min_notional = dec!(5);
        if let Some(filters) = item["filters"].as_array() {
            for f in filters {
                match f["filterType"].as_str().unwrap_or_default() {
                    "LOT_SIZE" => {
                        let st = parse_worker_json_dec(f.get("stepSize"));
                        if st > Decimal::ZERO {
                            step_size = st;
                        }
                        min_qty = parse_worker_json_dec(f.get("minQty"));
                    }
                    "PRICE_FILTER" => {
                        let tk = parse_worker_json_dec(f.get("tickSize"));
                        if tk > Decimal::ZERO {
                            tick_size = tk;
                        }
                    }
                    "MIN_NOTIONAL" | "NOTIONAL" => {
                        let mn = parse_worker_json_dec(
                            f.get("notional").or_else(|| f.get("minNotional")),
                        );
                        if mn > Decimal::ZERO {
                            min_notional = mn;
                        }
                    }
                    _ => {}
                }
            }
        }
        worker_bn_filter_cache().insert(
            (norm_base.clone(), instrument, s_name.trim().to_uppercase()),
            WorkerBinanceSymbolFilter {
                step_size,
                min_qty,
                tick_size,
                min_notional,
            },
        );
    }
    worker_bn_filter_cache().get(&key).map(|v| *v.value())
}

fn worker_hl_asset_cache() -> &'static DashMap<WorkerHlAssetCacheKey, (u32, u32)> {
    static CACHE: std::sync::OnceLock<DashMap<WorkerHlAssetCacheKey, (u32, u32)>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(DashMap::new)
}

async fn resolve_worker_hl_asset_meta(
    client: &Client,
    base_url: &str,
    is_mainnet: bool,
    instrument: InstrumentType,
    symbol: &str,
) -> Result<(u32, u32)> {
    let coin = split_symbol(symbol)
        .map(|(b, _)| b)
        .unwrap_or(symbol)
        .trim()
        .to_uppercase();
    let cache_key = (is_mainnet, instrument, coin.clone());
    if let Some(hit) = worker_hl_asset_cache().get(&cache_key) {
        return Ok(*hit.value());
    }

    let info_url = format!("{}/info", base_url);
    if instrument == InstrumentType::Perp {
        let meta: Value = client
            .post(&info_url)
            .json(&json!({ "type": "meta" }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if let Some(arr) = meta["universe"].as_array() {
            for (idx, item) in arr.iter().enumerate() {
                if let Some(name) = item["name"].as_str() {
                    let sz_d = (item["szDecimals"].as_u64().unwrap_or(3) as u32).min(8);
                    worker_hl_asset_cache().insert(
                        (is_mainnet, InstrumentType::Perp, name.trim().to_uppercase()),
                        (idx as u32, sz_d),
                    );
                }
            }
        }
    } else {
        let meta: Value = client
            .post(&info_url)
            .json(&json!({ "type": "spotMeta" }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        cache_worker_hl_spot_meta(&meta, is_mainnet);
    }

    worker_hl_asset_cache()
        .get(&cache_key)
        .map(|v| *v.value())
        .with_context(|| format!("Hyperliquid asset '{}' not found in L1 universe", coin))
}

fn cache_worker_hl_spot_meta(meta: &Value, is_mainnet: bool) {
    let (Some(tokens), Some(universe)) = (meta["tokens"].as_array(), meta["universe"].as_array())
    else {
        return;
    };
    let mut tok_map: std::collections::HashMap<u64, (String, u32)> =
        std::collections::HashMap::new();
    for t in tokens {
        if let (Some(i), Some(n)) = (t["index"].as_u64(), t["name"].as_str()) {
            let sz_d = (t["szDecimals"].as_u64().unwrap_or(2) as u32).min(8);
            tok_map.insert(i, (n.trim().to_uppercase(), sz_d));
        }
    }
    for pair in universe {
        let Some(pt) = pair["tokens"].as_array() else {
            continue;
        };
        let Some(spot_idx) = pair["index"].as_u64() else {
            continue;
        };
        if let Some(b_idx) = pt.first().and_then(Value::as_u64) {
            if let Some((base, sz_d)) = tok_map.get(&b_idx) {
                worker_hl_asset_cache().insert(
                    (is_mainnet, InstrumentType::Spot, base.clone()),
                    (10_000 + (spot_idx as u32), *sz_d),
                );
            }
        }
    }
}

fn round_worker_hl_price_5sigfigs(raw_px: Decimal, sz_decimals: u32, is_perp: bool) -> Decimal {
    if raw_px <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let max_dec = if is_perp {
        6u32.saturating_sub(sz_decimals)
    } else {
        8u32.saturating_sub(sz_decimals)
    };
    let px_f = (raw_px.mantissa() as f64) / 10f64.powi(raw_px.scale() as i32);
    if !px_f.is_finite() || px_f <= 0.0 {
        return raw_px.round_dp(max_dec);
    }
    if px_f >= 100_000.0 {
        return Decimal::from_f64_retain(px_f.round())
            .unwrap_or(raw_px)
            .round_dp(0);
    }
    let digits_before = (px_f.log10().floor() as i32) + 1;
    let sig_dec = (5 - digits_before).max(0) as u32;
    raw_px.round_dp(sig_dec.min(max_dec))
}

fn parse_worker_json_dec(v: Option<&Value>) -> Decimal {
    let Some(val) = v else {
        return Decimal::ZERO;
    };
    if let Some(s) = val.as_str() {
        Decimal::from_str(s.trim()).unwrap_or(Decimal::ZERO)
    } else if let Some(f) = val.as_f64() {
        Decimal::from_f64_retain(f).unwrap_or(Decimal::ZERO)
    } else {
        Decimal::ZERO
    }
}

fn parse_worker_hl_order_response(
    resp: &Value,
    fallback_sz: Decimal,
    fallback_px: Decimal,
    is_post_only: bool,
) -> Result<(String, Decimal, Decimal)> {
    if resp.get("status").and_then(Value::as_str) != Some("ok") {
        anyhow::bail!("Hyperliquid /exchange rejected order: {}", resp);
    }
    let first_status = resp
        .get("response")
        .and_then(|r| r.get("data"))
        .and_then(|d| d.get("statuses"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .context("Hyperliquid order response missing statuses[0]")?;

    if let Some(err_msg) = first_status.get("error").and_then(Value::as_str) {
        anyhow::bail!("Hyperliquid order status error: {}", err_msg);
    }
    if let Some(filled) = first_status.get("filled") {
        let oid = filled
            .get("oid")
            .and_then(Value::as_u64)
            .map(|n| n.to_string())
            .unwrap_or_else(|| "hl-filled".to_string());
        let sz = parse_worker_json_dec(filled.get("totalSz"));
        let px = parse_worker_json_dec(filled.get("avgPx"));
        return Ok((
            oid,
            if sz > Decimal::ZERO { sz } else { fallback_sz },
            if px > Decimal::ZERO { px } else { fallback_px },
        ));
    }
    if let Some(resting) = first_status.get("resting") {
        let oid = resting
            .get("oid")
            .and_then(Value::as_u64)
            .map(|n| n.to_string())
            .unwrap_or_else(|| "hl-resting".to_string());
        if !is_post_only {
            anyhow::bail!("Hyperliquid Taker IOC order unexpectedly rested without filling: {}", oid);
        }
        return Ok((oid, Decimal::ZERO, fallback_px));
    }
    anyhow::bail!("Unrecognized Hyperliquid order status: {}", first_status)
}

/// 解析 Hyperliquid `/info` `orderStatus` 响应，杜绝 `unknownOid` 或缺失字段被误算为满额成交。
pub fn parse_hyperliquid_order_status_progress(
    resp: &Value,
    req: &OrderRequest,
    order_id: &str,
    cancel_confirmed: bool,
) -> MakerOrderProgress {
    let fallback_px = req.limit_price.unwrap_or(Decimal::ZERO);
    let top_status = resp.get("status").and_then(Value::as_str).unwrap_or("");
    let ord_wrap = &resp["order"];
    let inner_ord = &ord_wrap["order"];
    if top_status != "order" || !inner_ord.is_object() {
        return MakerOrderProgress {
            exchange_order_id: order_id.to_string(),
            filled_qty: Decimal::ZERO,
            avg_fill_price: fallback_px,
            is_terminal: cancel_confirmed,
        };
    }

    let st_str = ord_wrap
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_lowercase();
    let has_orig = inner_ord.get("origSz").is_some();
    let has_rem = inner_ord.get("sz").is_some();
    let orig_sz = parse_worker_json_dec(inner_ord.get("origSz"));
    let rem_sz = parse_worker_json_dec(inner_ord.get("sz"));

    let filled_qty = if st_str == "filled" {
        if orig_sz > Decimal::ZERO {
            orig_sz
        } else {
            req.quantity
        }
    } else if has_orig && has_rem && orig_sz > Decimal::ZERO {
        (orig_sz - rem_sz).max(Decimal::ZERO)
    } else {
        Decimal::ZERO
    };
    let px = {
        let lpx = parse_worker_json_dec(inner_ord.get("limitPx"));
        if lpx > Decimal::ZERO {
            lpx
        } else {
            fallback_px
        }
    };
    let is_terminal = cancel_confirmed || !matches!(st_str.as_str(), "open" | "resting" | "");
    MakerOrderProgress {
        exchange_order_id: order_id.to_string(),
        filled_qty: filled_qty.normalize(),
        avg_fill_price: px,
        is_terminal,
    }
}
