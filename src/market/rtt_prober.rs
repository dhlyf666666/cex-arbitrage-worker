use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use reqwest::Client;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::types::{ExchangeId, VenueLatencyProbe};

const PROBE_INTERVAL_SECS: u64 = 20;
const PROBE_HTTP_TIMEOUT_MS: u64 = 1_800;
const PROBE_POOL_IDLE_SECS: u64 = 90;

const EXCHANGE_TIME_ENDPOINTS: [(ExchangeId, &str); 6] = [
    (
        ExchangeId::Binance,
        "https://data-api.binance.vision/api/v3/time",
    ),
    (ExchangeId::Okx, "https://www.okx.com/api/v5/public/time"),
    (ExchangeId::Bybit, "https://api.bybit.com/v5/market/time"),
    (ExchangeId::Astralx, "https://www.astralx.com/openapi/time"),
    (
        ExchangeId::Hotcoin,
        "https://api.hotcoinfin.com/v1/common/timestamp",
    ),
    (
        ExchangeId::Hyperliquid,
        "https://api.hyperliquid.xyz/info",
    ),
];

/// 基于持久化 Keep-Alive TLS 连接池的交易所源站 HTTPS 实时延迟探测器，消除冷握手偏差并与管理面测速口径严格对齐。
#[derive(Clone)]
pub struct ExchangeRttProber {
    latest: Arc<RwLock<Vec<VenueLatencyProbe>>>,
}

impl ExchangeRttProber {
    /// 使用初始基线延迟列表构造交易所延迟探测器。
    pub fn new(initial_baselines: Vec<VenueLatencyProbe>) -> Self {
        Self {
            latest: Arc::new(RwLock::new(initial_baselines)),
        }
    }

    /// 获取最近一轮各交易所热连接 HTTPS 源站 RTT 快照。
    pub fn snapshot(&self) -> Vec<VenueLatencyProbe> {
        self.latest.read().clone()
    }

    /// 启动后台周期性热连接 HTTPS 探测任务（每 20 秒先预热复用 TLS 会话，再测量单次源站 API 往返耗时）。
    pub fn spawn_background_probe(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let state = self.clone();
        tokio::spawn(async move {
            let client = build_keepalive_probe_client();
            let mut ticker = tokio::time::interval(Duration::from_secs(PROBE_INTERVAL_SECS));
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        let refreshed = probe_all_venues(&client, &state.snapshot()).await;
                        if !refreshed.is_empty() {
                            *state.latest.write() = refreshed;
                        }
                    }
                }
            }
        })
    }
}

/// 构建启用 `TCP_NODELAY` 与长空闲复用的 Keep-Alive HTTP 客户端。
fn build_keepalive_probe_client() -> Client {
    Client::builder()
        .tcp_nodelay(true)
        .pool_idle_timeout(Duration::from_secs(PROBE_POOL_IDLE_SECS))
        .pool_max_idle_per_host(2)
        .timeout(Duration::from_millis(PROBE_HTTP_TIMEOUT_MS))
        .build()
        .expect("keepalive rtt probe http client")
}

/// 对单个交易所端点执行「1 次预热建连 + 1 次热连接计时」，返回单次源站 HTTPS 往返毫秒数。
async fn probe_single_warm_https_rtt(client: &Client, ex: ExchangeId, url: &str) -> Option<u64> {
    let send_once = || async {
        if ex == ExchangeId::Hyperliquid {
            client
                .post(url)
                .json(&serde_json::json!({ "type": "meta" }))
                .send()
                .await
        } else {
            client.get(url).send().await
        }
    };
    if let Ok(warm_resp) = send_once().await {
        let _ = warm_resp.bytes().await;
    }
    let started = Instant::now();
    let resp = send_once().await.ok()?;
    let measured_ms = (started.elapsed().as_millis() as u64).max(1);
    let _ = resp.bytes().await;
    Some(measured_ms)
}

/// 遍历全部交易所执行热连接 HTTPS 测速；单所瞬时超时时保留上一轮有效值以避免能力列表抖动。
async fn probe_all_venues(
    client: &Client,
    previous: &[VenueLatencyProbe],
) -> Vec<VenueLatencyProbe> {
    let mut updated = Vec::with_capacity(EXCHANGE_TIME_ENDPOINTS.len());
    for (ex, url) in EXCHANGE_TIME_ENDPOINTS {
        match probe_single_warm_https_rtt(client, ex, url).await {
            Some(rtt_ms) => updated.push(VenueLatencyProbe {
                exchange: ex,
                rtt_ms,
            }),
            None => {
                tracing::warn!(
                    exchange = %ex,
                    endpoint = url,
                    "执行节点到交易所源站热连接 HTTPS 测速超时或失败，保留上一轮延迟基线"
                );
                if let Some(prev) = previous.iter().find(|p| p.exchange == ex) {
                    updated.push(prev.clone());
                }
            }
        }
    }
    updated
}
