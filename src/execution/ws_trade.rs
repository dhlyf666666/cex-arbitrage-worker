use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use chrono::Utc;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use crate::config::FeedMode;
use crate::execution::live::{sign_binance_query, sign_okx_request, CredentialVault};
use crate::market::connect_low_latency_ws;
use crate::market::okx::okx_swap_contract_multiplier;
use crate::persistence::ConfigManager;
use crate::types::{
    to_exchange_symbol, ExchangeId, InstrumentType, MakerOrderProgress, OrderRequest, OrderType,
    Side,
};

const BINANCE_SPOT_WS_TRADE_URL: &str = "wss://ws-api.binance.com:443/ws-api/v3";
const BINANCE_PERP_WS_TRADE_URL: &str = "wss://ws-fapi.binance.com/ws-fapi/v1";
const OKX_PRIVATE_WS_TRADE_URL: &str = "wss://ws.okx.com:8443/ws/v5/private";
const BYBIT_V5_WS_TRADE_URL: &str = "wss://stream.bybit.com/v5/trade";

const WS_ORDER_ACK_TIMEOUT_MS: u64 = 2_500;
const WS_PING_INTERVAL_SECS: u64 = 20;
const WS_CREDENTIAL_POLL_SECS: u64 = 3;
const WS_RECV_WINDOW_MS: u64 = 5_000;
const BYBIT_AUTH_EXPIRY_OFFSET_MS: i64 = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum WsTradeChannel {
    BinanceSpot,
    BinancePerp,
    OkxPrivate,
    BybitV5,
}

type PendingOrderMap = Arc<DashMap<String, oneshot::Sender<Result<Value>>>>;

/// 维护 Binance、OKX、Bybit 免 VIP 常驻鉴权 WebSocket 交易长连接，提供按请求 ID 并发复用的毫秒级发单通道。
#[derive(Clone)]
pub struct WsTradeMultiplexer {
    config_mgr: ConfigManager,
    vault: CredentialVault,
    senders: Arc<RwLock<BTreeMap<usize, mpsc::Sender<String>>>>,
    pending: PendingOrderMap,
    order_progress: Arc<DashMap<String, MakerOrderProgress>>,
    fill_notify: Arc<Notify>,
    req_seq: Arc<AtomicU64>,
}

impl WsTradeMultiplexer {
    pub fn new(config_mgr: ConfigManager, vault: CredentialVault) -> Self {
        Self {
            config_mgr,
            vault,
            senders: Arc::new(RwLock::new(BTreeMap::new())),
            pending: Arc::new(DashMap::new()),
            order_progress: Arc::new(DashMap::new()),
            fill_notify: Arc::new(Notify::new()),
            req_seq: Arc::new(AtomicU64::new(1)),
        }
    }

    /// 读取私有 WebSocket 推送缓存中的订单最新成交进度（零网络往返）。
    pub fn cached_maker_progress(&self, exchange_order_id: &str) -> Option<MakerOrderProgress> {
        self.order_progress
            .get(exchange_order_id)
            .map(|e| e.value().clone())
    }

    /// 获取私有 WebSocket 成交通知唤醒句柄，供被动挂单状态机毫秒级响应成交事件。
    pub fn fill_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.fill_notify)
    }

    fn channel_slot(ch: WsTradeChannel) -> usize {
        match ch {
            WsTradeChannel::BinanceSpot => 0,
            WsTradeChannel::BinancePerp => 1,
            WsTradeChannel::OkxPrivate => 2,
            WsTradeChannel::BybitV5 => 3,
        }
    }

    fn set_sender(&self, ch: WsTradeChannel, tx: Option<mpsc::Sender<String>>) {
        let slot = Self::channel_slot(ch);
        let mut guard = self.senders.write();
        match tx {
            Some(sender) => {
                guard.insert(slot, sender);
            }
            None => {
                guard.remove(&slot);
            }
        }
    }

    fn get_sender(&self, ch: WsTradeChannel) -> Option<mpsc::Sender<String>> {
        self.senders.read().get(&Self::channel_slot(ch)).cloned()
    }

    fn next_req_id(&self, prefix: &str) -> String {
        let n = self.req_seq.fetch_add(1, Ordering::Relaxed);
        format!("{}-{}-{}", prefix, Utc::now().timestamp_millis(), n)
    }

    fn resolve_channel(exchange: ExchangeId, instrument: InstrumentType) -> Option<WsTradeChannel> {
        match (exchange, instrument) {
            (ExchangeId::Binance, InstrumentType::Spot) => Some(WsTradeChannel::BinanceSpot),
            (ExchangeId::Binance, InstrumentType::Perp) => Some(WsTradeChannel::BinancePerp),
            (ExchangeId::Okx, _) => Some(WsTradeChannel::OkxPrivate),
            (ExchangeId::Bybit, _) => Some(WsTradeChannel::BybitV5),
            _ => None,
        }
    }

    /// 尝试通过常驻 WebSocket 交易连接极速撤销被动挂单；未建连时返回 `None` 以便无缝回退 REST 撤单。
    pub async fn try_cancel_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<Result<()>> {
        let ch = Self::resolve_channel(req.exchange, req.instrument)?;
        let sender = self.get_sender(ch)?;
        let (req_id, frame_str) = self.build_outbound_cancel_frame(ch, req, exchange_order_id)?;
        let (ack_tx, ack_rx) = oneshot::channel();
        self.pending.insert(req_id.clone(), ack_tx);
        if sender.try_send(frame_str).is_err() {
            self.pending.remove(&req_id);
            return None;
        }
        let wait_res =
            tokio::time::timeout(Duration::from_millis(WS_ORDER_ACK_TIMEOUT_MS), ack_rx).await;
        self.pending.remove(&req_id);
        match wait_res {
            Ok(Ok(Ok(_))) => Some(Ok(())),
            Ok(Ok(Err(err))) => Some(Err(err)),
            Ok(Err(_)) => Some(Err(anyhow!("WS trade channel closed during cancel"))),
            Err(_) => Some(Err(anyhow!("WS cancel ack timed out"))),
        }
    }

    /// 尝试通过已就绪的常驻 WebSocket 交易连接直接下单；若该所交易流尚未就绪或未配置密钥则返回 `None`，由调用方零等待无缝走预热 REST 连接池。
    pub async fn try_place_order(
        &self,
        req: &OrderRequest,
    ) -> Option<Result<(String, Decimal, Decimal)>> {
        let ch = Self::resolve_channel(req.exchange, req.instrument)?;
        let sender = self.get_sender(ch)?;
        let (req_id, frame_str) = self.build_outbound_order_frame(ch, req)?;
        let (ack_tx, ack_rx) = oneshot::channel();
        self.pending.insert(req_id.clone(), ack_tx);

        // 在报文真正进入发送通道前若连接已关闭，立即清理挂起项并返回 None 走 REST，绝不产生重复发单
        if sender.try_send(frame_str).is_err() {
            self.pending.remove(&req_id);
            return None;
        }

        let wait_res =
            tokio::time::timeout(Duration::from_millis(WS_ORDER_ACK_TIMEOUT_MS), ack_rx).await;
        self.pending.remove(&req_id);

        match wait_res {
            Ok(Ok(Ok(resp_val))) => Some(parse_ws_order_fill(req, &resp_val)),
            Ok(Ok(Err(err))) => Some(Err(err)),
            Ok(Err(_)) => Some(Err(anyhow!(
                "WS trade channel closed while awaiting order ack"
            ))),
            Err(_) => Some(Err(anyhow!(
                "WS trade order ack timed out after {}ms",
                WS_ORDER_ACK_TIMEOUT_MS
            ))),
        }
    }

    fn build_outbound_order_frame(
        &self,
        ch: WsTradeChannel,
        req: &OrderRequest,
    ) -> Option<(String, String)> {
        let now_ms = Utc::now().timestamp_millis();
        match ch {
            WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
                let creds = self.vault.get();
                let api_key = creds.binance_key.as_deref()?;
                let secret = creds.binance_secret.as_deref()?;
                let req_id = self.next_req_id("bn");
                let frame = build_binance_ws_order_frame(&req_id, req, api_key, secret, now_ms);
                Some((req_id, frame.to_string()))
            }
            WsTradeChannel::OkxPrivate => {
                let req_id = self.next_req_id("okx");
                let frame = build_okx_ws_order_frame(&req_id, req);
                Some((req_id, frame.to_string()))
            }
            WsTradeChannel::BybitV5 => {
                let req_id = self.next_req_id("byb");
                let frame = build_bybit_ws_order_frame(&req_id, req, now_ms);
                Some((req_id, frame.to_string()))
            }
        }
    }

    fn build_outbound_cancel_frame(
        &self,
        ch: WsTradeChannel,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<(String, String)> {
        let now_ms = Utc::now().timestamp_millis();
        match ch {
            WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
                let creds = self.vault.get();
                let api_key = creds.binance_key.as_deref()?;
                let secret = creds.binance_secret.as_deref()?;
                let req_id = self.next_req_id("bnc");
                let symbol = to_exchange_symbol(ExchangeId::Binance, &req.symbol, req.instrument);
                let mut sorted = BTreeMap::new();
                sorted.insert("apiKey", api_key.to_string());
                sorted.insert("orderId", exchange_order_id.to_string());
                sorted.insert("recvWindow", WS_RECV_WINDOW_MS.to_string());
                sorted.insert("symbol", symbol);
                sorted.insert("timestamp", now_ms.to_string());
                let query = sorted
                    .iter()
                    .map(|(k, v)| format!("{}={}", k, v))
                    .collect::<Vec<_>>()
                    .join("&");
                let sig = sign_binance_query(secret, &query);
                let mut params = serde_json::Map::new();
                for (k, v) in sorted {
                    params.insert(k.to_string(), json!(v));
                }
                params.insert("signature".to_string(), json!(sig));
                let frame = json!({
                    "id": req_id,
                    "method": "order.cancel",
                    "params": params
                });
                Some((req_id, frame.to_string()))
            }
            WsTradeChannel::OkxPrivate => {
                let req_id = self.next_req_id("okxc");
                let inst_id = to_exchange_symbol(ExchangeId::Okx, &req.symbol, req.instrument);
                let frame = json!({
                    "id": req_id,
                    "op": "cancel-order",
                    "args": [{
                        "instId": inst_id,
                        "ordId": exchange_order_id
                    }]
                });
                Some((req_id, frame.to_string()))
            }
            WsTradeChannel::BybitV5 => {
                let req_id = self.next_req_id("bybc");
                let category = match req.instrument {
                    InstrumentType::Spot => "spot",
                    InstrumentType::Perp => "linear",
                };
                let symbol = to_exchange_symbol(ExchangeId::Bybit, &req.symbol, req.instrument);
                let frame = json!({
                    "reqId": req_id,
                    "header": {
                        "X-BAPI-TIMESTAMP": now_ms.to_string(),
                        "X-BAPI-RECV-WINDOW": WS_RECV_WINDOW_MS.to_string()
                    },
                    "op": "order.cancel",
                    "args": [{
                        "category": category,
                        "symbol": symbol,
                        "orderId": exchange_order_id
                    }]
                });
                Some((req_id, frame.to_string()))
            }
        }
    }

    /// 启动三大所常驻鉴权 WebSocket 交易专线守护协程（仅在对应交易所启用且已配置 API Key 时自动建连保活）。
    pub fn spawn_sessions(&self, shutdown: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
        vec![
            self.spawn_single_channel_daemon(WsTradeChannel::BinanceSpot, shutdown.clone()),
            self.spawn_single_channel_daemon(WsTradeChannel::BinancePerp, shutdown.clone()),
            self.spawn_single_channel_daemon(WsTradeChannel::OkxPrivate, shutdown.clone()),
            self.spawn_single_channel_daemon(WsTradeChannel::BybitV5, shutdown),
        ]
    }

    fn spawn_single_channel_daemon(
        &self,
        ch: WsTradeChannel,
        mut shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let mux = self.clone();
        tokio::spawn(async move {
            let mut backoff_secs = 2u64;
            loop {
                if *shutdown.borrow() {
                    break;
                }
                if !mux.is_channel_ready_to_connect(ch) {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(WS_CREDENTIAL_POLL_SECS)) => {}
                        _ = shutdown.changed() => break,
                    }
                    continue;
                }
                match mux.run_authenticated_ws_session(ch, &mut shutdown).await {
                    Ok(()) => break,
                    Err(err) => {
                        mux.set_sender(ch, None);
                        debug!(channel = ?ch, error = %err, "WS trade session disconnected, scheduling reconnect");
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                            _ = shutdown.changed() => break,
                        }
                        backoff_secs = (backoff_secs * 2).min(30);
                    }
                }
            }
            mux.set_sender(ch, None);
        })
    }

    fn is_channel_ready_to_connect(&self, ch: WsTradeChannel) -> bool {
        let cfg = self.config_mgr.get();
        if cfg.feed_mode == FeedMode::Simulated {
            return false;
        }
        let creds = self.vault.get();
        match ch {
            WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
                cfg.exchanges.binance.enabled
                    && creds.binance_key.is_some()
                    && creds.binance_secret.is_some()
            }
            WsTradeChannel::OkxPrivate => {
                cfg.exchanges.okx.enabled
                    && creds.okx_key.is_some()
                    && creds.okx_secret.is_some()
                    && creds.okx_passphrase.is_some()
            }
            WsTradeChannel::BybitV5 => {
                cfg.exchanges.bybit.enabled
                    && creds.bybit_key.is_some()
                    && creds.bybit_secret.is_some()
            }
        }
    }

    async fn run_authenticated_ws_session(
        &self,
        ch: WsTradeChannel,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let url = match ch {
            WsTradeChannel::BinanceSpot => BINANCE_SPOT_WS_TRADE_URL,
            WsTradeChannel::BinancePerp => BINANCE_PERP_WS_TRADE_URL,
            WsTradeChannel::OkxPrivate => OKX_PRIVATE_WS_TRADE_URL,
            WsTradeChannel::BybitV5 => BYBIT_V5_WS_TRADE_URL,
        };
        let init_cred_fp = self.channel_credential_fingerprint(ch);
        let (mut ws, _) = connect_low_latency_ws(url).await?;
        self.authenticate_session_if_needed(ch, &mut ws).await?;

        let (tx, mut rx) = mpsc::channel::<String>(256);
        self.set_sender(ch, Some(tx));
        info!(channel = ?ch, "Authenticated low-latency WebSocket Trade session active (TCP_NODELAY)");

        let mut ping_ticker = tokio::time::interval(Duration::from_secs(WS_PING_INTERVAL_SECS));
        ping_ticker.tick().await;

        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    self.set_sender(ch, None);
                    let _ = ws.close(None).await;
                    return Ok(());
                }
                Some(outbound) = rx.recv() => {
                    ws.send(Message::Text(outbound)).await?;
                }
                _ = ping_ticker.tick() => {
                    if self.channel_credential_fingerprint(ch) != init_cred_fp
                        || !self.is_channel_ready_to_connect(ch)
                    {
                        self.set_sender(ch, None);
                        let _ = ws.close(None).await;
                        anyhow::bail!("credentials rotated or venue disabled; recycling WS trade session");
                    }
                    send_channel_keepalive_ping(ch, &mut ws).await?;
                }
                incoming = ws.next() => {
                    let Some(msg) = incoming else {
                        anyhow::bail!("WS trade stream closed");
                    };
                    match msg? {
                        Message::Text(text) => dispatch_ws_trade_response(
                            ch,
                            &text,
                            &self.pending,
                            &self.order_progress,
                            &self.fill_notify,
                        ),
                        Message::Ping(payload) => ws.send(Message::Pong(payload)).await?,
                        Message::Close(_) => anyhow::bail!("WS trade server closed session"),
                        _ => {}
                    }
                }
            }
        }
    }

    fn channel_credential_fingerprint(
        &self,
        ch: WsTradeChannel,
    ) -> (Option<String>, Option<String>, Option<String>) {
        let creds = self.vault.get();
        match ch {
            WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
                (creds.binance_key, creds.binance_secret, None)
            }
            WsTradeChannel::OkxPrivate => (creds.okx_key, creds.okx_secret, creds.okx_passphrase),
            WsTradeChannel::BybitV5 => (creds.bybit_key, creds.bybit_secret, None),
        }
    }

    async fn authenticate_session_if_needed<S>(&self, ch: WsTradeChannel, ws: &mut S) -> Result<()>
    where
        S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
            + futures_util::Stream<
                Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>,
            > + Unpin,
    {
        let creds = self.vault.get();
        match ch {
            WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => Ok(()),
            WsTradeChannel::OkxPrivate => {
                let key = creds
                    .okx_key
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing OKX key"))?;
                let sec = creds
                    .okx_secret
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing OKX secret"))?;
                let pass = creds
                    .okx_passphrase
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing OKX passphrase"))?;
                let login = build_okx_ws_login_frame(key, sec, pass, Utc::now().timestamp());
                ws.send(Message::Text(login.to_string())).await?;
                await_auth_confirmation(ws, "okx").await?;
                let sub_orders = json!({
                    "op": "subscribe",
                    "args": [{ "channel": "orders", "instType": "ANY" }]
                });
                ws.send(Message::Text(sub_orders.to_string())).await?;
                Ok(())
            }
            WsTradeChannel::BybitV5 => {
                let key = creds
                    .bybit_key
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing Bybit key"))?;
                let sec = creds
                    .bybit_secret
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing Bybit secret"))?;
                let expires = Utc::now().timestamp_millis() + BYBIT_AUTH_EXPIRY_OFFSET_MS;
                let auth = build_bybit_ws_auth_frame(key, sec, expires);
                ws.send(Message::Text(auth.to_string())).await?;
                await_auth_confirmation(ws, "bybit").await
            }
        }
    }
}

async fn await_auth_confirmation<S>(ws: &mut S, venue: &str) -> Result<()>
where
    S: futures_util::Stream<
            Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>,
        > + Unpin,
{
    let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .map_err(|_| anyhow!("{} WS trade auth timed out", venue))?
        .ok_or_else(|| anyhow!("{} WS closed during auth", venue))??;

    let Message::Text(text) = msg else {
        anyhow::bail!("{} WS unexpected non-text auth reply", venue);
    };
    let val: Value = serde_json::from_str(&text)?;
    let ok = if venue == "okx" {
        val["event"].as_str() == Some("login") && val["code"].as_str() == Some("0")
    } else {
        val["op"].as_str() == Some("auth")
            && (val["retCode"].as_i64() == Some(0) || val["success"].as_bool() == Some(true))
    };
    if !ok {
        warn!(venue = venue, response = %text, "WS trade authentication rejected");
        anyhow::bail!("{} WS trade auth failed: {}", venue, text);
    }
    Ok(())
}

async fn send_channel_keepalive_ping<S>(ch: WsTradeChannel, ws: &mut S) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    match ch {
        WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
            ws.send(Message::Ping(Vec::new())).await?;
        }
        WsTradeChannel::OkxPrivate => {
            ws.send(Message::Text("ping".to_string())).await?;
        }
        WsTradeChannel::BybitV5 => {
            ws.send(Message::Text(json!({ "op": "ping" }).to_string()))
                .await?;
        }
    }
    Ok(())
}

fn dispatch_ws_trade_response(
    ch: WsTradeChannel,
    text: &str,
    pending: &PendingOrderMap,
    order_progress: &DashMap<String, MakerOrderProgress>,
    fill_notify: &Notify,
) {
    if text == "pong" {
        return;
    }
    let Ok(val) = serde_json::from_str::<Value>(text) else {
        return;
    };
    if ch == WsTradeChannel::OkxPrivate
        && val["arg"]["channel"].as_str() == Some("orders")
        && val["data"].is_array()
    {
        ingest_okx_private_order_push(&val["data"], order_progress, fill_notify);
        return;
    }
    let req_id_opt = match ch {
        WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp | WsTradeChannel::OkxPrivate => {
            val.get("id").and_then(Value::as_str)
        }
        WsTradeChannel::BybitV5 => val.get("reqId").and_then(Value::as_str),
    };
    let Some(req_id) = req_id_opt else {
        return;
    };
    let Some((_, tx)) = pending.remove(req_id) else {
        return;
    };
    let _ = tx.send(validate_venue_ws_ack(ch, val));
}

fn ingest_okx_private_order_push(
    data: &Value,
    order_progress: &DashMap<String, MakerOrderProgress>,
    fill_notify: &Notify,
) {
    let Some(arr) = data.as_array() else {
        return;
    };
    for item in arr {
        let Some(ord_id) = item["ordId"].as_str().filter(|s| !s.is_empty()) else {
            continue;
        };
        let inst_id = item["instId"].as_str().unwrap_or_default();
        let raw_fill = item["accFillSz"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .unwrap_or(Decimal::ZERO);
        let filled_qty = if inst_id.ends_with("-SWAP") {
            let base = inst_id.split('-').next().unwrap_or("BTC");
            (raw_fill * okx_swap_contract_multiplier(base)).normalize()
        } else {
            raw_fill
        };
        let avg_px = item["avgPx"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .unwrap_or(Decimal::ZERO);
        let state = item["state"].as_str().unwrap_or_default();
        let is_terminal = matches!(state, "filled" | "canceled" | "mmp_canceled");
        order_progress.insert(
            ord_id.to_string(),
            MakerOrderProgress {
                exchange_order_id: ord_id.to_string(),
                filled_qty,
                avg_fill_price: avg_px,
                is_terminal,
            },
        );
        fill_notify.notify_waiters();
    }
}

fn validate_venue_ws_ack(ch: WsTradeChannel, val: Value) -> Result<Value> {
    match ch {
        WsTradeChannel::BinanceSpot | WsTradeChannel::BinancePerp => {
            if val.get("status").and_then(Value::as_i64) == Some(200) {
                Ok(val)
            } else {
                Err(anyhow!("Binance WS order rejected: {}", val))
            }
        }
        WsTradeChannel::OkxPrivate => {
            if val.get("code").and_then(Value::as_str) == Some("0") {
                Ok(val)
            } else {
                Err(anyhow!("OKX WS order rejected: {}", val))
            }
        }
        WsTradeChannel::BybitV5 => {
            if val.get("retCode").and_then(Value::as_i64) == Some(0) {
                Ok(val)
            } else {
                Err(anyhow!("Bybit WS order rejected: {}", val))
            }
        }
    }
}

fn parse_ws_order_fill(req: &OrderRequest, val: &Value) -> Result<(String, Decimal, Decimal)> {
    let fallback_px = req.limit_price.unwrap_or(Decimal::ZERO);
    match req.exchange {
        ExchangeId::Binance => {
            let res = &val["result"];
            let ord_id = res["orderId"]
                .as_i64()
                .map(|n| n.to_string())
                .unwrap_or_else(|| "binance-ws-live".to_string());
            let parsed_exec = res
                .get("executedQty")
                .and_then(Value::as_str)
                .and_then(|s| Decimal::from_str(s).ok());
            let exec_qty = match parsed_exec {
                Some(q) => q,
                None if req.order_type == OrderType::PostOnly => Decimal::ZERO,
                None => req.quantity,
            };
            if req.order_type != OrderType::PostOnly && exec_qty <= Decimal::ZERO {
                return Err(anyhow!("Binance WS Taker order expired or returned zero fill"));
            }
            let quote_qty = res["cummulativeQuoteQty"]
                .as_str()
                .or_else(|| res["cumQuote"].as_str())
                .and_then(|s| Decimal::from_str(s).ok())
                .unwrap_or(Decimal::ZERO);
            let avg_px = if exec_qty > Decimal::ZERO && quote_qty > Decimal::ZERO {
                quote_qty / exec_qty
            } else {
                res["avgPrice"]
                    .as_str()
                    .and_then(|s| Decimal::from_str(s).ok())
                    .filter(|p| *p > Decimal::ZERO)
                    .unwrap_or(fallback_px)
            };
            Ok((ord_id, exec_qty, avg_px))
        }
        ExchangeId::Okx => {
            let ord_id = val["data"][0]["ordId"]
                .as_str()
                .unwrap_or("okx-ws-live")
                .to_string();
            let init_qty = if req.order_type == OrderType::PostOnly {
                Decimal::ZERO
            } else {
                req.quantity
            };
            Ok((ord_id, init_qty, fallback_px))
        }
        ExchangeId::Bybit => {
            let ord_id = val["data"]["orderId"]
                .as_str()
                .unwrap_or("bybit-ws-live")
                .to_string();
            let init_qty = if req.order_type == OrderType::PostOnly {
                Decimal::ZERO
            } else {
                req.quantity
            };
            Ok((ord_id, init_qty, fallback_px))
        }
        _ => Err(anyhow!("unsupported WS trade exchange")),
    }
}

/// 构建 Binance WebSocket API `order.place` 签名请求帧（严格按参数名 ASCII 字典序签名，支持 Market / IOC / Post-Only）。
pub fn build_binance_ws_order_frame(
    req_id: &str,
    req: &OrderRequest,
    api_key: &str,
    secret: &str,
    timestamp_ms: i64,
) -> Value {
    let symbol = to_exchange_symbol(ExchangeId::Binance, &req.symbol, req.instrument);
    let qty_str = req.quantity.normalize().to_string();
    let side_str = req.side.as_upper().to_string();

    let mut sorted = BTreeMap::new();
    sorted.insert("apiKey", api_key.to_string());
    sorted.insert("newClientOrderId", req.client_order_id.clone());
    // 显式要求返回 RESULT（含真实 executedQty / avgPrice），避免 Binance U 本位合约默认 ACK 返回 status=NEW & executedQty=0 被误判为零成交触发单腿回滚
    sorted.insert("newOrderRespType", "RESULT".to_string());
    sorted.insert("quantity", qty_str);
    if req.instrument == InstrumentType::Perp && req.is_rollback {
        sorted.insert("reduceOnly", "true".to_string());
    }
    sorted.insert("recvWindow", WS_RECV_WINDOW_MS.to_string());
    sorted.insert("side", side_str);
    sorted.insert("symbol", symbol);
    sorted.insert("timestamp", timestamp_ms.to_string());

    match (
        req.order_type,
        req.limit_price.filter(|p| *p > Decimal::ZERO),
    ) {
        (OrderType::PostOnly, Some(px)) => {
            sorted.insert("price", px.normalize().to_string());
            if req.instrument == InstrumentType::Spot {
                sorted.insert("type", "LIMIT_MAKER".to_string());
            } else {
                sorted.insert("timeInForce", "GTX".to_string());
                sorted.insert("type", "LIMIT".to_string());
            }
        }
        (OrderType::IocLimit, Some(px)) => {
            sorted.insert("price", px.normalize().to_string());
            sorted.insert("timeInForce", "IOC".to_string());
            sorted.insert("type", "LIMIT".to_string());
        }
        _ => {
            sorted.insert("type", "MARKET".to_string());
        }
    }

    let query: String = sorted
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join("&");
    let signature = sign_binance_query(secret, &query);

    let mut params = serde_json::Map::new();
    for (k, v) in sorted {
        if k == "recvWindow" {
            params.insert(k.to_string(), json!(WS_RECV_WINDOW_MS));
        } else if k == "timestamp" {
            params.insert(k.to_string(), json!(timestamp_ms));
        } else if k == "reduceOnly" {
            params.insert(k.to_string(), json!(true));
        } else {
            params.insert(k.to_string(), json!(v));
        }
    }
    params.insert("signature".to_string(), json!(signature));

    json!({
        "id": req_id,
        "method": "order.place",
        "params": params
    })
}

/// 构建 OKX V5 私有交易 WebSocket 登录鉴权帧。
pub fn build_okx_ws_login_frame(
    api_key: &str,
    secret: &str,
    passphrase: &str,
    timestamp_secs: i64,
) -> Value {
    let ts_str = timestamp_secs.to_string();
    let sign = sign_okx_request(secret, &ts_str, "GET", "/users/self/verify", "");
    json!({
        "op": "login",
        "args": [{
            "apiKey": api_key,
            "passphrase": passphrase,
            "timestamp": ts_str,
            "sign": sign
        }]
    })
}

/// 构建 OKX V5 私有交易 WebSocket `"op": "order"` 下单帧（支持 Market / IOC / Post-Only，永续合约自动换算张数）。
pub fn build_okx_ws_order_frame(req_id: &str, req: &OrderRequest) -> Value {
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
    let mut arg = json!({
        "instId": inst_id,
        "tdMode": td_mode,
        "clOrdId": req.client_order_id.replace('-', ""),
        "side": side,
        "sz": sz_str,
    });
    if req.instrument == InstrumentType::Perp && req.is_rollback {
        arg["reduceOnly"] = json!(true);
    }
    match (
        req.order_type,
        req.limit_price.filter(|p| *p > Decimal::ZERO),
    ) {
        (OrderType::PostOnly, Some(px)) => {
            arg["ordType"] = json!("post_only");
            arg["px"] = json!(px.normalize().to_string());
        }
        (OrderType::IocLimit, Some(px)) => {
            arg["ordType"] = json!("ioc");
            arg["px"] = json!(px.normalize().to_string());
        }
        _ => {
            arg["ordType"] = json!("market");
            if req.instrument == InstrumentType::Spot {
                arg["tgtCcy"] = json!("base_ccy");
            }
        }
    }
    json!({
        "id": req_id,
        "op": "order",
        "args": [arg]
    })
}

/// 构建 Bybit V5 WebSocket Trade 登录鉴权帧（签名串 `GET/realtime{expires_ms}`）。
pub fn build_bybit_ws_auth_frame(api_key: &str, secret: &str, expires_ms: i64) -> Value {
    let prehash = format!("GET/realtime{}", expires_ms);
    let sig = sign_binance_query(secret, &prehash);
    json!({
        "op": "auth",
        "args": [api_key, expires_ms, sig]
    })
}

/// 构建 Bybit V5 WebSocket Trade `"op": "order.create"` 下单帧（支持 Market / IOC / PostOnly）。
pub fn build_bybit_ws_order_frame(req_id: &str, req: &OrderRequest, timestamp_ms: i64) -> Value {
    let category = match req.instrument {
        InstrumentType::Spot => "spot",
        InstrumentType::Perp => "linear",
    };
    let side = match req.side {
        Side::Buy => "Buy",
        Side::Sell => "Sell",
    };
    let symbol = to_exchange_symbol(ExchangeId::Bybit, &req.symbol, req.instrument);
    let mut arg = json!({
        "category": category,
        "symbol": symbol,
        "side": side,
        "qty": req.quantity.normalize().to_string(),
        "orderLinkId": req.client_order_id,
    });
    if req.instrument == InstrumentType::Perp && req.is_rollback {
        arg["reduceOnly"] = json!(true);
    }
    match (
        req.order_type,
        req.limit_price.filter(|p| *p > Decimal::ZERO),
    ) {
        (OrderType::PostOnly, Some(px)) => {
            arg["orderType"] = json!("Limit");
            arg["timeInForce"] = json!("PostOnly");
            arg["price"] = json!(px.normalize().to_string());
        }
        (OrderType::IocLimit, Some(px)) => {
            arg["orderType"] = json!("Limit");
            arg["timeInForce"] = json!("IOC");
            arg["price"] = json!(px.normalize().to_string());
        }
        _ => {
            arg["orderType"] = json!("Market");
            if req.instrument == InstrumentType::Spot {
                arg["marketUnit"] = json!("baseCoin");
            }
        }
    }
    json!({
        "reqId": req_id,
        "header": {
            "X-BAPI-TIMESTAMP": timestamp_ms.to_string(),
            "X-BAPI-RECV-WINDOW": WS_RECV_WINDOW_MS.to_string()
        },
        "op": "order.create",
        "args": [arg]
    })
}
