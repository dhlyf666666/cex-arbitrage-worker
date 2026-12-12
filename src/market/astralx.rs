use std::env;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{watch, Mutex};
use tokio::time::{sleep, sleep_until, timeout, Instant};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue, Message};
use tokio_tungstenite::tungstenite::{http::StatusCode, Error as WsError};
use tracing::{info, warn};

use crate::catalog::InstrumentCatalog;
use crate::config::ExchangeEndpointConfig;
use crate::execution::live::CredentialVault;
use crate::market::connect_low_latency_ws;
use crate::market::store::MarketStore;
use crate::types::{
    normalize_exchange_symbol, to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick,
    InstrumentType, OrderBookSnapshot, PriceLevel,
};

const ASTRALX_RATE_LIMIT_COOLDOWN_BASE_SECS: u64 = 75;
const ASTRALX_RATE_LIMIT_JITTER_RANGE_SECS: u64 = 16;
const ASTRALX_AUTH_FAIL_COOLDOWN_SECS: u64 = 60;
const HANDSHAKE_SPACING: Duration = Duration::from_millis(1_200);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const SUB_ACK_TIMEOUT: Duration = Duration::from_millis(1_500);
const PING_INTERVAL: Duration = Duration::from_secs(4);
const INITIAL_BACKOFF: Duration = Duration::from_secs(3);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
const INVALID_SYMBOL: &str = "500015";
// 连续两个行情健康窗口都没有有效盘口才重连，避免个别冷门币对拖累整个市场。
const DEPTH_TIMEOUT: Duration =
    Duration::from_millis(2 * super::store::MAX_FRESH_BOOK_AGE_MS as u64);
const ASTRALX_INITIAL_KEY_SYNC_WAIT_MS: u64 = 2_200;

#[derive(Debug, Clone)]
pub enum ParsedAstralxWsFrame {
    Pong(i64),
    OrderBook(OrderBookSnapshot),
    Funding {
        symbol: String,
        funding_rate: Decimal,
        next_funding_time_ms: i64,
        timestamp_ms: i64,
    },
}

#[derive(Debug, Deserialize)]
struct AstralxWsEnvelope {
    #[serde(default)]
    pong: Option<i64>,
    #[serde(default)]
    code: Option<Value>,
    #[serde(default)]
    topic: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
    #[serde(rename = "sendTime", default)]
    send_time: Option<Value>,
    #[serde(default)]
    data: Option<Value>,
}

fn parse_i64_value(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
}

fn parse_decimal_value(v: &Value) -> Option<Decimal> {
    if let Some(s) = v.as_str() {
        Decimal::from_str(s.trim()).ok()
    } else if let Some(f) = v.as_f64() {
        Decimal::from_f64(f)
    } else {
        v.as_i64().map(Decimal::from)
    }
}

fn parse_levels(arr: Option<&Vec<Value>>) -> Vec<PriceLevel> {
    let Some(items) = arr else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(items.len().min(20));
    for row in items {
        let Some(pair) = row.as_array() else {
            continue;
        };
        if pair.len() < 2 {
            continue;
        }
        if let (Some(price), Some(quantity)) =
            (parse_decimal_value(&pair[0]), parse_decimal_value(&pair[1]))
        {
            if price > Decimal::ZERO && quantity > Decimal::ZERO {
                out.push(PriceLevel { price, quantity });
            }
        }
    }
    out
}

/// Parses a single AstralX V10 WebSocket text frame (`depth_full`, `feeRate`, or `{"pong": ...}`).
pub fn parse_astralx_ws_frame(
    text: &str,
    symbols: &[String],
    instrument: InstrumentType,
    seq_counter: &AtomicU64,
) -> Option<ParsedAstralxWsFrame> {
    let env: AstralxWsEnvelope = serde_json::from_str(text).ok()?;
    if let Some(ts) = env.pong {
        return Some(ParsedAstralxWsFrame::Pong(ts));
    }

    if let Some(ref c) = env.code {
        let ok = c.as_i64() == Some(0) || c.as_str() == Some("0");
        if !ok {
            return None;
        }
    }

    let topic = env.topic?;
    let raw_data = env.data?;
    let data_obj = if let Some(arr) = raw_data.as_array() {
        arr.first()?
    } else {
        &raw_data
    };
    if !data_obj.is_object() {
        return None;
    }

    let now_ms = env
        .send_time
        .as_ref()
        .and_then(parse_i64_value)
        .or_else(|| data_obj.get("t").and_then(parse_i64_value))
        .unwrap_or_else(|| Utc::now().timestamp_millis());

    match topic.as_str() {
        "depth_full" | "depth" => {
            let raw_sym = data_obj
                .get("s")
                .and_then(Value::as_str)
                .or(env.symbol.as_deref())?;
            let symbol = normalize_exchange_symbol(raw_sym, symbols)?;

            let mut asks = parse_levels(data_obj.get("a").and_then(Value::as_array));
            let mut bids = parse_levels(data_obj.get("b").and_then(Value::as_array));
            if asks.is_empty() || bids.is_empty() {
                return None;
            }

            bids.sort_by_key(|x| std::cmp::Reverse(x.price));
            asks.sort_by_key(|x| x.price);

            // 撮合瞬态出现买一 >= 卖一交叉帧时直接丢弃该帧，严禁翻转买卖盘
            if bids[0].price >= asks[0].price {
                return None;
            }

            bids.truncate(20);
            asks.truncate(20);

            let seq = seq_counter.fetch_add(1, Ordering::Relaxed);
            Some(ParsedAstralxWsFrame::OrderBook(OrderBookSnapshot {
                exchange: ExchangeId::Astralx,
                symbol,
                instrument,
                bids,
                asks,
                timestamp_ms: now_ms,
                sequence: seq,
                source: FeedSource::LiveWs,
            }))
        }
        "feeRate" if instrument == InstrumentType::Perp => {
            let raw_sym = data_obj
                .get("tokenId")
                .and_then(Value::as_str)
                .or(env.symbol.as_deref())?;
            let symbol = normalize_exchange_symbol(raw_sym, symbols)?;
            let rate = data_obj
                .get("fundingRate")
                .and_then(parse_decimal_value)
                .or_else(|| data_obj.get("settleRate").and_then(parse_decimal_value))?;
            let next_ft = data_obj
                .get("nextSettleTime")
                .and_then(parse_i64_value)
                .unwrap_or(0);

            Some(ParsedAstralxWsFrame::Funding {
                symbol,
                funding_rate: rate,
                next_funding_time_ms: next_ft,
                timestamp_ms: now_ms,
            })
        }
        _ => None,
    }
}

/// 解析单条 AstralX 文本帧并将有效盘口或资金费率写入 `MarketStore`；若服务端发来 JSON `"ping"` 则返回需回包的 `pong` 时间戳。
fn dispatch_astralx_text_frame(
    text: &str,
    symbols: &[String],
    instrument: InstrumentType,
    seq_counter: &AtomicU64,
    store: &MarketStore,
) -> Option<i64> {
    if let Ok(v) = serde_json::from_str::<Value>(text) {
        if let Some(ping_ts) = v.get("ping").and_then(parse_i64_value) {
            return Some(ping_ts);
        }
    }
    match parse_astralx_ws_frame(text, symbols, instrument, seq_counter) {
        Some(ParsedAstralxWsFrame::OrderBook(book)) => {
            store.update_book(book);
        }
        Some(ParsedAstralxWsFrame::Funding {
            symbol,
            funding_rate,
            next_funding_time_ms,
            timestamp_ms,
        }) => {
            let mark = store
                .get_book(ExchangeId::Astralx, &symbol, InstrumentType::Perp)
                .and_then(|b| b.mid_price())
                .unwrap_or(Decimal::ZERO);
            let index = store
                .get_book(ExchangeId::Astralx, &symbol, InstrumentType::Spot)
                .and_then(|b| b.mid_price())
                .unwrap_or(mark);
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Astralx,
                symbol,
                funding_rate,
                mark_price: mark,
                index_price: index,
                next_funding_time_ms,
                timestamp_ms,
                source: FeedSource::LiveWs,
            });
        }
        Some(ParsedAstralxWsFrame::Pong(_)) | None => {}
    }
    None
}

type AstralxWsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// 同一节点的现货、永续及重建后的订阅共用握手时间与递增序号。
pub(super) struct AstralxFeed {
    store: MarketStore,
    vault: Option<CredentialVault>,
    pub(super) catalog: Option<InstrumentCatalog>,
    next_handshake: Mutex<Instant>,
    sequence: AtomicU64,
}

impl AstralxFeed {
    /// 创建节点级行情状态，序号从 1 开始，跨连接延续以免新快照被识别为迟到数据。
    pub(super) fn new(
        store: MarketStore,
        vault: Option<CredentialVault>,
        catalog: Option<InstrumentCatalog>,
    ) -> Self {
        Self {
            store,
            vault,
            catalog,
            next_handshake: Mutex::new(Instant::now()),
            sequence: AtomicU64::new(1),
        }
    }

    /// 读取最新的行情密钥，冷却期间更新的凭证在下一次握手时生效。
    fn api_key(&self) -> Option<String> {
        self.vault
            .as_ref()
            .and_then(|v| v.get().astralx_key)
            .or_else(|| env::var("ASTRALX_API_KEY").ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    /// 串行执行握手并在释放锁前应用 429 冷却，成功后两路行情各自独立收发。
    async fn connect(&self, url: &str, instrument: InstrumentType) -> Result<AstralxWsStream> {
        let mut next = self.next_handshake.lock().await;
        sleep_until(*next).await;
        let mut request = url.into_client_request()?;
        if let Some(key) = self.api_key() {
            let mut header = HeaderValue::from_str(&key)?;
            header.set_sensitive(true);
            request.headers_mut().insert("APIKEY-HEADER", header);
        }

        *next = Instant::now() + HANDSHAKE_SPACING;
        let handshake = timeout(HANDSHAKE_TIMEOUT, connect_low_latency_ws(request)).await?;
        if let Err(WsError::Http(response)) = &handshake {
            if response.status() == StatusCode::TOO_MANY_REQUESTS {
                let retry_after = response
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok());
                let cooldown = rate_limit_cooldown(retry_after);
                *next = Instant::now() + cooldown;
                warn!(
                    %instrument,
                    retry_secs = cooldown.as_secs(),
                    "AstralX 握手返回 HTTP 429，暂停本节点现货与永续新连接"
                );
            }
        }
        Ok(handshake?.0)
    }
}

/// 按秒数或 HTTP 日期解析 Retry-After；本地抖动退避只作为下限。
fn rate_limit_cooldown(retry_after: Option<&str>) -> Duration {
    let jitter = rand::random::<u64>() % ASTRALX_RATE_LIMIT_JITTER_RANGE_SECS;
    let local = Duration::from_secs(ASTRALX_RATE_LIMIT_COOLDOWN_BASE_SECS + jitter);
    let Some(value) = retry_after.map(str::trim) else {
        return local;
    };
    let requested = value
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
        .or_else(|| {
            let date = chrono::DateTime::parse_from_rfc2822(value).ok()?;
            (date.to_utc() - Utc::now()).to_std().ok()
        });
    requested
        .filter(|d| Instant::now().checked_add(*d).is_some())
        .unwrap_or_default()
        .max(local)
}

/// 单个市场的订阅集合与连接恢复参数。
struct AstralxChannel {
    feed: Arc<AstralxFeed>,
    url: String,
    instrument: InstrumentType,
    symbols: Vec<String>,
    backoff: Duration,
}

/// 维持租约内的单市场连接，任务终止时取消握手、订阅或退避等待。
pub(super) async fn run_astralx_feed(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    instrument: InstrumentType,
    feed: Arc<AstralxFeed>,
    mut shutdown: watch::Receiver<bool>,
) {
    if *shutdown.borrow() {
        return;
    }
    let url = match instrument {
        InstrumentType::Spot => cfg.spot_ws_url,
        InstrumentType::Perp => cfg.perp_ws_url,
    };
    let mut channel = AstralxChannel {
        feed,
        url,
        instrument,
        symbols,
        backoff: INITIAL_BACKOFF,
    };
    tokio::select! {
        biased;
        _ = shutdown.changed() => {}
        _ = channel.run() => {}
    }
}

impl AstralxChannel {
    /// 单市场循环重连。只有明确的币对拒绝才缩小订阅集合，普通断线保留原集合。
    async fn run(&mut self) {
        if self.feed.api_key().is_none() {
            sleep(Duration::from_millis(ASTRALX_INITIAL_KEY_SYNC_WAIT_MS)).await;
        }
        while !self.symbols.is_empty() {
            match self.run_session().await {
                Ok(rejected) => {
                    self.symbols.retain(|s| *s != rejected);
                    info!(instrument = %self.instrument, symbol = %rejected, "AstralX 订阅返回 500015，本轮跳过该币对");
                }
                Err(err) => self.wait_after_error(err).await,
            }
        }
    }

    /// 依据握手状态码选择重试方式。429 已在共享握手入口设置截止时间。
    async fn wait_after_error(&mut self, err: anyhow::Error) {
        self.feed.store.record_feed_error(
            ExchangeId::Astralx,
            format!("{} WS: {}", self.instrument, err),
        );
        let delay = match err.downcast_ref::<WsError>() {
            Some(WsError::Http(response)) => match response.status() {
                StatusCode::TOO_MANY_REQUESTS => return,
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                    Duration::from_secs(ASTRALX_AUTH_FAIL_COOLDOWN_SECS)
                }
                _ => self.backoff,
            },
            _ => self.backoff,
        };
        warn!(
            instrument = %self.instrument,
            error = %err,
            retry_secs = delay.as_secs(),
            "AstralX 行情中断，等待重连"
        );
        sleep(delay).await;
        self.backoff = (self.backoff * 2).min(MAX_BACKOFF);
    }

    /// 完成单次订阅并接收行情；返回被明确拒绝的统一币对，传输错误单独上报。
    async fn run_session(&mut self) -> Result<String> {
        let mut ws = self.feed.connect(&self.url, self.instrument).await?;
        for symbol in &self.symbols {
            let ex_sym = to_exchange_symbol(ExchangeId::Astralx, symbol, self.instrument);
            match self.subscribe(&mut ws, &ex_sym).await? {
                Subscription::Rejected => {
                    if let Some(catalog) = &self.feed.catalog {
                        catalog.mark_pair_unlisted(ExchangeId::Astralx, symbol, self.instrument);
                    }
                    return Ok(symbol.clone());
                }
                // 缺少标识的 500015 可能是延迟回执，仅本轮避开，避免永久污染上架目录。
                Subscription::UnidentifiedRejection => return Ok(symbol.clone()),
                Subscription::Accepted | Subscription::Unconfirmed => {}
            }
        }
        info!(instrument = %self.instrument, requested_pairs = self.symbols.len(), "AstralX 已发送行情订阅");
        let started = Instant::now();
        let mut ping = tokio::time::interval(PING_INTERVAL);
        ping.tick().await;
        loop {
            tokio::select! {
                _ = ping.tick() => {
                    let fresh = self.has_recent_depth();
                    if fresh {
                        self.backoff = INITIAL_BACKOFF;
                    } else if started.elapsed() >= DEPTH_TIMEOUT {
                        anyhow::bail!("AstralX 全部订阅盘口持续未刷新");
                    }
                    let msg = json!({ "ping": Utc::now().timestamp_millis() });
                    timeout(PING_INTERVAL, ws.send(Message::Text(msg.to_string()))).await??;
                }
                msg = ws.next() => {
                    let frame = msg.ok_or_else(|| anyhow::anyhow!("AstralX WS stream closed"))??;
                    self.handle_frame(&mut ws, frame).await?;
                }
            }
        }
    }

    /// 只检查本市场的实时盘口，心跳、资金费率及另一市场的行情均不能延长有效期。
    fn has_recent_depth(&self) -> bool {
        self.symbols.iter().any(|symbol| {
            self.feed.store.has_fresh_live_book(
                ExchangeId::Astralx,
                symbol,
                self.instrument,
                DEPTH_TIMEOUT.as_millis() as i64,
            )
        })
    }

    /// 串行提交深度订阅，等待期间继续消费已订阅币对的行情。
    async fn subscribe(&self, ws: &mut AstralxWsStream, symbol: &str) -> Result<Subscription> {
        let id = format!("depth_{symbol}");
        let depth = json!({
            "id": id, "topic": "depth_full", "event": "sub",
            "symbol": symbol, "params": { "binary": false, "scale": 1 }
        });
        timeout(SUB_ACK_TIMEOUT, ws.send(Message::Text(depth.to_string()))).await??;
        let mut outcome = Subscription::Unconfirmed;
        let deadline = Instant::now() + SUB_ACK_TIMEOUT;
        while Instant::now() < deadline {
            let Ok(msg) = tokio::time::timeout_at(deadline, ws.next()).await else {
                break;
            };
            let frame = msg.ok_or_else(|| anyhow::anyhow!("AstralX WS stream closed"))??;
            if let Message::Text(text) = &frame {
                match inspect_sub_ack_frame(text, &id, symbol) {
                    Some(Subscription::Accepted) => {
                        outcome = Subscription::Accepted;
                        break;
                    }
                    Some(rejection) => return Ok(rejection),
                    None => {}
                }
            }
            self.handle_frame(ws, frame).await?;
        }
        if self.instrument == InstrumentType::Perp {
            let fee = json!({
                "id": format!("fundRate_{symbol}"), "topic": "feeRate", "event": "sub",
                "symbol": symbol, "params": { "binary": false }
            });
            timeout(SUB_ACK_TIMEOUT, ws.send(Message::Text(fee.to_string()))).await??;
        }
        Ok(outcome)
    }

    /// 处理订阅与推流阶段共用的帧，关闭帧一律作为连接错误处理。
    async fn handle_frame(&self, ws: &mut AstralxWsStream, frame: Message) -> Result<()> {
        let reply = match frame {
            Message::Close(_) => anyhow::bail!("AstralX WS server closed connection"),
            Message::Ping(payload) => Some(Message::Pong(payload)),
            Message::Text(text) => dispatch_astralx_text_frame(
                &text,
                &self.symbols,
                self.instrument,
                &self.feed.sequence,
                &self.feed.store,
            )
            .map(|ts| Message::Text(json!({ "pong": ts }).to_string())),
            Message::Pong(_) => None,
            _ => return Ok(()),
        };
        self.feed.store.record_ws_heartbeat(
            ExchangeId::Astralx,
            self.instrument,
            Utc::now().timestamp_millis(),
        );
        if let Some(msg) = reply {
            timeout(PING_INTERVAL, ws.send(msg)).await??;
        }
        Ok(())
    }
}

/// 单个深度订阅的处理结果。
#[derive(PartialEq, Debug)]
enum Subscription {
    Accepted,
    Unconfirmed,
    Rejected,
    UnidentifiedRejection,
}

/// 匹配当前深度订阅，忽略其他币对及资金费率的延迟回执。
fn inspect_sub_ack_frame(text: &str, expected_id: &str, symbol: &str) -> Option<Subscription> {
    let val = serde_json::from_str::<Value>(text).ok()?;
    let id = val["id"].as_str().filter(|v| !v.is_empty());
    let pair = val["symbol"].as_str().filter(|v| !v.is_empty());
    let other_subscription =
        id.is_some_and(|v| v != expected_id) || pair.is_some_and(|v| v != symbol);
    if other_subscription || val["topic"] == "feeRate" {
        return None;
    }
    let code = val.get("code").map(|v| match v.as_str() {
        Some(s) => s.to_owned(),
        None => v.to_string(),
    });
    if code.as_deref() == Some(INVALID_SYMBOL) {
        if id.is_none() && pair.is_none() {
            return Some(Subscription::UnidentifiedRejection);
        }
        return Some(Subscription::Rejected);
    }
    let success = matches!(code.as_deref(), None | Some("0"));
    let matched = val["event"] == "sub" && id == Some(expected_id);
    (success && matched).then_some(Subscription::Accepted)
}

#[cfg(test)]
mod tests;
