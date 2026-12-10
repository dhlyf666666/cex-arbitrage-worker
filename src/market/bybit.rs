use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::watch;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::store::MarketStore;
use crate::types::{
    normalize_exchange_symbol, to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick,
    InstrumentType, OrderBookSnapshot, PriceLevel,
};

#[derive(Default)]
struct LocalBybitBook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    seq: u64,
}

impl LocalBybitBook {
    fn apply(&mut self, msg_type: &str, bids: &[[String; 2]], asks: &[[String; 2]], seq: u64) {
        if msg_type == "snapshot" {
            self.bids.clear();
            self.asks.clear();
        }
        for pair in bids {
            if let (Ok(p), Ok(q)) = (Decimal::from_str(&pair[0]), Decimal::from_str(&pair[1])) {
                if q.is_zero() {
                    self.bids.remove(&p);
                } else if p > Decimal::ZERO {
                    self.bids.insert(p, q);
                }
            }
        }
        for pair in asks {
            if let (Ok(p), Ok(q)) = (Decimal::from_str(&pair[0]), Decimal::from_str(&pair[1])) {
                if q.is_zero() {
                    self.asks.remove(&p);
                } else if p > Decimal::ZERO {
                    self.asks.insert(p, q);
                }
            }
        }
        self.seq = seq;
    }

    fn top_levels(&self, depth: usize) -> (Vec<PriceLevel>, Vec<PriceLevel>) {
        let bids = self
            .bids
            .iter()
            .rev()
            .take(depth)
            .map(|(&price, &quantity)| PriceLevel { price, quantity })
            .collect();
        let asks = self
            .asks
            .iter()
            .take(depth)
            .map(|(&price, &quantity)| PriceLevel { price, quantity })
            .collect();
        (bids, asks)
    }
}

#[derive(Debug, Deserialize)]
struct BybitEnvelope {
    #[serde(default)]
    success: Option<bool>,
    #[serde(default)]
    ret_msg: Option<String>,
    topic: Option<String>,
    #[serde(rename = "type", default)]
    msg_type: String,
    data: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct BybitOrderbookData {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "b", default)]
    bids: Vec<[String; 2]>,
    #[serde(rename = "a", default)]
    asks: Vec<[String; 2]>,
    #[serde(default)]
    seq: u64,
}

#[derive(Debug, Deserialize)]
struct BybitTickerData {
    symbol: String,
    #[serde(rename = "fundingRate")]
    funding_rate: Option<String>,
    #[serde(rename = "markPrice")]
    mark_price: Option<String>,
    #[serde(rename = "indexPrice")]
    index_price: Option<String>,
    #[serde(rename = "nextFundingTime")]
    next_funding_time: Option<String>,
}

pub async fn run_bybit_feed(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    instrument: InstrumentType,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    let url = match instrument {
        InstrumentType::Spot => cfg.spot_ws_url.clone(),
        InstrumentType::Perp => cfg.perp_ws_url.clone(),
    };

    let mut backoff_secs = 3u64;
    loop {
        if *shutdown.borrow() {
            break;
        }
        match connect_bybit_once(&url, &symbols, instrument, &store, &mut shutdown).await {
            Ok(()) => break,
            Err(err) => {
                let err_str = err.to_string();
                store.record_feed_error(
                    ExchangeId::Bybit,
                    format!("{} WS: {}", instrument, err_str),
                );
                warn!(
                    exchange = "bybit",
                    instrument = %instrument,
                    error = %err_str,
                    retry_secs = backoff_secs,
                    "Bybit 行情 WebSocket 连接中断，准备自动重连"
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(60);
            }
        }
    }
}

async fn connect_bybit_once(
    url: &str,
    symbols: &[String],
    instrument: InstrumentType,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_async(url).await?;
    info!(
        "Connected to Bybit V5 {} WebSocket ({} pairs)",
        instrument,
        symbols.len()
    );

    // 逐币对独立发送订阅帧，避免单个未上市交叉币对（如 SOLETH）导致整批订阅失败并卡死盘口快照
    for s in symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Bybit, s, instrument);
        let mut sub_args = vec![format!("orderbook.50.{}", ex_sym)];
        if instrument == InstrumentType::Perp {
            sub_args.push(format!("tickers.{}", ex_sym));
        }
        ws.send(Message::Text(
            json!({ "op": "subscribe", "args": sub_args }).to_string(),
        ))
        .await?;
    }

    let mut books: HashMap<String, LocalBybitBook> = HashMap::new();
    let mut ping_interval = tokio::time::interval(Duration::from_secs(20));
    ping_interval.tick().await;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = ping_interval.tick() => {
                ws.send(Message::Text(json!({"op": "ping"}).to_string())).await?;
            }
            msg = ws.next() => {
                let Some(msg) = msg else {
                    anyhow::bail!("Bybit WS stream closed");
                };
                match msg? {
                    Message::Text(text) => {
                        if let Ok(env) = serde_json::from_str::<BybitEnvelope>(&text) {
                            if env.success == Some(false) {
                                let msg = env.ret_msg.unwrap_or_else(|| "unknown".to_string());
                                if msg.contains("Invalid symbol") {
                                    info!(
                                        exchange = "bybit",
                                        instrument = %instrument,
                                        detail = %msg,
                                        "Bybit 跳过该市场未上市的交叉币对订阅"
                                    );
                                } else {
                                    warn!(
                                        exchange = "bybit",
                                        instrument = %instrument,
                                        ret_msg = %msg,
                                        "Bybit WS 订阅指令返回错误"
                                    );
                                }
                                continue;
                            }
                            let (Some(topic), Some(data)) = (env.topic, env.data) else {
                                continue;
                            };
                            if topic.starts_with("orderbook.") {
                                if let Ok(ob) = serde_json::from_value::<BybitOrderbookData>(data) {
                                    if let Some(symbol) = normalize_exchange_symbol(&ob.symbol, symbols) {
                                        let entry = books.entry(symbol.clone()).or_default();
                                        entry.apply(&env.msg_type, &ob.bids, &ob.asks, ob.seq);
                                        let (bids, asks) = entry.top_levels(5);
                                        if !bids.is_empty() && !asks.is_empty() {
                                            store.update_book(OrderBookSnapshot {
                                                exchange: ExchangeId::Bybit,
                                                symbol,
                                                instrument,
                                                bids,
                                                asks,
                                                timestamp_ms: Utc::now().timestamp_millis(),
                                                sequence: entry.seq,
                                                source: FeedSource::LiveWs,
                                            });
                                        }
                                    }
                                }
                            } else if topic.starts_with("tickers.") && instrument == InstrumentType::Perp {
                                if let Ok(tk) = serde_json::from_value::<BybitTickerData>(data) {
                                    if let Some(symbol) = normalize_exchange_symbol(&tk.symbol, symbols) {
                                        if let Some(rate_str) = tk.funding_rate {
                                            if let Ok(rate) = Decimal::from_str(&rate_str) {
                                                let mark = tk
                                                    .mark_price
                                                    .as_deref()
                                                    .and_then(|v| Decimal::from_str(v).ok())
                                                    .unwrap_or(Decimal::ZERO);
                                                let index = tk
                                                    .index_price
                                                    .as_deref()
                                                    .and_then(|v| Decimal::from_str(v).ok())
                                                    .unwrap_or(mark);
                                                let next_ft = tk
                                                    .next_funding_time
                                                    .as_deref()
                                                    .and_then(|v| v.parse::<i64>().ok())
                                                    .unwrap_or(0);
                                                store.update_funding(FundingRateTick {
                                                    exchange: ExchangeId::Bybit,
                                                    symbol,
                                                    funding_rate: rate,
                                                    mark_price: mark,
                                                    index_price: index,
                                                    next_funding_time_ms: next_ft,
                                                    timestamp_ms: Utc::now().timestamp_millis(),
                                                    source: FeedSource::LiveWs,
                                                });
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Message::Ping(payload) => {
                        ws.send(Message::Pong(payload)).await?;
                    }
                    Message::Close(_) => anyhow::bail!("Bybit WS server sent close"),
                    _ => {}
                }
            }
        }
    }
}
