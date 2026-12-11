use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use serde_json::value::RawValue;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::connect_low_latency_ws;
use crate::market::store::{BboUpdate, MarketStore};
use crate::types::{
    to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick, InstrumentType, OrderBookSnapshot,
    PriceLevel,
};

const BYBIT_INITIAL_BACKOFF_SECS: u64 = 3;
const BYBIT_MAX_BACKOFF_SECS: u64 = 60;
const BYBIT_PING_INTERVAL_SECS: u64 = 20;
const BYBIT_EXPORT_DEPTH: usize = 5;

/// 本地维护的 Bybit V5 增量订单簿镜像（用于 `orderbook.50` 快照与增量合并）。
#[derive(Default)]
pub struct LocalBybitBook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    seq: u64,
}

impl LocalBybitBook {
    fn apply(&mut self, msg_type: &str, bids: &[[&str; 2]], asks: &[[&str; 2]], seq: u64) {
        if msg_type == "snapshot" {
            self.bids.clear();
            self.asks.clear();
        }
        for pair in bids {
            if let (Ok(p), Ok(q)) = (Decimal::from_str(pair[0]), Decimal::from_str(pair[1])) {
                if q.is_zero() {
                    self.bids.remove(&p);
                } else if p > Decimal::ZERO {
                    self.bids.insert(p, q);
                }
            }
        }
        for pair in asks {
            if let (Ok(p), Ok(q)) = (Decimal::from_str(pair[0]), Decimal::from_str(pair[1])) {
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
struct BybitEnvelopeBorrowed<'a> {
    #[serde(default)]
    success: Option<bool>,
    #[serde(borrow, default)]
    ret_msg: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    topic: Option<&'a str>,
    #[serde(borrow, rename = "type", default)]
    msg_type: &'a str,
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

#[derive(Debug, Deserialize)]
struct BybitOrderbookBorrowed<'a> {
    #[serde(borrow, rename = "s")]
    symbol: &'a str,
    #[serde(borrow, rename = "b", default)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow, rename = "a", default)]
    asks: Vec<[&'a str; 2]>,
    #[serde(default)]
    seq: u64,
}

#[derive(Debug, Deserialize)]
struct BybitTickerBorrowed<'a> {
    #[serde(borrow)]
    symbol: &'a str,
    #[serde(borrow, rename = "fundingRate", default)]
    funding_rate: Option<&'a str>,
    #[serde(borrow, rename = "markPrice", default)]
    mark_price: Option<&'a str>,
    #[serde(borrow, rename = "indexPrice", default)]
    index_price: Option<&'a str>,
    #[serde(borrow, rename = "nextFundingTime", default)]
    next_funding_time: Option<&'a str>,
}

/// 预构建 Bybit 交易对符号到系统标准交易对名的 `O(1)` 映射表。
pub fn build_bybit_symbol_lookup(
    symbols: &[String],
    instrument: InstrumentType,
) -> HashMap<String, String> {
    let mut map = HashMap::with_capacity(symbols.len());
    for sym in symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Bybit, sym, instrument);
        map.insert(ex_sym, sym.clone());
    }
    map
}

/// Bybit 单帧解析上下文（收敛市场类型、映射表、存储与时间戳入参）。
pub struct BybitIngestContext<'a> {
    pub instrument: InstrumentType,
    pub symbol_map: &'a HashMap<String, String>,
    pub store: &'a MarketStore,
    pub now_ms: i64,
}

/// 零拷贝解析单帧 Bybit V5 推送报文（支持免 VIP `10ms` `orderbook.1`、`orderbook.50` 与 `tickers`）。
pub fn ingest_bybit_ws_frame(
    text: &str,
    ctx: &BybitIngestContext<'_>,
    books: &mut HashMap<String, LocalBybitBook>,
) -> bool {
    let Ok(env) = serde_json::from_str::<BybitEnvelopeBorrowed<'_>>(text) else {
        return false;
    };
    if env.success == Some(false) {
        log_bybit_sub_rejection(ctx.instrument, env.ret_msg.as_deref().unwrap_or("unknown"));
        return false;
    }
    let (Some(topic), Some(data)) = (env.topic, env.data) else {
        return false;
    };
    if topic.starts_with("orderbook.1.") {
        return apply_bybit_l1_bbo(data.get(), ctx);
    }
    if topic.starts_with("orderbook.") {
        return apply_bybit_l50_book(data.get(), env.msg_type, ctx, books);
    }
    if topic.starts_with("tickers.") && ctx.instrument == InstrumentType::Perp {
        return apply_bybit_ticker(data.get(), ctx);
    }
    false
}

fn log_bybit_sub_rejection(instrument: InstrumentType, msg: &str) {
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
}

fn apply_bybit_l1_bbo(raw_json: &str, ctx: &BybitIngestContext<'_>) -> bool {
    let Ok(ob) = serde_json::from_str::<BybitOrderbookBorrowed<'_>>(raw_json) else {
        return false;
    };
    let (Some(symbol), Some(b0), Some(a0)) = (
        ctx.symbol_map.get(ob.symbol),
        ob.bids.first(),
        ob.asks.first(),
    ) else {
        return false;
    };
    let (Ok(bid_p), Ok(bid_q), Ok(ask_p), Ok(ask_q)) = (
        Decimal::from_str(b0[0]),
        Decimal::from_str(b0[1]),
        Decimal::from_str(a0[0]),
        Decimal::from_str(a0[1]),
    ) else {
        return false;
    };
    ctx.store.update_bbo(BboUpdate {
        exchange: ExchangeId::Bybit,
        symbol,
        instrument: ctx.instrument,
        best_bid: PriceLevel::new(bid_p, bid_q),
        best_ask: PriceLevel::new(ask_p, ask_q),
        timestamp_ms: ctx.now_ms,
        sequence: ob.seq,
    });
    true
}

fn apply_bybit_l50_book(
    raw_json: &str,
    msg_type: &str,
    ctx: &BybitIngestContext<'_>,
    books: &mut HashMap<String, LocalBybitBook>,
) -> bool {
    let Ok(ob) = serde_json::from_str::<BybitOrderbookBorrowed<'_>>(raw_json) else {
        return false;
    };
    let Some(symbol) = ctx.symbol_map.get(ob.symbol) else {
        return false;
    };
    let entry = books.entry(symbol.clone()).or_default();
    entry.apply(msg_type, &ob.bids, &ob.asks, ob.seq);
    let (bids, asks) = entry.top_levels(BYBIT_EXPORT_DEPTH);
    if bids.is_empty() || asks.is_empty() {
        return false;
    }
    ctx.store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Bybit,
        symbol: symbol.clone(),
        instrument: ctx.instrument,
        bids,
        asks,
        timestamp_ms: ctx.now_ms,
        sequence: entry.seq,
        source: FeedSource::LiveWs,
    });
    true
}

fn apply_bybit_ticker(raw_json: &str, ctx: &BybitIngestContext<'_>) -> bool {
    let Ok(tk) = serde_json::from_str::<BybitTickerBorrowed<'_>>(raw_json) else {
        return false;
    };
    let (Some(symbol), Some(rate_str)) = (ctx.symbol_map.get(tk.symbol), tk.funding_rate) else {
        return false;
    };
    let Ok(rate) = Decimal::from_str(rate_str) else {
        return false;
    };
    let mark = tk
        .mark_price
        .and_then(|v| Decimal::from_str(v).ok())
        .unwrap_or(Decimal::ZERO);
    let index = tk
        .index_price
        .and_then(|v| Decimal::from_str(v).ok())
        .unwrap_or(mark);
    let next_ft = tk
        .next_funding_time
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);
    ctx.store.update_funding(FundingRateTick {
        exchange: ExchangeId::Bybit,
        symbol: symbol.clone(),
        funding_rate: rate,
        mark_price: mark,
        index_price: index,
        next_funding_time_ms: next_ft,
        timestamp_ms: ctx.now_ms,
        source: FeedSource::LiveWs,
    });
    true
}

struct BybitSessionSpec<'a> {
    url: &'a str,
    symbols: &'a [String],
    instrument: InstrumentType,
    symbol_map: &'a HashMap<String, String>,
}

/// 启动 Bybit V5 低延迟公开行情流：同时订阅免 VIP `10ms` `orderbook.1` 顶层快照与 `orderbook.50` 深度。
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
    let symbol_map = build_bybit_symbol_lookup(&symbols, instrument);
    let spec = BybitSessionSpec {
        url: &url,
        symbols: &symbols,
        instrument,
        symbol_map: &symbol_map,
    };

    let mut backoff_secs = BYBIT_INITIAL_BACKOFF_SECS;
    loop {
        if *shutdown.borrow() {
            break;
        }
        match connect_bybit_once(&spec, &store, &mut shutdown).await {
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
                backoff_secs = (backoff_secs * 2).min(BYBIT_MAX_BACKOFF_SECS);
            }
        }
    }
}

async fn connect_bybit_once(
    spec: &BybitSessionSpec<'_>,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_low_latency_ws(spec.url).await?;
    info!(
        instrument = %spec.instrument,
        pairs = spec.symbols.len(),
        "Connected to Bybit V5 low-latency WebSocket (TCP_NODELAY + 10ms orderbook.1 + orderbook.50)"
    );

    // 逐币对独立发送订阅帧，避免单个未上市交叉币对导致整批订阅失败
    for sym in spec.symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Bybit, sym, spec.instrument);
        let mut sub_args = vec![
            format!("orderbook.1.{}", ex_sym),
            format!("orderbook.50.{}", ex_sym),
        ];
        if spec.instrument == InstrumentType::Perp {
            sub_args.push(format!("tickers.{}", ex_sym));
        }
        ws.send(Message::Text(
            json!({ "op": "subscribe", "args": sub_args }).to_string(),
        ))
        .await?;
    }

    let mut books: HashMap<String, LocalBybitBook> = HashMap::with_capacity(spec.symbols.len());
    let mut ping_interval = tokio::time::interval(Duration::from_secs(BYBIT_PING_INTERVAL_SECS));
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
                        let ctx = BybitIngestContext {
                            instrument: spec.instrument,
                            symbol_map: spec.symbol_map,
                            store,
                            now_ms: Utc::now().timestamp_millis(),
                        };
                        let _ = ingest_bybit_ws_frame(&text, &ctx, &mut books);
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
