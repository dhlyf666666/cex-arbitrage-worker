use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::de::{IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::json;
use serde_json::value::RawValue;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::connect_low_latency_ws;
use crate::market::store::{BboUpdate, MarketStore};
use crate::types::{
    split_symbol, to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick, InstrumentType,
    OrderBookSnapshot, PriceLevel,
};

const OKX_INITIAL_BACKOFF_SECS: u64 = 2;
const OKX_MAX_BACKOFF_SECS: u64 = 30;
const OKX_PING_INTERVAL_SECS: u64 = 20;

/// 预构建的 OKX `instId` 常量元数据，实现热路径 `O(1)` 币对定位与张数换算。
#[derive(Debug, Clone)]
pub struct OkxInstrumentMeta {
    pub symbol: String,
    pub instrument: InstrumentType,
    pub qty_multiplier: Decimal,
}

#[derive(Debug, Deserialize)]
struct OkxPushEnvelopeBorrowed<'a> {
    #[serde(borrow)]
    arg: Option<OkxArgBorrowed<'a>>,
    #[serde(borrow)]
    data: Option<Vec<&'a RawValue>>,
}

#[derive(Debug, Deserialize)]
struct OkxArgBorrowed<'a> {
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow, rename = "instId")]
    inst_id: &'a str,
}

/// 零拷贝读取 OKX 档位数组前两项 `["price", "qty", ...]` 并自动忽略后续订单数附加列。
#[derive(Debug, Clone, Copy)]
struct OkxBorrowedLevel<'a> {
    price: &'a str,
    qty: &'a str,
}

impl<'de: 'a, 'a> Deserialize<'de> for OkxBorrowedLevel<'a> {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct LevelVisitor;

        impl<'de> Visitor<'de> for LevelVisitor {
            type Value = OkxBorrowedLevel<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an OKX price level array starting with [price, qty, ...]")
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let price: &'de str = seq
                    .next_element()?
                    .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
                let qty: &'de str = seq
                    .next_element()?
                    .ok_or_else(|| serde::de::Error::invalid_length(1, &self))?;
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(OkxBorrowedLevel { price, qty })
            }
        }

        deserializer.deserialize_seq(LevelVisitor)
    }
}

#[derive(Debug, Deserialize)]
struct OkxBookDataBorrowed<'a> {
    #[serde(borrow, default)]
    asks: Vec<OkxBorrowedLevel<'a>>,
    #[serde(borrow, default)]
    bids: Vec<OkxBorrowedLevel<'a>>,
    #[serde(rename = "seqId", default)]
    seq_id: i64,
}

#[derive(Debug, Deserialize)]
struct OkxFundingDataBorrowed<'a> {
    #[serde(borrow, rename = "fundingRate")]
    funding_rate: &'a str,
    #[serde(borrow, rename = "fundingTime", default)]
    funding_time: &'a str,
}

/// OKX U 本位永续合约每张面值（`ctVal`）换算系数。
pub fn okx_swap_contract_multiplier(symbol: &str) -> Decimal {
    let (base, _) = split_symbol(symbol).unwrap_or((symbol, "USDT"));
    match base {
        "BTC" => dec!(0.01),
        "ETH" => dec!(0.1),
        "SOL" => dec!(1.0),
        _ => dec!(1.0),
    }
}

/// 预构建 OKX `instId` 到标准币对、市场类型与张数乘数的 `O(1)` 映射表。
pub fn build_okx_inst_lookup(
    spot_symbols: &[String],
    perp_symbols: &[String],
) -> HashMap<String, OkxInstrumentMeta> {
    let mut map = HashMap::with_capacity(spot_symbols.len() + perp_symbols.len());
    for sym in spot_symbols {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, sym, InstrumentType::Spot);
        map.insert(
            inst_id,
            OkxInstrumentMeta {
                symbol: sym.clone(),
                instrument: InstrumentType::Spot,
                qty_multiplier: dec!(1),
            },
        );
    }
    for sym in perp_symbols {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, sym, InstrumentType::Perp);
        map.insert(
            inst_id,
            OkxInstrumentMeta {
                symbol: sym.clone(),
                instrument: InstrumentType::Perp,
                qty_multiplier: okx_swap_contract_multiplier(sym),
            },
        );
    }
    map
}

fn parse_okx_borrowed_levels(
    raw: &[OkxBorrowedLevel<'_>],
    qty_multiplier: Decimal,
) -> Vec<PriceLevel> {
    raw.iter()
        .filter_map(|row| {
            let price = Decimal::from_str(row.price).ok()?;
            let raw_qty = Decimal::from_str(row.qty).ok()?;
            let quantity = raw_qty * qty_multiplier;
            if price > Decimal::ZERO && quantity > Decimal::ZERO {
                Some(PriceLevel { price, quantity })
            } else {
                None
            }
        })
        .collect()
}

/// 零拷贝解析单帧 OKX V5 推送报文（支持免 VIP 的 `10ms` `bbo-tbt`、`books5` 与 `funding-rate`）。
pub fn ingest_okx_ws_frame(
    text: &str,
    inst_map: &HashMap<String, OkxInstrumentMeta>,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    if text == "pong" {
        return false;
    }
    let Ok(env) = serde_json::from_str::<OkxPushEnvelopeBorrowed<'_>>(text) else {
        return false;
    };
    let (Some(arg), Some(data_list)) = (env.arg, env.data) else {
        return false;
    };
    let Some(first) = data_list.first() else {
        return false;
    };
    let Some(meta) = inst_map.get(arg.inst_id) else {
        return false;
    };

    match arg.channel {
        "bbo-tbt" => apply_okx_bbo(first.get(), meta, store, now_ms),
        "books5" => apply_okx_books5(first.get(), meta, store, now_ms),
        "funding-rate" => apply_okx_funding(first.get(), meta, store, now_ms),
        _ => false,
    }
}

fn apply_okx_bbo(
    raw_json: &str,
    meta: &OkxInstrumentMeta,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(book) = serde_json::from_str::<OkxBookDataBorrowed<'_>>(raw_json) else {
        return false;
    };
    let (Some(b0), Some(a0)) = (book.bids.first(), book.asks.first()) else {
        return false;
    };
    let (Ok(bid_p), Ok(bid_q), Ok(ask_p), Ok(ask_q)) = (
        Decimal::from_str(b0.price),
        Decimal::from_str(b0.qty),
        Decimal::from_str(a0.price),
        Decimal::from_str(a0.qty),
    ) else {
        return false;
    };
    store.update_bbo(BboUpdate {
        exchange: ExchangeId::Okx,
        symbol: &meta.symbol,
        instrument: meta.instrument,
        best_bid: PriceLevel::new(bid_p, bid_q * meta.qty_multiplier),
        best_ask: PriceLevel::new(ask_p, ask_q * meta.qty_multiplier),
        timestamp_ms: now_ms,
        sequence: book.seq_id.max(0) as u64,
    });
    true
}

fn apply_okx_books5(
    raw_json: &str,
    meta: &OkxInstrumentMeta,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(book) = serde_json::from_str::<OkxBookDataBorrowed<'_>>(raw_json) else {
        return false;
    };
    let mut bids = parse_okx_borrowed_levels(&book.bids, meta.qty_multiplier);
    let mut asks = parse_okx_borrowed_levels(&book.asks, meta.qty_multiplier);
    if bids.is_empty() || asks.is_empty() {
        return false;
    }
    bids.sort_by_key(|a| std::cmp::Reverse(a.price));
    asks.sort_by_key(|a| a.price);
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Okx,
        symbol: meta.symbol.clone(),
        instrument: meta.instrument,
        bids,
        asks,
        timestamp_ms: now_ms,
        sequence: book.seq_id.max(0) as u64,
        source: FeedSource::LiveWs,
    });
    true
}

fn apply_okx_funding(
    raw_json: &str,
    meta: &OkxInstrumentMeta,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(fd) = serde_json::from_str::<OkxFundingDataBorrowed<'_>>(raw_json) else {
        return false;
    };
    let Ok(rate) = Decimal::from_str(fd.funding_rate) else {
        return false;
    };
    let next_ft = fd.funding_time.parse::<i64>().unwrap_or(0);
    let ref_spot = store
        .get_book(ExchangeId::Okx, &meta.symbol, InstrumentType::Spot)
        .and_then(|b| b.mid_price())
        .unwrap_or(dec!(0));
    let ref_perp = store
        .get_book(ExchangeId::Okx, &meta.symbol, InstrumentType::Perp)
        .and_then(|b| b.mid_price())
        .unwrap_or(ref_spot);

    store.update_funding(FundingRateTick {
        exchange: ExchangeId::Okx,
        symbol: meta.symbol.clone(),
        funding_rate: rate,
        mark_price: ref_perp,
        index_price: ref_spot,
        next_funding_time_ms: next_ft,
        timestamp_ms: now_ms,
        source: FeedSource::LiveWs,
    });
    true
}

/// 单次 OKX WebSocket 会话订阅规格（收敛多参数，保持函数入参 `<= 5` 个）。
struct OkxSessionSpec<'a> {
    url: &'a str,
    spot_symbols: &'a [String],
    perp_symbols: &'a [String],
    inst_map: &'a HashMap<String, OkxInstrumentMeta>,
}

/// 启动 OKX V5 公开低延迟行情流：同时订阅免 VIP 的 `10ms` `bbo-tbt` 逐笔顶层盘口与 `books5` 深度。
pub async fn run_okx_feed(
    cfg: ExchangeEndpointConfig,
    spot_symbols: Vec<String>,
    perp_symbols: Vec<String>,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    let inst_map = build_okx_inst_lookup(&spot_symbols, &perp_symbols);
    let spec = OkxSessionSpec {
        url: &cfg.spot_ws_url,
        spot_symbols: &spot_symbols,
        perp_symbols: &perp_symbols,
        inst_map: &inst_map,
    };
    let mut backoff_secs = OKX_INITIAL_BACKOFF_SECS;
    loop {
        if *shutdown.borrow() {
            break;
        }
        match connect_okx_once(&spec, &store, &mut shutdown).await {
            Ok(()) => break,
            Err(err) => {
                let err_str = err.to_string();
                store.record_feed_error(ExchangeId::Okx, format!("Public WS: {}", err_str));
                warn!(
                    exchange = "okx",
                    error = %err_str,
                    retry_secs = backoff_secs,
                    "OKX 行情 WebSocket 连接中断，准备自动重连"
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(OKX_MAX_BACKOFF_SECS);
            }
        }
    }
}

async fn connect_okx_once(
    spec: &OkxSessionSpec<'_>,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_low_latency_ws(spec.url).await?;
    info!(
        spot = spec.spot_symbols.len(),
        perp = spec.perp_symbols.len(),
        "Connected to OKX V5 low-latency WebSocket (TCP_NODELAY + 10ms bbo-tbt + books5)"
    );

    let sub_args = build_okx_subscription_args(spec.spot_symbols, spec.perp_symbols);
    ws.send(Message::Text(
        json!({ "op": "subscribe", "args": sub_args }).to_string(),
    ))
    .await?;

    let mut ping_interval = tokio::time::interval(Duration::from_secs(OKX_PING_INTERVAL_SECS));
    ping_interval.tick().await;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = ping_interval.tick() => {
                ws.send(Message::Text("ping".to_string())).await?;
            }
            msg = ws.next() => {
                let Some(msg) = msg else {
                    anyhow::bail!("OKX WS stream closed");
                };
                match msg? {
                    Message::Text(text) => {
                        let now_ms = Utc::now().timestamp_millis();
                        let _ = ingest_okx_ws_frame(&text, spec.inst_map, store, now_ms);
                    }
                    Message::Ping(payload) => {
                        ws.send(Message::Pong(payload)).await?;
                    }
                    Message::Close(_) => anyhow::bail!("OKX WS server sent close"),
                    _ => {}
                }
            }
        }
    }
}

fn build_okx_subscription_args(
    spot_symbols: &[String],
    perp_symbols: &[String],
) -> Vec<serde_json::Value> {
    let mut args = Vec::with_capacity(spot_symbols.len() * 2 + perp_symbols.len() * 3);
    for sym in spot_symbols {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, sym, InstrumentType::Spot);
        args.push(json!({ "channel": "bbo-tbt", "instId": inst_id }));
        args.push(json!({ "channel": "books5", "instId": inst_id }));
    }
    for sym in perp_symbols {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, sym, InstrumentType::Perp);
        args.push(json!({ "channel": "bbo-tbt", "instId": inst_id }));
        args.push(json!({ "channel": "books5", "instId": inst_id }));
        args.push(json!({ "channel": "funding-rate", "instId": inst_id }));
    }
    args
}
