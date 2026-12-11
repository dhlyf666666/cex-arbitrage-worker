use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::connect_low_latency_ws;
use crate::market::store::{BboUpdate, MarketStore};
use crate::types::{
    normalize_exchange_symbol, to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick,
    InstrumentType, OrderBookSnapshot, PriceLevel,
};

const SPOT_INITIAL_BACKOFF_SECS: u64 = 2;
const SPOT_MAX_BACKOFF_SECS: u64 = 30;
const PERP_INITIAL_BACKOFF_SECS: u64 = 3;
const PERP_MAX_BACKOFF_SECS: u64 = 60;
const FUNDING_POLL_INTERVAL_SECS: u64 = 20;
const FUNDING_FRESHNESS_MAX_AGE_MS: i64 = 18_000;

/// 零拷贝复合流行情外层信封：直接借用原始 WebSocket 文本切片，消除 `serde_json::Value` 树分配。
#[derive(Debug, Deserialize)]
struct CombinedStreamBorrowed<'a> {
    #[serde(borrow)]
    stream: &'a str,
    #[serde(borrow)]
    data: &'a RawValue,
}

/// 零拷贝 `0ms` 逐笔最优买卖盘（`@bookTicker`）载荷，兼容 Binance 现货与 U 本位永续合约。
#[derive(Debug, Deserialize)]
struct BookTickerBorrowed<'a> {
    #[serde(rename = "u", default)]
    update_id: u64,
    #[serde(borrow, rename = "b")]
    bid_px: &'a str,
    #[serde(borrow, rename = "B")]
    bid_qty: &'a str,
    #[serde(borrow, rename = "a")]
    ask_px: &'a str,
    #[serde(borrow, rename = "A")]
    ask_qty: &'a str,
}

#[derive(Debug, Deserialize)]
struct SpotDepthBorrowed<'a> {
    #[serde(rename = "lastUpdateId", default)]
    last_update_id: u64,
    #[serde(borrow, default)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a str; 2]>,
}

#[derive(Debug, Deserialize)]
struct FuturesDepthBorrowed<'a> {
    #[serde(rename = "u", default)]
    update_id: u64,
    #[serde(borrow, rename = "b", default)]
    bids: Vec<[&'a str; 2]>,
    #[serde(borrow, rename = "a", default)]
    asks: Vec<[&'a str; 2]>,
}

#[derive(Debug, Deserialize)]
struct FuturesMarkPriceBorrowed<'a> {
    #[serde(borrow, rename = "s")]
    symbol: &'a str,
    #[serde(borrow, rename = "p")]
    mark_price: &'a str,
    #[serde(borrow, rename = "i")]
    index_price: &'a str,
    #[serde(borrow, rename = "r")]
    funding_rate: &'a str,
    #[serde(rename = "T", default)]
    next_funding_time: i64,
}

#[derive(Debug, Deserialize)]
struct WorkerPremiumIndexItem {
    symbol: String,
    #[serde(rename = "markPrice")]
    mark_price: String,
    #[serde(rename = "indexPrice")]
    index_price: String,
    #[serde(rename = "lastFundingRate")]
    last_funding_rate: String,
    #[serde(rename = "nextFundingTime", default)]
    next_funding_time: i64,
}

fn build_combined_url(base_ws_url: &str, streams: &[String]) -> String {
    let trimmed = base_ws_url.trim_end_matches('/');
    let root = trimmed.strip_suffix("/ws").unwrap_or(trimmed);
    format!("{}/stream?streams={}", root, streams.join("/"))
}

/// 预构建交易所原始交易对名到系统标准交易对名的 `O(1)` 映射表，避免逐帧全表字符串匹配。
pub fn build_binance_symbol_lookup(
    symbols: &[String],
    instrument: InstrumentType,
) -> HashMap<String, String> {
    let mut map = HashMap::with_capacity(symbols.len() * 2);
    for sym in symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Binance, sym, instrument);
        map.insert(ex_sym.to_ascii_lowercase(), sym.clone());
        map.insert(ex_sym, sym.clone());
    }
    map
}

fn parse_borrowed_levels(raw: &[[&str; 2]]) -> Vec<PriceLevel> {
    raw.iter()
        .filter_map(|pair| {
            let price = Decimal::from_str(pair[0]).ok()?;
            let quantity = Decimal::from_str(pair[1]).ok()?;
            if price > Decimal::ZERO && quantity > Decimal::ZERO {
                Some(PriceLevel { price, quantity })
            } else {
                None
            }
        })
        .collect()
}

/// 零拷贝处理单帧 Binance 复合流行情文本并写入 `MarketStore`（同时支持 `@bookTicker`、`@depth5` 与 `markPrice`）。
pub fn ingest_binance_combined_frame(
    text: &str,
    instrument: InstrumentType,
    symbol_map: &HashMap<String, String>,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(wrapper) = serde_json::from_str::<CombinedStreamBorrowed<'_>>(text) else {
        return false;
    };
    if let Some(raw_sym) = wrapper.stream.strip_suffix("@bookTicker") {
        let Some(symbol) = symbol_map.get(raw_sym) else {
            return false;
        };
        return apply_binance_book_ticker(wrapper.data.get(), symbol, instrument, store, now_ms);
    }
    if wrapper.stream.contains("@depth5") {
        let raw_sym = wrapper.stream.split('@').next().unwrap_or("");
        let Some(symbol) = symbol_map.get(raw_sym) else {
            return false;
        };
        return apply_binance_depth(wrapper.data.get(), symbol, instrument, store, now_ms);
    }
    if instrument == InstrumentType::Perp && wrapper.stream.contains("markPrice") {
        return ingest_binance_mark_price(wrapper.data.get(), symbol_map, store, now_ms);
    }
    false
}

fn apply_binance_book_ticker(
    raw_json: &str,
    symbol: &str,
    instrument: InstrumentType,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let Ok(bt) = serde_json::from_str::<BookTickerBorrowed<'_>>(raw_json) else {
        return false;
    };
    let (Ok(bid_p), Ok(bid_q), Ok(ask_p), Ok(ask_q)) = (
        Decimal::from_str(bt.bid_px),
        Decimal::from_str(bt.bid_qty),
        Decimal::from_str(bt.ask_px),
        Decimal::from_str(bt.ask_qty),
    ) else {
        return false;
    };
    store.update_bbo(BboUpdate {
        exchange: ExchangeId::Binance,
        symbol,
        instrument,
        best_bid: PriceLevel::new(bid_p, bid_q),
        best_ask: PriceLevel::new(ask_p, ask_q),
        timestamp_ms: now_ms,
        sequence: bt.update_id,
    });
    true
}

fn apply_binance_depth(
    raw_json: &str,
    symbol: &str,
    instrument: InstrumentType,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let (mut bids, mut asks, seq) = match instrument {
        InstrumentType::Spot => {
            let Ok(d) = serde_json::from_str::<SpotDepthBorrowed<'_>>(raw_json) else {
                return false;
            };
            (
                parse_borrowed_levels(&d.bids),
                parse_borrowed_levels(&d.asks),
                d.last_update_id,
            )
        }
        InstrumentType::Perp => {
            let Ok(d) = serde_json::from_str::<FuturesDepthBorrowed<'_>>(raw_json) else {
                return false;
            };
            (
                parse_borrowed_levels(&d.bids),
                parse_borrowed_levels(&d.asks),
                d.update_id,
            )
        }
    };
    if bids.is_empty() || asks.is_empty() {
        return false;
    }
    bids.sort_by_key(|a| std::cmp::Reverse(a.price));
    asks.sort_by_key(|a| a.price);
    store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Binance,
        symbol: symbol.to_string(),
        instrument,
        bids,
        asks,
        timestamp_ms: now_ms,
        sequence: seq,
        source: FeedSource::LiveWs,
    });
    true
}

fn ingest_binance_mark_price(
    raw_json: &str,
    symbol_map: &HashMap<String, String>,
    store: &MarketStore,
    now_ms: i64,
) -> bool {
    let trimmed = raw_json.trim_start();
    let items: Vec<FuturesMarkPriceBorrowed<'_>> = if trimmed.starts_with('[') {
        serde_json::from_str(trimmed).unwrap_or_default()
    } else {
        serde_json::from_str::<FuturesMarkPriceBorrowed<'_>>(trimmed)
            .map(|x| vec![x])
            .unwrap_or_default()
    };
    let mut updated = false;
    for mp in items {
        let Some(symbol) = symbol_map.get(mp.symbol) else {
            continue;
        };
        if let (Ok(rate), Ok(mark), Ok(index)) = (
            Decimal::from_str(mp.funding_rate),
            Decimal::from_str(mp.mark_price),
            Decimal::from_str(mp.index_price),
        ) {
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Binance,
                symbol: symbol.clone(),
                funding_rate: rate,
                mark_price: mark,
                index_price: index,
                next_funding_time_ms: mp.next_funding_time,
                timestamp_ms: now_ms,
                source: FeedSource::LiveWs,
            });
            updated = true;
        }
    }
    updated
}

/// 启动 Binance 现货低延迟行情流：同时订阅 `0ms` `@bookTicker` 与 `100ms` `@depth5` 深度保护。
pub async fn run_binance_spot_feed(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut streams = Vec::with_capacity(symbols.len() * 2);
    for sym in &symbols {
        let ex_sym =
            to_exchange_symbol(ExchangeId::Binance, sym, InstrumentType::Spot).to_ascii_lowercase();
        streams.push(format!("{}@bookTicker", ex_sym));
        streams.push(format!("{}@depth5@100ms", ex_sym));
    }
    let url = build_combined_url(&cfg.spot_ws_url, &streams);
    let symbol_map = build_binance_symbol_lookup(&symbols, InstrumentType::Spot);

    let mut backoff_secs = SPOT_INITIAL_BACKOFF_SECS;
    loop {
        if *shutdown.borrow() {
            break;
        }
        match connect_binance_stream_once(
            &url,
            InstrumentType::Spot,
            &symbol_map,
            &store,
            &mut shutdown,
        )
        .await
        {
            Ok(()) => break,
            Err(err) => {
                store.record_feed_error(ExchangeId::Binance, format!("Spot WS: {}", err));
                debug!(
                    "Binance Spot WS disconnected ({}), retrying in {}s",
                    err, backoff_secs
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(SPOT_MAX_BACKOFF_SECS);
            }
        }
    }
}

/// 启动 Binance U 本位永续低延迟行情流：同时订阅 `0ms` `@bookTicker`、`@depth5@100ms` 与资金费率流。
pub async fn run_binance_perp_feed(
    cfg: ExchangeEndpointConfig,
    perp_symbols: Vec<String>,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut streams = Vec::with_capacity(perp_symbols.len() * 3 + 1);
    for sym in &perp_symbols {
        let ex_sym =
            to_exchange_symbol(ExchangeId::Binance, sym, InstrumentType::Perp).to_ascii_lowercase();
        streams.push(format!("{}@bookTicker", ex_sym));
        streams.push(format!("{}@depth5@100ms", ex_sym));
        streams.push(format!("{}@markPrice@1s", ex_sym));
    }
    streams.push("!markPrice@arr@1s".to_string());
    let url = build_combined_url(&cfg.perp_ws_url, &streams);
    let symbol_map = build_binance_symbol_lookup(&perp_symbols, InstrumentType::Perp);

    let rest_url = cfg.perp_rest_url.clone();
    let rest_syms = perp_symbols.clone();
    let rest_store = store.clone();
    let mut rest_shutdown = shutdown.clone();
    tokio::spawn(async move {
        poll_worker_binance_funding_fallback(
            &rest_url,
            &rest_syms,
            &rest_store,
            &mut rest_shutdown,
        )
        .await;
    });

    let mut backoff_secs = PERP_INITIAL_BACKOFF_SECS;
    loop {
        if *shutdown.borrow() {
            break;
        }
        match connect_binance_stream_once(
            &url,
            InstrumentType::Perp,
            &symbol_map,
            &store,
            &mut shutdown,
        )
        .await
        {
            Ok(()) => break,
            Err(err) => {
                store.record_feed_error(ExchangeId::Binance, format!("Perp WS: {}", err));
                warn!(
                    "Binance Perp WS unavailable ({}), retrying in {}s",
                    err, backoff_secs
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(PERP_MAX_BACKOFF_SECS);
            }
        }
    }
}

async fn connect_binance_stream_once(
    url: &str,
    instrument: InstrumentType,
    symbol_map: &HashMap<String, String>,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_low_latency_ws(url).await?;
    info!(
        instrument = %instrument,
        pairs = symbol_map.len() / 2,
        "Connected to Binance low-latency WebSocket stream (TCP_NODELAY + 0ms bookTicker + depth5)"
    );

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            msg = ws.next() => {
                let Some(msg) = msg else {
                    anyhow::bail!("Binance {} WS stream closed", instrument);
                };
                match msg? {
                    Message::Text(text) => {
                        let now_ms = Utc::now().timestamp_millis();
                        let _ = ingest_binance_combined_frame(&text, instrument, symbol_map, store, now_ms);
                    }
                    Message::Ping(payload) => {
                        ws.send(Message::Pong(payload)).await?;
                    }
                    Message::Close(_) => anyhow::bail!("Binance {} WS server sent close", instrument),
                    _ => {}
                }
            }
        }
    }
}

/// 定时核验并通过 `/fapi/v1/premiumIndex` 补齐 Binance 永续合约实时资金费率。
async fn poll_worker_binance_funding_fallback(
    perp_rest_url: &str,
    symbols: &[String],
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) {
    if symbols.is_empty() {
        return;
    }
    let client = reqwest::Client::builder()
        .tcp_nodelay(true)
        .timeout(Duration::from_secs(4))
        .build()
        .unwrap_or_default();
    let url = format!(
        "{}/fapi/v1/premiumIndex",
        perp_rest_url.trim_end_matches('/')
    );
    let mut ticker = tokio::time::interval(Duration::from_secs(FUNDING_POLL_INTERVAL_SECS));
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = ticker.tick() => {
                let needs_sync = symbols
                    .iter()
                    .any(|s| !store.has_fresh_live_funding(ExchangeId::Binance, s, FUNDING_FRESHNESS_MAX_AGE_MS));
                if !needs_sync {
                    continue;
                }
                sync_binance_premium_index_once(&client, &url, symbols, store).await;
            }
        }
    }
}

async fn sync_binance_premium_index_once(
    client: &reqwest::Client,
    url: &str,
    symbols: &[String],
    store: &MarketStore,
) {
    let Ok(resp) = client.get(url).send().await else {
        return;
    };
    if !resp.status().is_success() {
        return;
    }
    let Ok(items) = resp.json::<Vec<WorkerPremiumIndexItem>>().await else {
        return;
    };
    let now_ms = Utc::now().timestamp_millis();
    for item in items {
        let Some(sym) = normalize_exchange_symbol(&item.symbol, symbols) else {
            continue;
        };
        if let (Ok(rate), Ok(mark), Ok(index)) = (
            Decimal::from_str(&item.last_funding_rate),
            Decimal::from_str(&item.mark_price),
            Decimal::from_str(&item.index_price),
        ) {
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Binance,
                symbol: sym,
                funding_rate: rate,
                mark_price: mark,
                index_price: index,
                next_funding_time_ms: item.next_funding_time,
                timestamp_ms: now_ms,
                source: FeedSource::LiveWs,
            });
        }
    }
}
