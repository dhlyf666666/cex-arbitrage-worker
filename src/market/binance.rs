use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::sync::watch;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::store::MarketStore;
use crate::types::{
    normalize_exchange_symbol, to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick,
    InstrumentType, OrderBookSnapshot, PriceLevel,
};

#[derive(Debug, Deserialize)]
struct CombinedStreamWrapper {
    stream: String,
    data: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct SpotDepthPayload {
    #[serde(rename = "lastUpdateId", default)]
    last_update_id: u64,
    #[serde(default)]
    bids: Vec<[String; 2]>,
    #[serde(default)]
    asks: Vec<[String; 2]>,
}

#[derive(Debug, Deserialize)]
struct FuturesDepthPayload {
    #[serde(rename = "u", default)]
    update_id: u64,
    #[serde(rename = "b", default)]
    bids: Vec<[String; 2]>,
    #[serde(rename = "a", default)]
    asks: Vec<[String; 2]>,
}

#[derive(Debug, Deserialize)]
struct FuturesMarkPricePayload {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "p")]
    mark_price: String,
    #[serde(rename = "i")]
    index_price: String,
    #[serde(rename = "r")]
    funding_rate: String,
    #[serde(rename = "T", default)]
    next_funding_time: i64,
}

fn build_combined_url(base_ws_url: &str, streams: &[String]) -> String {
    let trimmed = base_ws_url.trim_end_matches('/');
    let root = trimmed.strip_suffix("/ws").unwrap_or(trimmed);
    format!("{}/stream?streams={}", root, streams.join("/"))
}

fn parse_levels(raw: &[[String; 2]]) -> Vec<PriceLevel> {
    raw.iter()
        .filter_map(|pair| {
            let price = Decimal::from_str(&pair[0]).ok()?;
            let quantity = Decimal::from_str(&pair[1]).ok()?;
            if price > Decimal::ZERO && quantity > Decimal::ZERO {
                Some(PriceLevel { price, quantity })
            } else {
                None
            }
        })
        .collect()
}

pub async fn run_binance_spot_feed(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    let streams: Vec<String> = symbols
        .iter()
        .map(|s| {
            let ex_sym = to_exchange_symbol(ExchangeId::Binance, s, InstrumentType::Spot);
            format!("{}@depth5@100ms", ex_sym.to_lowercase())
        })
        .collect();
    let url = build_combined_url(&cfg.spot_ws_url, &streams);

    let mut backoff_secs = 2u64;
    loop {
        if *shutdown.borrow() {
            break;
        }
        match connect_binance_spot_once(&url, &symbols, &store, &mut shutdown).await {
            Ok(()) => break,
            Err(err) => {
                debug!(
                    "Binance Spot WS disconnected ({}), retrying in {}s",
                    err, backoff_secs
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(30);
            }
        }
    }
}

async fn connect_binance_spot_once(
    url: &str,
    symbols: &[String],
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_async(url).await?;
    info!(
        "Connected to Binance Spot live WebSocket stream ({} pairs)",
        symbols.len()
    );

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            msg = ws.next() => {
                let Some(msg) = msg else {
                    anyhow::bail!("Binance Spot WS stream closed");
                };
                match msg? {
                    Message::Text(text) => {
                        if let Ok(wrapper) = serde_json::from_str::<CombinedStreamWrapper>(&text) {
                            let raw_sym = wrapper.stream.split('@').next().unwrap_or("");
                            if let Some(symbol) = normalize_exchange_symbol(raw_sym, symbols) {
                                if let Ok(depth) = serde_json::from_value::<SpotDepthPayload>(wrapper.data) {
                                    let mut bids = parse_levels(&depth.bids);
                                    let mut asks = parse_levels(&depth.asks);
                                    bids.sort_by_key(|a| std::cmp::Reverse(a.price));
                                    asks.sort_by_key(|a| a.price);
                                    if !bids.is_empty() && !asks.is_empty() {
                                        store.update_book(OrderBookSnapshot {
                                            exchange: ExchangeId::Binance,
                                            symbol,
                                            instrument: InstrumentType::Spot,
                                            bids,
                                            asks,
                                            timestamp_ms: Utc::now().timestamp_millis(),
                                            sequence: depth.last_update_id,
                                            source: FeedSource::LiveWs,
                                        });
                                    }
                                }
                            }
                        }
                    }
                    Message::Ping(payload) => {
                        ws.send(Message::Pong(payload)).await?;
                    }
                    Message::Close(_) => anyhow::bail!("Binance Spot WS server sent close"),
                    _ => {}
                }
            }
        }
    }
}

pub async fn run_binance_perp_feed(
    cfg: ExchangeEndpointConfig,
    perp_symbols: Vec<String>,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut streams = Vec::new();
    for s in &perp_symbols {
        let ex_sym =
            to_exchange_symbol(ExchangeId::Binance, s, InstrumentType::Perp).to_lowercase();
        streams.push(format!("{}@depth5@100ms", ex_sym));
        streams.push(format!("{}@markPrice@1s", ex_sym));
    }
    streams.push("!markPrice@arr@1s".to_string());
    let url = build_combined_url(&cfg.perp_ws_url, &streams);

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

    let mut backoff_secs = 3u64;
    loop {
        if *shutdown.borrow() {
            break;
        }
        match connect_binance_perp_once(&url, &perp_symbols, &store, &mut shutdown).await {
            Ok(()) => break,
            Err(err) => {
                warn!(
                    "Binance Perp WS unavailable ({}), retrying in {}s",
                    err, backoff_secs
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

async fn connect_binance_perp_once(
    url: &str,
    symbols: &[String],
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_async(url).await?;
    info!(
        "Connected to Binance Perp live WebSocket stream ({} pairs)",
        symbols.len()
    );

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            msg = ws.next() => {
                let Some(msg) = msg else {
                    anyhow::bail!("Binance Perp WS stream closed");
                };
                match msg? {
                    Message::Text(text) => {
                        if let Ok(wrapper) = serde_json::from_str::<CombinedStreamWrapper>(&text) {
                            if wrapper.stream.contains("@depth5") {
                                let raw_sym = wrapper.stream.split('@').next().unwrap_or("");
                                if let Some(symbol) = normalize_exchange_symbol(raw_sym, symbols) {
                                    if let Ok(depth) = serde_json::from_value::<FuturesDepthPayload>(wrapper.data) {
                                        let mut bids = parse_levels(&depth.bids);
                                        let mut asks = parse_levels(&depth.asks);
                                        bids.sort_by_key(|a| std::cmp::Reverse(a.price));
                                        asks.sort_by_key(|a| a.price);
                                        if !bids.is_empty() && !asks.is_empty() {
                                            store.update_book(OrderBookSnapshot {
                                                exchange: ExchangeId::Binance,
                                                symbol,
                                                instrument: InstrumentType::Perp,
                                                bids,
                                                asks,
                                                timestamp_ms: Utc::now().timestamp_millis(),
                                                sequence: depth.update_id,
                                                source: FeedSource::LiveWs,
                                            });
                                        }
                                    }
                                }
                            } else if wrapper.stream.contains("markPrice") {
                                ingest_worker_binance_mark_price(wrapper.data, symbols, store);
                            }
                        }
                    }
                    Message::Ping(payload) => {
                        ws.send(Message::Pong(payload)).await?;
                    }
                    Message::Close(_) => anyhow::bail!("Binance Perp WS server sent close"),
                    _ => {}
                }
            }
        }
    }
}

/// 解析 Binance 永续合约单对象或全市场数组格式的标记价格与资金费率。
fn ingest_worker_binance_mark_price(
    data: serde_json::Value,
    symbols: &[String],
    store: &MarketStore,
) {
    let items: Vec<FuturesMarkPricePayload> = if data.is_array() {
        serde_json::from_value(data).unwrap_or_default()
    } else {
        serde_json::from_value::<FuturesMarkPricePayload>(data)
            .map(|x| vec![x])
            .unwrap_or_default()
    };
    let now_ms = Utc::now().timestamp_millis();
    for mp in items {
        let Some(symbol) = normalize_exchange_symbol(&mp.symbol, symbols) else {
            continue;
        };
        if let (Ok(rate), Ok(mark), Ok(index)) = (
            Decimal::from_str(&mp.funding_rate),
            Decimal::from_str(&mp.mark_price),
            Decimal::from_str(&mp.index_price),
        ) {
            store.update_funding(FundingRateTick {
                exchange: ExchangeId::Binance,
                symbol,
                funding_rate: rate,
                mark_price: mark,
                index_price: index,
                next_funding_time_ms: mp.next_funding_time,
                timestamp_ms: now_ms,
                source: FeedSource::LiveWs,
            });
        }
    }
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
        .timeout(Duration::from_secs(4))
        .build()
        .unwrap_or_default();
    let url = format!(
        "{}/fapi/v1/premiumIndex",
        perp_rest_url.trim_end_matches('/')
    );
    let mut ticker = tokio::time::interval(Duration::from_secs(20));
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            _ = ticker.tick() => {
                let needs_sync = symbols
                    .iter()
                    .any(|s| !store.has_fresh_live_funding(ExchangeId::Binance, s, 18_000));
                if !needs_sync {
                    continue;
                }
                if let Ok(resp) = client.get(&url).send().await {
                    if resp.status().is_success() {
                        if let Ok(items) = resp.json::<Vec<WorkerPremiumIndexItem>>().await {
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
                    }
                }
            }
        }
    }
}
