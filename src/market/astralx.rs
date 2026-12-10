use std::env;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, http::HeaderValue, Message},
};
use tracing::{info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::execution::live::CredentialVault;
use crate::market::store::MarketStore;
use crate::types::{
    normalize_exchange_symbol, to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick,
    InstrumentType, OrderBookSnapshot, PriceLevel,
};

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

            if bids[0].price > asks[0].price {
                std::mem::swap(&mut bids, &mut asks);
                bids.sort_by_key(|x| std::cmp::Reverse(x.price));
                asks.sort_by_key(|x| x.price);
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

pub async fn run_astralx_feed(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    instrument: InstrumentType,
    store: MarketStore,
    vault: Option<CredentialVault>,
    mut shutdown: watch::Receiver<bool>,
) {
    let url = match instrument {
        InstrumentType::Spot => cfg.spot_ws_url.clone(),
        InstrumentType::Perp => cfg.perp_ws_url.clone(),
    };

    let mut backoff_secs = 3u64;
    let mut auth_fail_count = 0u64;
    loop {
        if *shutdown.borrow() || symbols.is_empty() {
            break;
        }
        let active_key = vault
            .as_ref()
            .and_then(|v| v.get().astralx_key)
            .or_else(|| {
                env::var("ASTRALX_API_KEY")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            });

        match connect_astralx_once(
            &url,
            &symbols,
            instrument,
            &store,
            active_key.as_deref(),
            &mut shutdown,
        )
        .await
        {
            Ok(()) => break,
            Err(err) => {
                let err_str = err.to_string();
                store.record_feed_error(
                    ExchangeId::Astralx,
                    format!("{} WS: {}", instrument, err_str),
                );
                let is_auth = err_str.contains("401")
                    || err_str.contains("403")
                    || err_str.contains("Unauthorized");
                if is_auth {
                    auth_fail_count += 1;
                    if auth_fail_count == 1 || auth_fail_count.is_multiple_of(10) {
                        warn!(
                            exchange = "astralx",
                            instrument = %instrument,
                            error = %err_str,
                            attempts = auth_fail_count,
                            "AstralX OpenAPI V10 行情流要求 API Key 鉴权，未配置密钥时暂停 60s 后重试"
                        );
                    }
                    backoff_secs = 60;
                } else {
                    auth_fail_count = 0;
                    warn!(
                        exchange = "astralx",
                        instrument = %instrument,
                        error = %err_str,
                        retry_secs = backoff_secs,
                        "AstralX 行情 WebSocket 连接中断，准备自动重连"
                    );
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(60);
            }
        }
    }
}

async fn connect_astralx_once(
    url: &str,
    symbols: &[String],
    instrument: InstrumentType,
    store: &MarketStore,
    api_key: Option<&str>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let mut request = url.into_client_request()?;
    if let Some(key) = api_key {
        let trimmed = key.trim();
        if !trimmed.is_empty() {
            if let Ok(hv) = HeaderValue::from_str(trimmed) {
                request.headers_mut().insert("APIKEY-HEADER", hv);
            }
        }
    }

    let (mut ws, _) = connect_async(request).await?;
    info!(
        "Connected to AstralX V10 {} WebSocket ({} pairs)",
        instrument,
        symbols.len()
    );

    for s in symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Astralx, s, instrument);
        let depth_sub = json!({
            "id": format!("depth_{}", ex_sym),
            "topic": "depth_full",
            "event": "sub",
            "symbol": ex_sym,
            "params": {
                "binary": false,
                "scale": 1
            }
        });
        ws.send(Message::Text(depth_sub.to_string())).await?;

        if instrument == InstrumentType::Perp {
            let fee_sub = json!({
                "id": format!("fundRate_{}", ex_sym),
                "topic": "feeRate",
                "event": "sub",
                "symbol": ex_sym,
                "params": {
                    "binary": false
                }
            });
            ws.send(Message::Text(fee_sub.to_string())).await?;
        }
    }

    let seq_counter = AtomicU64::new(1);
    let mut ping_interval = tokio::time::interval(Duration::from_secs(20));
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
                    anyhow::bail!("AstralX WS stream closed");
                };
                match msg? {
                    Message::Text(text) => {
                        match parse_astralx_ws_frame(&text, symbols, instrument, &seq_counter) {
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
                    }
                    Message::Ping(payload) => {
                        ws.send(Message::Pong(payload)).await?;
                    }
                    Message::Close(_) => anyhow::bail!("AstralX WS server sent close"),
                    _ => {}
                }
            }
        }
    }
}
