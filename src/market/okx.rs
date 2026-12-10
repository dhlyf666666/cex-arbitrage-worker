use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::watch;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::store::MarketStore;
use crate::types::{
    normalize_exchange_symbol, split_symbol, to_exchange_symbol, ExchangeId, FeedSource,
    FundingRateTick, InstrumentType, OrderBookSnapshot, PriceLevel,
};

#[derive(Debug, Deserialize)]
struct OkxPushEnvelope {
    arg: Option<OkxArg>,
    data: Option<Vec<serde_json::Value>>,
}

#[derive(Debug, Deserialize)]
struct OkxArg {
    channel: String,
    #[serde(rename = "instId")]
    inst_id: String,
}

#[derive(Debug, Deserialize)]
struct OkxBookData {
    #[serde(default)]
    asks: Vec<Vec<String>>,
    #[serde(default)]
    bids: Vec<Vec<String>>,
    #[serde(rename = "seqId", default)]
    seq_id: i64,
}

#[derive(Debug, Deserialize)]
struct OkxFundingData {
    #[serde(rename = "fundingRate")]
    funding_rate: String,
    #[serde(rename = "fundingTime", default)]
    funding_time: String,
}

/// OKX USDT-margined SWAP contract face values (`ctVal`) in base asset units.
fn okx_swap_contract_multiplier(symbol: &str) -> Decimal {
    let (base, _) = split_symbol(symbol).unwrap_or((symbol, "USDT"));
    match base {
        "BTC" => dec!(0.01),
        "ETH" => dec!(0.1),
        "SOL" => dec!(1.0),
        _ => dec!(1.0),
    }
}

fn parse_okx_levels(raw: &[Vec<String>], qty_multiplier: Decimal) -> Vec<PriceLevel> {
    raw.iter()
        .filter_map(|row| {
            if row.len() < 2 {
                return None;
            }
            let price = Decimal::from_str(&row[0]).ok()?;
            let raw_qty = Decimal::from_str(&row[1]).ok()?;
            let quantity = raw_qty * qty_multiplier;
            if price > Decimal::ZERO && quantity > Decimal::ZERO {
                Some(PriceLevel { price, quantity })
            } else {
                None
            }
        })
        .collect()
}

pub async fn run_okx_feed(
    cfg: ExchangeEndpointConfig,
    spot_symbols: Vec<String>,
    perp_symbols: Vec<String>,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut backoff_secs = 2u64;
    loop {
        if *shutdown.borrow() {
            break;
        }
        match connect_okx_once(
            &cfg.spot_ws_url,
            &spot_symbols,
            &perp_symbols,
            &store,
            &mut shutdown,
        )
        .await
        {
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
                backoff_secs = (backoff_secs * 2).min(30);
            }
        }
    }
}

async fn connect_okx_once(
    url: &str,
    spot_symbols: &[String],
    perp_symbols: &[String],
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (mut ws, _) = connect_async(url).await?;
    info!(
        "Connected to OKX Public V5 WebSocket ({} spot, {} perp)",
        spot_symbols.len(),
        perp_symbols.len()
    );

    let mut args = Vec::new();
    for s in spot_symbols {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, s, InstrumentType::Spot);
        args.push(json!({ "channel": "books5", "instId": inst_id }));
    }
    for s in perp_symbols {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, s, InstrumentType::Perp);
        args.push(json!({ "channel": "books5", "instId": inst_id }));
        args.push(json!({ "channel": "funding-rate", "instId": inst_id }));
    }

    let sub_msg = json!({
        "op": "subscribe",
        "args": args,
    });
    ws.send(Message::Text(sub_msg.to_string())).await?;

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
                    anyhow::bail!("OKX WS stream closed");
                };
                match msg? {
                    Message::Text(text) => {
                        if text == "pong" {
                            continue;
                        }
                        if let Ok(env) = serde_json::from_str::<OkxPushEnvelope>(&text) {
                            let (Some(arg), Some(data_list)) = (env.arg, env.data) else {
                                continue;
                            };
                            let Some(first) = data_list.into_iter().next() else {
                                continue;
                            };
                            let is_perp = arg.inst_id.ends_with("-SWAP");
                            let known = if is_perp { perp_symbols } else { spot_symbols };
                            let Some(symbol) = normalize_exchange_symbol(&arg.inst_id, known) else {
                                continue;
                            };

                            if arg.channel == "books5" {
                                if let Ok(book) = serde_json::from_value::<OkxBookData>(first) {
                                    let mult = if is_perp {
                                        okx_swap_contract_multiplier(&symbol)
                                    } else {
                                        dec!(1)
                                    };
                                    let mut bids = parse_okx_levels(&book.bids, mult);
                                    let mut asks = parse_okx_levels(&book.asks, mult);
                                    bids.sort_by_key(|a| std::cmp::Reverse(a.price));
                                    asks.sort_by_key(|a| a.price);
                                    if !bids.is_empty() && !asks.is_empty() {
                                        store.update_book(OrderBookSnapshot {
                                            exchange: ExchangeId::Okx,
                                            symbol,
                                            instrument: if is_perp {
                                                InstrumentType::Perp
                                            } else {
                                                InstrumentType::Spot
                                            },
                                            bids,
                                            asks,
                                            timestamp_ms: Utc::now().timestamp_millis(),
                                            sequence: book.seq_id.max(0) as u64,
                                            source: FeedSource::LiveWs,
                                        });
                                    }
                                }
                            } else if arg.channel == "funding-rate" {
                                if let Ok(fd) = serde_json::from_value::<OkxFundingData>(first) {
                                    if let Ok(rate) = Decimal::from_str(&fd.funding_rate) {
                                        let next_ft = fd.funding_time.parse::<i64>().unwrap_or(0);
                                        let ref_spot = store
                                            .get_book(ExchangeId::Okx, &symbol, InstrumentType::Spot)
                                            .and_then(|b| b.mid_price())
                                            .unwrap_or(dec!(0));
                                        let ref_perp = store
                                            .get_book(ExchangeId::Okx, &symbol, InstrumentType::Perp)
                                            .and_then(|b| b.mid_price())
                                            .unwrap_or(ref_spot);

                                        store.update_funding(FundingRateTick {
                                            exchange: ExchangeId::Okx,
                                            symbol,
                                            funding_rate: rate,
                                            mark_price: ref_perp,
                                            index_price: ref_spot,
                                            next_funding_time_ms: next_ft,
                                            timestamp_ms: Utc::now().timestamp_millis(),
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
                    Message::Close(_) => anyhow::bail!("OKX WS server sent close"),
                    _ => {}
                }
            }
        }
    }
}
