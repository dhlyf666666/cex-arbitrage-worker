use std::collections::HashSet;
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
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue, Message};
use tracing::{info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::execution::live::CredentialVault;
use crate::market::connect_low_latency_ws;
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

/// AstralX 单次 WebSocket 会话退出原因：正常停机退出，或订阅握手期识别到交易所未上架的交易对需自动剔除后重连。
enum AstralxConnectOutcome {
    Shutdown,
    UnsupportedSymbol(String),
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

/// 判断订阅握手期间收到的文本帧是否为 `500015 Invalid symbol` 拒绝响应或目标 `sub_id` 订阅成功确认。
fn inspect_sub_ack_frame(text: &str, expected_id: &str) -> (bool, bool) {
    let Ok(val) = serde_json::from_str::<Value>(text) else {
        return (false, false);
    };
    let code_str = val
        .get("code")
        .and_then(|c| {
            c.as_str()
                .map(String::from)
                .or_else(|| c.as_i64().map(|n| n.to_string()))
        })
        .unwrap_or_default();
    if code_str == "500015" {
        return (false, true);
    }
    let is_ack = val.get("event").and_then(Value::as_str) == Some("sub")
        && val.get("id").and_then(Value::as_str) == Some(expected_id)
        && (code_str.is_empty() || code_str == "0");
    (is_ack, false)
}

type AstralxWsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// 向 AstralX WebSocket 发送单个交易对的深度与资金费率订阅，并等待确认帧以识别 `500015 Invalid symbol`。
async fn subscribe_single_astralx_pair(
    ws: &mut AstralxWsStream,
    ex_sym: &str,
    all_symbols: &[String],
    instrument: InstrumentType,
    seq_counter: &AtomicU64,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Option<AstralxConnectOutcome>> {
    let sub_id = format!("depth_{}", ex_sym);
    let depth_sub = json!({
        "id": sub_id,
        "topic": "depth_full",
        "event": "sub",
        "symbol": ex_sym,
        "params": { "binary": false, "scale": 1 }
    });
    ws.send(Message::Text(depth_sub.to_string())).await?;

    let deadline = tokio::time::Instant::now() + Duration::from_millis(1500);
    while tokio::time::Instant::now() < deadline {
        let next_evt = tokio::select! {
            _ = shutdown.changed() => return Ok(Some(AstralxConnectOutcome::Shutdown)),
            _ = tokio::time::sleep_until(deadline) => break,
            msg = ws.next() => msg,
        };
        let Some(raw_msg) = next_evt else {
            return Ok(Some(AstralxConnectOutcome::UnsupportedSymbol(
                ex_sym.to_string(),
            )));
        };
        match raw_msg? {
            Message::Text(text) => {
                if let Some(ping_ts) =
                    dispatch_astralx_text_frame(&text, all_symbols, instrument, seq_counter, store)
                {
                    ws.send(Message::Text(json!({ "pong": ping_ts }).to_string()))
                        .await?;
                }
                let (acked, invalid) = inspect_sub_ack_frame(&text, &sub_id);
                if invalid {
                    return Ok(Some(AstralxConnectOutcome::UnsupportedSymbol(
                        ex_sym.to_string(),
                    )));
                }
                if acked {
                    break;
                }
            }
            Message::Ping(payload) => ws.send(Message::Pong(payload)).await?,
            Message::Close(_) => {
                return Ok(Some(AstralxConnectOutcome::UnsupportedSymbol(
                    ex_sym.to_string(),
                )));
            }
            _ => {}
        }
    }

    if instrument == InstrumentType::Perp {
        let fee_sub = json!({
            "id": format!("fundRate_{}", ex_sym),
            "topic": "feeRate",
            "event": "sub",
            "symbol": ex_sym,
            "params": { "binary": false }
        });
        ws.send(Message::Text(fee_sub.to_string())).await?;
    }
    Ok(None)
}

/// 维持工作节点 AstralX 行情 WebSocket 长连接：自动识别并跳过 `500015 Invalid symbol` 未上架币对。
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

    let mut unsupported_ex_syms: HashSet<String> = HashSet::new();
    let mut backoff_secs = 3u64;
    let mut auth_fail_count = 0u64;
    loop {
        if *shutdown.borrow() || symbols.is_empty() {
            break;
        }
        let active_symbols: Vec<String> = symbols
            .iter()
            .filter(|s| {
                !unsupported_ex_syms.contains(&to_exchange_symbol(
                    ExchangeId::Astralx,
                    s,
                    instrument,
                ))
            })
            .cloned()
            .collect();
        if active_symbols.is_empty() {
            let _ = shutdown.changed().await;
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
            &active_symbols,
            instrument,
            &store,
            active_key.as_deref(),
            &mut shutdown,
        )
        .await
        {
            Ok(AstralxConnectOutcome::Shutdown) => break,
            Ok(AstralxConnectOutcome::UnsupportedSymbol(bad_sym)) => {
                if unsupported_ex_syms.insert(bad_sym.clone()) {
                    info!(exchange = "astralx", instrument = %instrument, symbol = %bad_sym, "AstralX 未上架该交易对 (500015)，已自动跳过并立即重连其余币对");
                }
                backoff_secs = 3;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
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
                        warn!(exchange = "astralx", instrument = %instrument, error = %err_str, attempts = auth_fail_count, "AstralX OpenAPI V10 行情流要求 API Key 鉴权，未配置密钥时暂停 60s 后重试");
                    }
                    backoff_secs = 60;
                } else {
                    auth_fail_count = 0;
                    warn!(exchange = "astralx", instrument = %instrument, error = %err_str, retry_secs = backoff_secs, "AstralX 行情 WebSocket 连接中断，准备自动重连");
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

/// 建立单次 AstralX WebSocket 连接：逐个交易对校验订阅确认帧后进入常态低延迟接收与 JSON 心跳循环。
async fn connect_astralx_once(
    url: &str,
    symbols: &[String],
    instrument: InstrumentType,
    store: &MarketStore,
    api_key: Option<&str>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<AstralxConnectOutcome> {
    let mut request = url.into_client_request()?;
    if let Some(trimmed) = api_key.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(hv) = HeaderValue::from_str(trimmed) {
            request.headers_mut().insert("APIKEY-HEADER", hv);
        }
    }

    let (mut ws, _) = connect_low_latency_ws(request).await?;
    let seq_counter = AtomicU64::new(1);

    for s in symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Astralx, s, instrument);
        if let Some(outcome) = subscribe_single_astralx_pair(
            &mut ws,
            &ex_sym,
            symbols,
            instrument,
            &seq_counter,
            store,
            shutdown,
        )
        .await?
        {
            let _ = ws.close(None).await;
            return Ok(outcome);
        }
    }

    info!(
        "Connected to AstralX V10 {} WebSocket ({} active pairs)",
        instrument,
        symbols.len()
    );
    let mut ping_interval = tokio::time::interval(Duration::from_secs(20));
    ping_interval.tick().await;

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                let _ = ws.close(None).await;
                return Ok(AstralxConnectOutcome::Shutdown);
            }
            _ = ping_interval.tick() => {
                let ping_msg = json!({ "ping": Utc::now().timestamp_millis() }).to_string();
                ws.send(Message::Text(ping_msg)).await?;
            }
            msg = ws.next() => {
                let Some(msg) = msg else {
                    anyhow::bail!("AstralX WS stream closed");
                };
                match msg? {
                    Message::Text(text) => {
                        if let Some(ping_ts) = dispatch_astralx_text_frame(&text, symbols, instrument, &seq_counter, store) {
                            ws.send(Message::Text(json!({ "pong": ping_ts }).to_string())).await?;
                        }
                    }
                    Message::Ping(payload) => ws.send(Message::Pong(payload)).await?,
                    Message::Close(cf) => {
                        let detail = cf
                            .map(|f| format!("code={} reason={}", f.code, f.reason))
                            .unwrap_or_else(|| "no_frame".to_string());
                        anyhow::bail!("AstralX WS server sent close ({})", detail);
                    }
                    _ => {}
                }
            }
        }
    }
}
