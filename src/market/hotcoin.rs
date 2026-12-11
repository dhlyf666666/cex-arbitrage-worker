use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::config::ExchangeEndpointConfig;
use crate::market::connect_low_latency_ws;
use crate::market::store::MarketStore;
use crate::types::{
    normalize_exchange_symbol, to_exchange_symbol, ExchangeId, FeedSource, FundingRateTick,
    InstrumentType, OrderBookSnapshot, PriceLevel,
};

const MAX_DECOMPRESSED_WS_BYTES: usize = 2 * 1024 * 1024;

const LEN_BASES: [usize; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258,
];
const LEN_EXTRA: [u8; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
const DIST_BASES: [usize; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537,
    2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
];
const DIST_EXTRA: [u8; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13,
    13,
];
const CL_ORDER: [usize; 19] = [
    16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15,
];

/// Hotcoin WebSocket 单帧解析结果（涵盖心跳应答、现货/永续深度与永续资金费率）。
#[derive(Debug, Clone)]
pub enum ParsedHotcoinWsFrame {
    Ping(String),
    Pong,
    OrderBook(OrderBookSnapshot),
    Funding(Vec<HotcoinFundingItem>),
}

/// Hotcoin 永续合约单币对资金费率条目。
#[derive(Debug, Clone)]
pub struct HotcoinFundingItem {
    pub symbol: String,
    pub funding_rate: Decimal,
    pub mark_price: Option<Decimal>,
    pub index_price: Option<Decimal>,
    pub next_funding_time_ms: i64,
    pub timestamp_ms: i64,
}

struct BitReader<'a> {
    data: &'a [u8],
    byte_pos: usize,
    bit_pos: u8,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self {
            data,
            byte_pos: 0,
            bit_pos: 0,
        }
    }

    fn read_bits(&mut self, count: u8) -> Option<u32> {
        let mut val = 0u32;
        for shift in 0..count {
            if self.byte_pos >= self.data.len() {
                return None;
            }
            let bit = (self.data[self.byte_pos] >> self.bit_pos) & 1;
            val |= (bit as u32) << shift;
            self.bit_pos += 1;
            if self.bit_pos == 8 {
                self.bit_pos = 0;
                self.byte_pos += 1;
            }
        }
        Some(val)
    }

    fn align_byte(&mut self) {
        if self.bit_pos != 0 {
            self.bit_pos = 0;
            self.byte_pos += 1;
        }
    }

    fn read_bytes(&mut self, len: usize) -> Option<&'a [u8]> {
        self.align_byte();
        let end = self.byte_pos.checked_add(len)?;
        if end > self.data.len() {
            return None;
        }
        let slice = &self.data[self.byte_pos..end];
        self.byte_pos = end;
        Some(slice)
    }
}

struct HuffmanDecoder {
    counts: [u16; 16],
    symbols: Vec<u16>,
}

impl HuffmanDecoder {
    fn from_lengths(lengths: &[u8]) -> Option<Self> {
        let mut counts = [0u16; 16];
        let mut total = 0usize;
        for &len in lengths {
            if len as usize > 15 {
                return None;
            }
            if len > 0 {
                counts[len as usize] += 1;
                total += 1;
            }
        }
        let mut offsets = [0usize; 16];
        let mut sum = 0usize;
        for bits in 1..=15 {
            offsets[bits] = sum;
            sum += counts[bits] as usize;
        }
        let mut symbols = vec![0u16; total];
        for (sym, &len) in lengths.iter().enumerate() {
            if len > 0 {
                let slot = offsets[len as usize];
                symbols[slot] = sym as u16;
                offsets[len as usize] += 1;
            }
        }
        Some(Self { counts, symbols })
    }

    fn decode(&self, reader: &mut BitReader<'_>) -> Option<u16> {
        let mut code = 0i32;
        let mut first = 0i32;
        let mut index = 0usize;
        for len in 1..=15 {
            code |= reader.read_bits(1)? as i32;
            let count = self.counts[len] as i32;
            if code - count < first {
                return self.symbols.get(index + (code - first) as usize).copied();
            }
            index += count as usize;
            first = (first + count) << 1;
            code <<= 1;
        }
        None
    }
}

fn skip_gzip_header(raw: &[u8]) -> Option<&[u8]> {
    if raw.len() < 18 || raw[0] != 0x1f || raw[1] != 0x8b || raw[2] != 8 {
        return None;
    }
    let flg = raw[3];
    let mut pos = 10usize;
    if (flg & 0x04) != 0 {
        let xlen = u16::from_le_bytes([*raw.get(pos)?, *raw.get(pos + 1)?]) as usize;
        pos = pos.checked_add(2 + xlen)?;
    }
    if (flg & 0x08) != 0 {
        while *raw.get(pos)? != 0 {
            pos += 1;
        }
        pos += 1;
    }
    if (flg & 0x10) != 0 {
        while *raw.get(pos)? != 0 {
            pos += 1;
        }
        pos += 1;
    }
    if (flg & 0x02) != 0 {
        pos = pos.checked_add(2)?;
    }
    let deflate_end = raw.len().checked_sub(8)?;
    (pos <= deflate_end).then(|| &raw[pos..deflate_end])
}

fn build_fixed_huffman_tables() -> Option<(HuffmanDecoder, HuffmanDecoder)> {
    let mut lit_lens = [8u8; 288];
    lit_lens[144..=255].fill(9);
    lit_lens[256..=279].fill(7);
    let dist_lens = [5u8; 32];
    Some((
        HuffmanDecoder::from_lengths(&lit_lens)?,
        HuffmanDecoder::from_lengths(&dist_lens)?,
    ))
}

fn build_dynamic_huffman_tables(
    reader: &mut BitReader<'_>,
) -> Option<(HuffmanDecoder, HuffmanDecoder)> {
    let hlit = reader.read_bits(5)? as usize + 257;
    let hdist = reader.read_bits(5)? as usize + 1;
    let hclen = reader.read_bits(4)? as usize + 4;

    let mut cl_lens = [0u8; 19];
    for i in 0..hclen {
        cl_lens[CL_ORDER[i]] = reader.read_bits(3)? as u8;
    }
    let cl_dec = HuffmanDecoder::from_lengths(&cl_lens)?;

    let total = hlit + hdist;
    let mut all_lens = Vec::with_capacity(total);
    while all_lens.len() < total {
        match cl_dec.decode(reader)? {
            sym @ 0..=15 => all_lens.push(sym as u8),
            16 => {
                let prev = *all_lens.last()?;
                let rep = reader.read_bits(2)? as usize + 3;
                all_lens.resize((all_lens.len() + rep).min(total), prev);
            }
            17 => {
                let rep = reader.read_bits(3)? as usize + 3;
                all_lens.resize((all_lens.len() + rep).min(total), 0);
            }
            18 => {
                let rep = reader.read_bits(7)? as usize + 11;
                all_lens.resize((all_lens.len() + rep).min(total), 0);
            }
            _ => return None,
        }
    }
    Some((
        HuffmanDecoder::from_lengths(&all_lens[..hlit])?,
        HuffmanDecoder::from_lengths(&all_lens[hlit..])?,
    ))
}

fn inflate_huffman_block(
    reader: &mut BitReader<'_>,
    lit_dec: &HuffmanDecoder,
    dist_dec: &HuffmanDecoder,
    out: &mut Vec<u8>,
) -> Option<()> {
    loop {
        let sym = lit_dec.decode(reader)? as usize;
        if sym < 256 {
            if out.len() >= MAX_DECOMPRESSED_WS_BYTES {
                return None;
            }
            out.push(sym as u8);
        } else if sym == 256 {
            return Some(());
        } else {
            let len_idx = sym.checked_sub(257)?;
            let copy_len =
                *LEN_BASES.get(len_idx)? + reader.read_bits(*LEN_EXTRA.get(len_idx)?)? as usize;
            let dist_idx = dist_dec.decode(reader)? as usize;
            let distance =
                *DIST_BASES.get(dist_idx)? + reader.read_bits(*DIST_EXTRA.get(dist_idx)?)? as usize;
            if distance == 0
                || distance > out.len()
                || out.len() + copy_len > MAX_DECOMPRESSED_WS_BYTES
            {
                return None;
            }
            for _ in 0..copy_len {
                let b = out[out.len() - distance];
                out.push(b);
            }
        }
    }
}

/// 解码 Hotcoin WebSocket 消息字节：自动识别 RFC 1952 GZIP 二进制压缩帧与明文 UTF-8 JSON 帧。
pub fn decode_hotcoin_ws_bytes(raw: &[u8]) -> Option<String> {
    if raw.len() >= 2 && raw[0] == 0x1f && raw[1] == 0x8b {
        let deflate_slice = skip_gzip_header(raw)?;
        let mut reader = BitReader::new(deflate_slice);
        let mut out = Vec::with_capacity(deflate_slice.len().saturating_mul(3).min(65536));
        loop {
            let is_final = reader.read_bits(1)? == 1;
            match reader.read_bits(2)? {
                0 => {
                    let hdr = reader.read_bytes(4)?;
                    let len = u16::from_le_bytes([hdr[0], hdr[1]]) as usize;
                    let nlen = u16::from_le_bytes([hdr[2], hdr[3]]);
                    if (len as u16) != !nlen || out.len() + len > MAX_DECOMPRESSED_WS_BYTES {
                        return None;
                    }
                    out.extend_from_slice(reader.read_bytes(len)?);
                }
                1 => {
                    let (lit, dist) = build_fixed_huffman_tables()?;
                    inflate_huffman_block(&mut reader, &lit, &dist, &mut out)?;
                }
                2 => {
                    let (lit, dist) = build_dynamic_huffman_tables(&mut reader)?;
                    inflate_huffman_block(&mut reader, &lit, &dist, &mut out)?;
                }
                _ => return None,
            }
            if is_final {
                break;
            }
        }
        String::from_utf8(out).ok()
    } else {
        std::str::from_utf8(raw).ok().map(str::to_string)
    }
}

fn parse_decimal_val(v: &Value) -> Option<Decimal> {
    if let Some(s) = v.as_str() {
        Decimal::from_str(s.trim()).ok()
    } else if let Some(f) = v.as_f64() {
        Decimal::from_f64(f)
    } else {
        v.as_i64().map(Decimal::from)
    }
}

fn parse_i64_val(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
}

fn parse_price_levels(arr: Option<&Vec<Value>>) -> Vec<PriceLevel> {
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
            (parse_decimal_val(&pair[0]), parse_decimal_val(&pair[1]))
        {
            if price > Decimal::ZERO && quantity > Decimal::ZERO {
                out.push(PriceLevel { price, quantity });
            }
        }
    }
    out
}

fn extract_channel_symbol(ch: &str) -> Option<&str> {
    if let Some(rest) = ch.strip_prefix("market.") {
        rest.split('.').next()
    } else if let Some(rest) = ch.strip_prefix("perpetual.depth.") {
        Some(rest)
    } else {
        None
    }
}

fn build_normalized_book(
    raw_sym: &str,
    symbols: &[String],
    instrument: InstrumentType,
    body: &Value,
    ts_ms: i64,
    seq_counter: &AtomicU64,
) -> Option<OrderBookSnapshot> {
    let symbol = normalize_exchange_symbol(raw_sym, symbols)?;
    let bids_arr = body
        .get("bids")
        .or_else(|| body.get("buys"))
        .or_else(|| body.get("b"))
        .and_then(Value::as_array);
    let asks_arr = body
        .get("asks")
        .or_else(|| body.get("sells"))
        .or_else(|| body.get("a"))
        .and_then(Value::as_array);

    let mut bids = parse_price_levels(bids_arr);
    let mut asks = parse_price_levels(asks_arr);
    if bids.is_empty() || asks.is_empty() {
        return None;
    }

    bids.sort_by_key(|x| std::cmp::Reverse(x.price));
    asks.sort_by_key(|x| x.price);
    // 撮合瞬态出现买一 >= 卖一交叉帧时直接丢弃该帧，严禁翻转买卖盘导致深档挂单污染盘口顶层
    if bids[0].price >= asks[0].price {
        return None;
    }
    bids.truncate(20);
    asks.truncate(20);

    Some(OrderBookSnapshot {
        exchange: ExchangeId::Hotcoin,
        symbol,
        instrument,
        bids,
        asks,
        timestamp_ms: ts_ms,
        sequence: seq_counter.fetch_add(1, Ordering::Relaxed),
        source: FeedSource::LiveWs,
    })
}

/// 解析单帧解压后的 Hotcoin WebSocket JSON（兼容现货 `market.<sym>.trade.depth`、永续 `biz=perpetual` 与心跳）。
pub fn parse_hotcoin_ws_frame(
    text: &str,
    symbols: &[String],
    instrument: InstrumentType,
    seq_counter: &AtomicU64,
) -> Option<ParsedHotcoinWsFrame> {
    let root: Value = serde_json::from_str(text).ok()?;
    if let Some(ping_val) = root.get("ping") {
        return Some(ParsedHotcoinWsFrame::Ping(
            json!({ "pong": ping_val }).to_string(),
        ));
    }
    if root.get("event").and_then(Value::as_str) == Some("ping") {
        return Some(ParsedHotcoinWsFrame::Ping(
            r#"{"event":"pong"}"#.to_string(),
        ));
    }
    if root.get("pong").is_some() || root.get("event").and_then(Value::as_str) == Some("pong") {
        return Some(ParsedHotcoinWsFrame::Pong);
    }

    let now_ms = root
        .get("ts")
        .or_else(|| root.get("time"))
        .and_then(parse_i64_val)
        .unwrap_or_else(|| Utc::now().timestamp_millis());

    // 1. 现货深度频道: {"ch": "market.btc_usdt.trade.depth", "ts": ..., "tick" | "data": {"bids": [...], "asks": [...]}}
    if let Some(ch) = root.get("ch").and_then(Value::as_str) {
        if ch.contains("depth") {
            let body = root.get("tick").or_else(|| root.get("data"))?;
            let raw_sym = extract_channel_symbol(ch)
                .or_else(|| body.get("symbol").and_then(Value::as_str))?;
            let book =
                build_normalized_book(raw_sym, symbols, instrument, body, now_ms, seq_counter)?;
            return Some(ParsedHotcoinWsFrame::OrderBook(book));
        }
    }

    // 2. 永续合约频道: {"biz": "perpetual", "type": "depth" | "fund_rates", "contractCode": "btcusdt", "data": ...}
    let msg_type = root.get("type").and_then(Value::as_str).or_else(|| {
        root.get("params")
            .and_then(|p| p.get("type"))
            .and_then(Value::as_str)
    });

    let is_tuple_funding = root
        .get("data")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_array)
        .is_some_and(|t| t.len() >= 6 && t[0].is_string());

    if msg_type == Some("fund_rates") || is_tuple_funding {
        let data = root.get("data")?;
        let items = parse_perp_funding_items(data, symbols, now_ms);
        return (!items.is_empty()).then_some(ParsedHotcoinWsFrame::Funding(items));
    }

    if msg_type == Some("depth") || root.get("biz").and_then(Value::as_str) == Some("perpetual") {
        let body = root.get("data").or_else(|| root.get("tick"))?;
        let raw_sym = root
            .get("contractCode")
            .and_then(Value::as_str)
            .or_else(|| body.get("contractCode").and_then(Value::as_str))
            .or_else(|| body.get("symbol").and_then(Value::as_str))?;
        let book = build_normalized_book(raw_sym, symbols, instrument, body, now_ms, seq_counter)?;
        return Some(ParsedHotcoinWsFrame::OrderBook(book));
    }

    None
}

fn parse_perp_funding_items(
    data: &Value,
    symbols: &[String],
    now_ms: i64,
) -> Vec<HotcoinFundingItem> {
    let mut out = Vec::new();
    let entries: Vec<&Value> = if let Some(arr) = data.as_array() {
        arr.iter().collect()
    } else if data.is_object() {
        vec![data]
    } else {
        return out;
    };

    for item in entries {
        // 兼容 Hotcoin 永续实盘推送的二维数组格式: ["btcusdt", "markPx", "indexPx", "feeRate", "estRate", nextIntervalMs, ...]
        if let Some(tuple) = item.as_array() {
            if tuple.len() < 4 {
                continue;
            }
            let Some(raw_sym) = tuple[0].as_str() else {
                continue;
            };
            let Some(symbol) = normalize_exchange_symbol(raw_sym, symbols) else {
                continue;
            };
            let Some(funding_rate) = parse_decimal_val(&tuple[3]) else {
                continue;
            };
            let mark_price = parse_decimal_val(&tuple[1]).filter(|p| *p > Decimal::ZERO);
            let index_price = parse_decimal_val(&tuple[2]).filter(|p| *p > Decimal::ZERO);
            let raw_next = tuple.get(5).and_then(parse_i64_val).unwrap_or(0);
            let next_ts = if raw_next > 1_000_000_000_000 {
                raw_next
            } else if raw_next > 0 {
                now_ms + raw_next
            } else {
                now_ms + 8 * 3_600_000
            };
            out.push(HotcoinFundingItem {
                symbol,
                funding_rate,
                mark_price,
                index_price,
                next_funding_time_ms: next_ts,
                timestamp_ms: now_ms,
            });
            continue;
        }

        let Some(raw_sym) = item
            .get("contractCode")
            .or_else(|| item.get("symbol"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let Some(symbol) = normalize_exchange_symbol(raw_sym, symbols) else {
            continue;
        };
        let Some(funding_rate) = item
            .get("feeRate")
            .or_else(|| item.get("fundingRate"))
            .or_else(|| item.get("fundRate"))
            .or_else(|| item.get("rate"))
            .and_then(parse_decimal_val)
        else {
            continue;
        };
        let mark_price = item
            .get("markPrice")
            .and_then(parse_decimal_val)
            .filter(|p| *p > Decimal::ZERO);
        let index_price = item
            .get("indexPrice")
            .and_then(parse_decimal_val)
            .filter(|p| *p > Decimal::ZERO);
        let next_ts = item
            .get("nextLiquidationInterval")
            .or_else(|| item.get("nextFundingTime"))
            .or_else(|| item.get("nextSettleTime"))
            .and_then(parse_i64_val)
            .unwrap_or(now_ms + 8 * 3_600_000);
        out.push(HotcoinFundingItem {
            symbol,
            funding_rate,
            mark_price,
            index_price,
            next_funding_time_ms: next_ts,
            timestamp_ms: now_ms,
        });
    }
    out
}

/// 启动 Hotcoin 现货（`wss.hotcoinfin.com` GZIP 流）或永续（`wss-ct.hotcoin.fit`）自动重连行情源。
pub async fn run_hotcoin_feed(
    cfg: ExchangeEndpointConfig,
    symbols: Vec<String>,
    instrument: InstrumentType,
    store: MarketStore,
    mut shutdown: watch::Receiver<bool>,
) {
    if symbols.is_empty() {
        return;
    }
    let url = match instrument {
        InstrumentType::Spot => cfg.spot_ws_url.clone(),
        InstrumentType::Perp => cfg.perp_ws_url.clone(),
    };

    let mut backoff_secs = 3u64;
    loop {
        if *shutdown.borrow() {
            break;
        }
        match connect_hotcoin_once(&url, &symbols, instrument, &store, &mut shutdown).await {
            Ok(()) => break,
            Err(err) => {
                let err_str = err.to_string();
                store.record_feed_error(
                    ExchangeId::Hotcoin,
                    format!("{} WS: {}", instrument, err_str),
                );
                warn!(
                    exchange = "hotcoin",
                    instrument = %instrument,
                    error = %err_str,
                    retry_secs = backoff_secs,
                    "Hotcoin 行情 WebSocket 连接中断，准备自动重连"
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

async fn connect_hotcoin_once(
    url: &str,
    symbols: &[String],
    instrument: InstrumentType,
    store: &MarketStore,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let (ws_stream, _) = connect_low_latency_ws(url).await?;
    info!(
        "Connected to Hotcoin {} WebSocket ({} pairs)",
        instrument,
        symbols.len()
    );
    let (mut write, mut read) = ws_stream.split();

    for sym in symbols {
        let ex_sym = to_exchange_symbol(ExchangeId::Hotcoin, sym, instrument);
        let sub_msg = match instrument {
            InstrumentType::Spot => json!({
                "sub": format!("market.{}.trade.depth", ex_sym)
            }),
            InstrumentType::Perp => json!({
                "event": "subscribe",
                "params": {
                    "biz": "perpetual",
                    "type": "depth",
                    "contractCode": ex_sym,
                    "serialize": false
                }
            }),
        };
        write.send(Message::Text(sub_msg.to_string())).await?;
    }

    if instrument == InstrumentType::Perp {
        let fund_sub = json!({
            "event": "subscribe",
            "params": {
                "biz": "perpetual",
                "type": "fund_rates",
                "serialize": false
            }
        });
        write.send(Message::Text(fund_sub.to_string())).await?;
    }

    let seq_counter = AtomicU64::new(1);
    let mut keepalive = tokio::time::interval(Duration::from_secs(4));
    keepalive.tick().await;

    loop {
        tokio::select! {
            _ = shutdown.changed() => return Ok(()),
            _ = keepalive.tick() => {
                if instrument == InstrumentType::Perp {
                    write.send(Message::Text(r#"{"event":"ping"}"#.to_string())).await?;
                } else {
                    write.send(Message::Ping(Vec::new())).await?;
                }
            }
            msg = read.next() => {
                let Some(frame) = msg else {
                    anyhow::bail!("Hotcoin WS stream closed");
                };
                let now_ms = Utc::now().timestamp_millis();
                let raw_bytes: Vec<u8> = match frame? {
                    Message::Binary(b) => {
                        store.record_ws_heartbeat(ExchangeId::Hotcoin, instrument, now_ms);
                        b.to_vec()
                    }
                    Message::Text(t) => {
                        store.record_ws_heartbeat(ExchangeId::Hotcoin, instrument, now_ms);
                        t.into_bytes()
                    }
                    Message::Ping(p) => {
                        store.record_ws_heartbeat(ExchangeId::Hotcoin, instrument, now_ms);
                        write.send(Message::Pong(p)).await?;
                        continue;
                    }
                    Message::Pong(_) => {
                        store.record_ws_heartbeat(ExchangeId::Hotcoin, instrument, now_ms);
                        continue;
                    }
                    Message::Close(_) => anyhow::bail!("Hotcoin WS server sent close"),
                    _ => continue,
                };

                let Some(decoded) = decode_hotcoin_ws_bytes(&raw_bytes) else {
                    continue;
                };
                match parse_hotcoin_ws_frame(&decoded, symbols, instrument, &seq_counter) {
                    Some(ParsedHotcoinWsFrame::Ping(pong_json)) => {
                        write.send(Message::Text(pong_json)).await?;
                    }
                    Some(ParsedHotcoinWsFrame::OrderBook(book)) => {
                        store.update_book(book);
                    }
                    Some(ParsedHotcoinWsFrame::Funding(items)) => {
                        for item in items {
                            let mark = item
                                .mark_price
                                .or_else(|| {
                                    store
                                        .get_book(ExchangeId::Hotcoin, &item.symbol, InstrumentType::Perp)
                                        .and_then(|b| b.mid_price())
                                })
                                .unwrap_or(Decimal::ZERO);
                            let idx_px = item
                                .index_price
                                .or_else(|| {
                                    store
                                        .get_book(ExchangeId::Hotcoin, &item.symbol, InstrumentType::Spot)
                                        .and_then(|b| b.mid_price())
                                })
                                .unwrap_or(mark);
                            store.update_funding(FundingRateTick {
                                exchange: ExchangeId::Hotcoin,
                                symbol: item.symbol,
                                funding_rate: item.funding_rate,
                                mark_price: mark,
                                index_price: idx_px,
                                next_funding_time_ms: item.next_funding_time_ms,
                                timestamp_ms: item.timestamp_ms,
                                source: FeedSource::LiveWs,
                            });
                        }
                    }
                    Some(ParsedHotcoinWsFrame::Pong) | None => {}
                }
            }
        }
    }
}
