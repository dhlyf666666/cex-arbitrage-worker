use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use chrono::Utc;
use dashmap::DashMap;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::runtime::ClusterRuntime;
use crate::types::{
    split_symbol, ExchangeId, FeedSource, FundingRateTick, InstrumentType, MarketEvent, MarketKey,
    OnchainPerpTelemetry, OrderBookSnapshot, PriceLevel, Side,
};

/// 逐笔最优买卖盘（BBO）增量更新参数对象（收敛多字段入参，消除易混位置参数）。
#[derive(Debug, Clone, Copy)]
pub struct BboUpdate<'a> {
    pub exchange: ExchangeId,
    pub symbol: &'a str,
    pub instrument: InstrumentType,
    pub best_bid: PriceLevel,
    pub best_ask: PriceLevel,
    pub timestamp_ms: i64,
    pub sequence: u64,
}

const MAX_MERGED_DEPTH_LEVELS: usize = 5;
pub(super) const MAX_FRESH_BOOK_AGE_MS: i64 = 12_000;
/// 一线锚定所核心高流动性币对（BTC/ETH/SOL/BNB/XRP/DOGE）实盘最大允许盘口年龄（毫秒）。
pub const LIVE_ANCHOR_CORE_MAX_STALENESS_MS: i64 = 450;
/// 一线锚定所长尾币对实盘最大允许盘口年龄（毫秒）。
pub const LIVE_ANCHOR_ALT_MAX_STALENESS_MS: i64 = 1_200;
/// 一线锚定所底层 WebSocket 通道最大允许静默毫秒数。
const LIVE_ANCHOR_SOCKET_LIVENESS_MS: i64 = 800;
/// 二三线事件驱动挂单所（Hotcoin / AstralX）实盘单币对最大允许盘口年龄（毫秒）。
pub const LIVE_FOLLOWER_MAX_STALENESS_MS: i64 = 4_500;
/// 二三线交易所底层 WebSocket 通道（含 4s 心跳）最大允许静默毫秒数。
const LIVE_FOLLOWER_SOCKET_LIVENESS_MS: i64 = 5_500;
/// 资金费率低频建仓扫描实盘最大允许盘口年龄（毫秒）。
const LIVE_FUNDING_BOOK_MAX_STALENESS_MS: i64 = 5_000;
/// 模拟行情与确定性单测最大允许盘口年龄（毫秒）。
const SIMULATED_BOOK_MAX_STALENESS_MS: i64 = 12_000;

const MICRO_TOXICITY_RING_CAP: usize = 8;
const MICRO_SAMPLE_MIN_GAP_MS: i64 = 20;
const MICRO_TOXICITY_WINDOW_MS: i64 = 350;
const MICRO_VELOCITY_WINDOW_MS: i64 = 1_000;
const MICRO_VELOCITY_MIN_DT_MS: i64 = 250;
const TOXIC_JUMP_HARD_BPS: f64 = 6.5;
const TOXIC_JUMP_SOFT_BPS: f64 = 4.2;
const TOXIC_OBI_THRESHOLD: f32 = 0.65;
const DEFAULT_FUNDING_INTERVAL_HOURS: u32 = 8;
const MAX_FRESH_FX_PEG_AGE_MS: i64 = 120_000;
const MIN_RATIONAL_USDC_PEG: Decimal = dec!(0.97);
const MAX_RATIONAL_USDC_PEG: Decimal = dec!(1.03);

#[derive(Clone, Copy, Default)]
struct MicroPricePoint {
    ts_ms: i64,
    mid: f64,
    obi: f32,
}

/// 零堆分配微观价格与盘口失衡环形窗口，用于微秒级检测一线主盘瀑布/逼空毒流与瞬时波动率。
#[derive(Clone)]
struct MicroToxicityRing {
    pts: [MicroPricePoint; MICRO_TOXICITY_RING_CAP],
    len: usize,
    cursor: usize,
    last_ts_ms: i64,
}

impl Default for MicroToxicityRing {
    fn default() -> Self {
        Self {
            pts: [MicroPricePoint::default(); MICRO_TOXICITY_RING_CAP],
            len: 0,
            cursor: 0,
            last_ts_ms: i64::MIN,
        }
    }
}

impl MicroToxicityRing {
    fn push(&mut self, ts_ms: i64, mid: f64, obi: f32) {
        if mid <= 0.0 {
            return;
        }
        if self.len > 0 && ts_ms.saturating_sub(self.last_ts_ms) < MICRO_SAMPLE_MIN_GAP_MS {
            let prev_idx = (self.cursor + MICRO_TOXICITY_RING_CAP - 1) % MICRO_TOXICITY_RING_CAP;
            self.pts[prev_idx] = MicroPricePoint { ts_ms, mid, obi };
            self.last_ts_ms = ts_ms;
            return;
        }
        self.pts[self.cursor] = MicroPricePoint { ts_ms, mid, obi };
        self.cursor = (self.cursor + 1) % MICRO_TOXICITY_RING_CAP;
        if self.len < MICRO_TOXICITY_RING_CAP {
            self.len += 1;
        }
        self.last_ts_ms = ts_ms;
    }

    fn latest(&self) -> Option<MicroPricePoint> {
        if self.len == 0 {
            return None;
        }
        let idx = (self.cursor + MICRO_TOXICITY_RING_CAP - 1) % MICRO_TOXICITY_RING_CAP;
        Some(self.pts[idx])
    }

    fn max_jump_within_bps(&self, now_ms: i64, window_ms: i64) -> Option<(f64, f32)> {
        let cur = self.latest()?;
        if now_ms.saturating_sub(cur.ts_ms) > window_ms || self.len < 2 {
            return None;
        }
        let mut max_abs = 0.0f64;
        let mut signed_best = 0.0f64;
        for pt in &self.pts[..self.len] {
            let age = cur.ts_ms.saturating_sub(pt.ts_ms);
            if age <= 0 || age > window_ms || pt.mid <= 0.0 {
                continue;
            }
            let jump_bps = ((cur.mid - pt.mid) / pt.mid) * 10_000.0;
            if jump_bps.abs() > max_abs {
                max_abs = jump_bps.abs();
                signed_best = jump_bps;
            }
        }
        (max_abs > 0.0).then_some((signed_best, cur.obi))
    }

    fn velocity_bps_per_sec(&self, now_ms: i64) -> Option<f64> {
        let cur = self.latest()?;
        if now_ms.saturating_sub(cur.ts_ms) > MICRO_VELOCITY_WINDOW_MS || self.len < 2 {
            return None;
        }
        let mut peak_vel = 0.0f64;
        for pt in &self.pts[..self.len] {
            let dt_ms = cur.ts_ms.saturating_sub(pt.ts_ms);
            if dt_ms <= 0 || dt_ms > MICRO_VELOCITY_WINDOW_MS || pt.mid <= 0.0 {
                continue;
            }
            let move_bps = (((cur.mid - pt.mid) / pt.mid) * 10_000.0).abs();
            let eff_dt_secs = (dt_ms.max(MICRO_VELOCITY_MIN_DT_MS) as f64) / 1_000.0;
            peak_vel = peak_vel.max(move_bps / eff_dt_secs);
        }
        Some(peak_vel)
    }
}

fn is_tier1_anchor_venue(exchange: ExchangeId) -> bool {
    matches!(
        exchange,
        ExchangeId::Binance | ExchangeId::Okx | ExchangeId::Bybit
    )
}

fn is_core_high_freq_symbol(symbol: &str) -> bool {
    let base = split_symbol(symbol).map_or(symbol, |(b, _)| b);
    matches!(base, "BTC" | "ETH" | "SOL" | "BNB" | "XRP" | "DOGE")
}

fn decimal_to_f64_fast(val: Decimal) -> f64 {
    (val.mantissa() as f64) / 10f64.powi(val.scale() as i32)
}

fn infer_funding_hours_from_step(delta_ms: i64) -> Option<u32> {
    let mins = delta_ms / 60_000;
    match mins {
        50..=70 => Some(1),
        110..=130 => Some(2),
        230..=250 => Some(4),
        470..=490 => Some(8),
        _ => None,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueHealthSnapshot {
    pub exchange: ExchangeId,
    pub enabled: bool,
    pub status: String,
    pub live_pairs_count: usize,
    pub simulated_pairs_count: usize,
    pub total_messages: u64,
    pub last_message_age_ms: Option<i64>,
    #[serde(default)]
    pub funding_pairs_count: usize,
    #[serde(default)]
    pub stale_pairs_count: usize,
    #[serde(default)]
    pub disconnect_count: u64,
    #[serde(default)]
    pub last_error: Option<String>,
}

/// 直通分片路由器绑定信息：盘口更新时无需经过 `broadcast::channel` 中转协程，直接推入对应分片合并邮箱。
type DirectShardRouter = (ClusterRuntime, Arc<AtomicU64>);

/// 实时行情内存仓库：基于分片 `DashMap` 与 `Arc` 零拷贝快照维护多交易所多档盘口、逐笔 BBO 与资金费率。
#[derive(Clone)]
pub struct MarketStore {
    books: Arc<DashMap<MarketKey, Arc<OrderBookSnapshot>>>,
    funding: Arc<DashMap<(ExchangeId, String), Arc<FundingRateTick>>>,
    funding_intervals: Arc<DashMap<(ExchangeId, String), u32>>,
    onchain_metrics: Arc<DashMap<(ExchangeId, String), Arc<OnchainPerpTelemetry>>>,
    venue_last_frame_ms: Arc<DashMap<(ExchangeId, InstrumentType), i64>>,
    toxicity_rings: Arc<DashMap<MarketKey, MicroToxicityRing>>,
    venue_counters: Arc<DashMap<ExchangeId, u64>>,
    venue_disconnects: Arc<DashMap<ExchangeId, u64>>,
    venue_errors: Arc<DashMap<ExchangeId, (i64, String)>>,
    event_tx: broadcast::Sender<MarketEvent>,
    direct_router: Arc<RwLock<Option<DirectShardRouter>>>,
    total_updates: Arc<AtomicU64>,
}

impl Default for MarketStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MarketStore {
    pub fn new() -> Self {
        let (event_tx, _) = broadcast::channel(4096);
        Self {
            books: Arc::new(DashMap::new()),
            funding: Arc::new(DashMap::new()),
            funding_intervals: Arc::new(DashMap::new()),
            onchain_metrics: Arc::new(DashMap::new()),
            venue_last_frame_ms: Arc::new(DashMap::new()),
            toxicity_rings: Arc::new(DashMap::new()),
            venue_counters: Arc::new(DashMap::new()),
            venue_disconnects: Arc::new(DashMap::new()),
            venue_errors: Arc::new(DashMap::new()),
            event_tx,
            direct_router: Arc::new(RwLock::new(None)),
            total_updates: Arc::new(AtomicU64::new(0)),
        }
    }

    /// 记录指定交易所与品种的底层 WebSocket 活跃帧/心跳时间戳，驱动主从非对称连接存活校验。
    pub fn record_ws_heartbeat(
        &self,
        exchange: ExchangeId,
        instrument: InstrumentType,
        timestamp_ms: i64,
    ) {
        self.venue_last_frame_ms
            .entry((exchange, instrument))
            .and_modify(|prev| *prev = (*prev).max(timestamp_ms))
            .or_insert(timestamp_ms);
        self.clear_feed_error(exchange);
    }

    fn observe_micro_tick(
        &self,
        key: &MarketKey,
        bid: PriceLevel,
        ask: PriceLevel,
        timestamp_ms: i64,
    ) {
        if !is_tier1_anchor_venue(key.exchange) {
            return;
        }
        let bid_px = decimal_to_f64_fast(bid.price);
        let ask_px = decimal_to_f64_fast(ask.price);
        let mid = (bid_px + ask_px) * 0.5;
        let bq = decimal_to_f64_fast(bid.quantity);
        let aq = decimal_to_f64_fast(ask.quantity);
        let denom = bq + aq;
        let obi = if denom > 0.0 {
            ((bq - aq) / denom) as f32
        } else {
            0.0
        };
        self.toxicity_rings
            .entry(key.clone())
            .or_default()
            .push(timestamp_ms, mid, obi);
    }

    /// 绑定执行节点分片路由器：使每次盘口或资金费率更新在当前线程直接 `O(1)` 投递至分片邮箱，消除广播中转延迟与溢出丢帧。
    pub fn attach_direct_router(&self, cluster: ClusterRuntime, ticks_counter: Arc<AtomicU64>) {
        *self.direct_router.write() = Some((cluster, ticks_counter));
    }

    /// 将变更币对直接路由到对应分片合并邮箱；若未绑定直通路由器且存在外部订阅者，则回退发送广播事件。
    #[inline]
    fn notify_symbol_updated(&self, symbol: &str, fallback_event: impl FnOnce() -> MarketEvent) {
        if let Some((ref cluster, ref counter)) = *self.direct_router.read() {
            counter.fetch_add(1, Ordering::Relaxed);
            cluster.route_dirty_symbol(symbol);
            return;
        }
        if self.event_tx.receiver_count() > 0 {
            let _ = self.event_tx.send(fallback_event());
        }
    }

    /// 记录指定交易所行情通道的连接断开或订阅失败原因，用于运行期诊断与健康监控。
    pub fn record_feed_error(&self, exchange: ExchangeId, message: impl Into<String>) {
        let now = Utc::now().timestamp_millis();
        *self.venue_disconnects.entry(exchange).or_insert(0) += 1;
        self.venue_errors.insert(exchange, (now, message.into()));
    }

    /// 当交易所重新收到正常实时推送时清理过期错误标记。
    pub fn clear_feed_error(&self, exchange: ExchangeId) {
        self.venue_errors.remove(&exchange);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<MarketEvent> {
        self.event_tx.subscribe()
    }

    /// 写入多档盘口快照；若当前已存在序列号更新的逐笔 BBO 快照，仅后台补齐二至五档有效深度而不回退顶层最优价。
    pub fn update_book(&self, snapshot: OrderBookSnapshot) {
        if let (Some(best_bid), Some(best_ask)) = (snapshot.bids.first(), snapshot.asks.first()) {
            if best_bid.price >= best_ask.price {
                return;
            }
        }
        let ex = snapshot.exchange;
        let inst = snapshot.instrument;
        let ts_ms = snapshot.timestamp_ms;
        let is_live = snapshot.source == FeedSource::LiveWs;
        let key = snapshot.key();
        let top_pair = snapshot.best_bid().zip(snapshot.best_ask());

        if is_live {
            self.record_ws_heartbeat(ex, inst, ts_ms);
        }
        if is_live && snapshot.sequence > 0 && self.try_backfill_deeper_levels(&key, &snapshot) {
            *self.venue_counters.entry(ex).or_insert(0) += 1;
            return;
        }
        if let Some((bid, ask)) = top_pair {
            self.observe_micro_tick(&key, bid, ask, ts_ms);
        }

        self.books.insert(key.clone(), Arc::new(snapshot));
        *self.venue_counters.entry(ex).or_insert(0) += 1;
        self.total_updates.fetch_add(1, Ordering::Relaxed);
        self.notify_symbol_updated(&key.symbol, || MarketEvent::OrderBookUpdated(key.clone()));
    }

    /// 当迟到的多档快照序列号落后于内存中最新逐笔 BBO 时，保留最新买一卖一并回填深档流动性，返回 `true` 表示已完成后台回填。
    fn try_backfill_deeper_levels(&self, key: &MarketKey, incoming: &OrderBookSnapshot) -> bool {
        let Some(existing) = self.books.get(key) else {
            return false;
        };
        if existing.source != FeedSource::LiveWs || existing.sequence <= incoming.sequence {
            return false;
        }
        let (Some(&top_bid), Some(&top_ask)) = (existing.bids.first(), existing.asks.first())
        else {
            return false;
        };
        let mut merged_bids = Vec::with_capacity(MAX_MERGED_DEPTH_LEVELS);
        merged_bids.push(top_bid);
        for lvl in &incoming.bids {
            if lvl.price < top_bid.price && merged_bids.len() < MAX_MERGED_DEPTH_LEVELS {
                merged_bids.push(*lvl);
            }
        }
        let mut merged_asks = Vec::with_capacity(MAX_MERGED_DEPTH_LEVELS);
        merged_asks.push(top_ask);
        for lvl in &incoming.asks {
            if lvl.price > top_ask.price && merged_asks.len() < MAX_MERGED_DEPTH_LEVELS {
                merged_asks.push(*lvl);
            }
        }
        let backfilled = OrderBookSnapshot {
            exchange: existing.exchange,
            symbol: existing.symbol.clone(),
            instrument: existing.instrument,
            bids: merged_bids,
            asks: merged_asks,
            timestamp_ms: existing.timestamp_ms,
            sequence: existing.sequence,
            source: FeedSource::LiveWs,
        };
        drop(existing);
        self.books.insert(key.clone(), Arc::new(backfilled));
        true
    }

    /// 融合 `0ms / 10ms` 极速逐笔最优买卖盘（BBO）：即时刷新第 1 档价格并保留既有有效二至五档深度，避免交叉盘后直通唤醒分片。
    pub fn update_bbo(&self, tick: BboUpdate<'_>) {
        if tick.best_bid.price <= Decimal::ZERO
            || tick.best_ask.price <= Decimal::ZERO
            || tick.best_bid.quantity <= Decimal::ZERO
            || tick.best_ask.quantity <= Decimal::ZERO
            || tick.best_bid.price >= tick.best_ask.price
        {
            return;
        }
        let key = MarketKey::new(tick.exchange, tick.symbol, tick.instrument);
        let Some((bids, asks, next_seq)) = self.merge_bbo_levels(&key, &tick) else {
            return;
        };

        let snapshot = OrderBookSnapshot {
            exchange: tick.exchange,
            symbol: tick.symbol.to_string(),
            instrument: tick.instrument,
            bids,
            asks,
            timestamp_ms: tick.timestamp_ms,
            sequence: next_seq,
            source: FeedSource::LiveWs,
        };
        self.books.insert(key.clone(), Arc::new(snapshot));
        self.record_ws_heartbeat(tick.exchange, tick.instrument, tick.timestamp_ms);
        self.observe_micro_tick(&key, tick.best_bid, tick.best_ask, tick.timestamp_ms);
        *self.venue_counters.entry(tick.exchange).or_insert(0) += 1;
        self.total_updates.fetch_add(1, Ordering::Relaxed);
        self.notify_symbol_updated(tick.symbol, || MarketEvent::OrderBookUpdated(key));
    }

    /// 将最新第 1 档买卖盘与已有二至五档深度合并并校验序列号单调递增；若收到乱序旧帧则返回 `None`。
    fn merge_bbo_levels(
        &self,
        key: &MarketKey,
        tick: &BboUpdate<'_>,
    ) -> Option<(Vec<PriceLevel>, Vec<PriceLevel>, u64)> {
        let Some(existing) = self.books.get(key) else {
            return Some((
                vec![tick.best_bid],
                vec![tick.best_ask],
                tick.sequence.max(1),
            ));
        };
        if tick.sequence > 0 && existing.sequence > tick.sequence {
            return None;
        }
        let mut merged_bids =
            Vec::with_capacity(existing.bids.len().clamp(1, MAX_MERGED_DEPTH_LEVELS));
        merged_bids.push(tick.best_bid);
        for lvl in existing.bids.iter().skip(1) {
            if lvl.price < tick.best_bid.price && merged_bids.len() < MAX_MERGED_DEPTH_LEVELS {
                merged_bids.push(*lvl);
            }
        }
        let mut merged_asks =
            Vec::with_capacity(existing.asks.len().clamp(1, MAX_MERGED_DEPTH_LEVELS));
        merged_asks.push(tick.best_ask);
        for lvl in existing.asks.iter().skip(1) {
            if lvl.price > tick.best_ask.price && merged_asks.len() < MAX_MERGED_DEPTH_LEVELS {
                merged_asks.push(*lvl);
            }
        }
        let seq = if tick.sequence > 0 {
            tick.sequence
        } else {
            existing.sequence.wrapping_add(1)
        };
        Some((merged_bids, merged_asks, seq))
    }

    pub fn update_funding(&self, tick: FundingRateTick) {
        let ex = tick.exchange;
        let key = (ex, tick.symbol.clone());
        if tick.source == FeedSource::LiveWs {
            self.record_ws_heartbeat(ex, InstrumentType::Perp, tick.timestamp_ms);
        }
        if let Some(prev) = self.funding.get(&key) {
            if prev.next_funding_time_ms > 0 && tick.next_funding_time_ms > prev.next_funding_time_ms
            {
                let step = tick.next_funding_time_ms - prev.next_funding_time_ms;
                if let Some(hours) = infer_funding_hours_from_step(step) {
                    self.funding_intervals.insert(key.clone(), hours);
                }
            }
        }
        self.funding.insert(key.clone(), Arc::new(tick));
        *self.venue_counters.entry(ex).or_insert(0) += 1;
        self.total_updates.fetch_add(1, Ordering::Relaxed);
        self.notify_symbol_updated(&key.1, || MarketEvent::FundingUpdated(key.0, key.1.clone()));
    }

    /// 写入从交易所合约元数据同步到的真实资金费率结算周期（1h / 2h / 4h / 8h）。
    pub fn set_funding_interval_hours(&self, exchange: ExchangeId, symbol: &str, hours: u32) {
        if (1..=24).contains(&hours) {
            self.funding_intervals
                .insert((exchange, symbol.to_string()), hours);
        }
    }

    /// 查询指定交易所永续合约的动态结算周期小时数（Hyperliquid 原生默认 1h，中心化交易所默认 8h）。
    pub fn funding_interval_hours(&self, exchange: ExchangeId, symbol: &str) -> u32 {
        self.funding_intervals
            .get(&(exchange, symbol.to_string()))
            .map(|v| (*v.value()).clamp(1, 24))
            .unwrap_or(if exchange == ExchangeId::Hyperliquid {
                1
            } else {
                DEFAULT_FUNDING_INTERVAL_HOURS
            })
    }

    /// 计算指定盘口在「主从非对称新鲜度」规则下的最大允许年龄（毫秒）。
    pub fn max_book_staleness_ms(book: &OrderBookSnapshot, is_funding_scan: bool) -> i64 {
        if book.source == FeedSource::Simulated {
            return SIMULATED_BOOK_MAX_STALENESS_MS;
        }
        if is_funding_scan {
            return LIVE_FUNDING_BOOK_MAX_STALENESS_MS;
        }
        if is_tier1_anchor_venue(book.exchange) {
            if is_core_high_freq_symbol(&book.symbol) {
                LIVE_ANCHOR_CORE_MAX_STALENESS_MS
            } else {
                LIVE_ANCHOR_ALT_MAX_STALENESS_MS
            }
        } else {
            LIVE_FOLLOWER_MAX_STALENESS_MS
        }
    }

    /// 按主从非对称双时钟（单币对盘口年龄 + 底层 WS 连接存活时钟）获取可安全用于策略计算的盘口快照。
    pub fn get_fresh_strategy_book(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        now_ms: i64,
        is_funding_scan: bool,
    ) -> Option<Arc<OrderBookSnapshot>> {
        let book = self.get_book(exchange, symbol, instrument)?;
        let max_book_ms = Self::max_book_staleness_ms(&book, is_funding_scan);
        if now_ms.saturating_sub(book.timestamp_ms) > max_book_ms {
            return None;
        }
        if book.source == FeedSource::LiveWs && !is_funding_scan {
            let socket_limit = if is_tier1_anchor_venue(exchange) {
                LIVE_ANCHOR_SOCKET_LIVENESS_MS
            } else {
                LIVE_FOLLOWER_SOCKET_LIVENESS_MS
            };
            if let Some(last_sock) = self.venue_last_frame_ms.get(&(exchange, instrument)) {
                if now_ms.saturating_sub(*last_sock.value()) > socket_limit {
                    return None;
                }
            }
        }
        Some(book)
    }

    /// 校验交易腿盘口是否满足风控与主从非对称毫秒级新鲜度上限；过期时返回 `(actual_age_ms, limit_ms)`。
    pub fn validate_leg_freshness(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        now_ms: i64,
        is_funding: bool,
        risk_cap_ms: i64,
    ) -> Result<(), (i64, i64)> {
        let Some(book) = self.get_book(exchange, symbol, instrument) else {
            return Err((i64::MAX, risk_cap_ms));
        };
        let eff_limit = Self::max_book_staleness_ms(&book, is_funding).min(risk_cap_ms);
        let age_ms = now_ms.saturating_sub(book.timestamp_ms).max(0);
        if age_ms > eff_limit {
            return Err((age_ms, eff_limit));
        }
        if book.source == FeedSource::LiveWs && !is_funding {
            let socket_limit = if is_tier1_anchor_venue(exchange) {
                LIVE_ANCHOR_SOCKET_LIVENESS_MS
            } else {
                LIVE_FOLLOWER_SOCKET_LIVENESS_MS
            };
            if let Some(last_sock) = self.venue_last_frame_ms.get(&(exchange, instrument)) {
                let sock_age = now_ms.saturating_sub(*last_sock.value()).max(0);
                if sock_age > socket_limit {
                    return Err((sock_age, socket_limit));
                }
            }
        }
        Ok(())
    }

    /// 检测一线主盘在过去 350ms 内是否正在发生不利于 `hedge_side` 对冲方向的单边强平/毒流急跳；命中时返回急跳幅度（bps）。
    pub fn detect_adverse_toxic_jump(
        &self,
        anchor_ex: ExchangeId,
        symbol: &str,
        hedge_side: Side,
        now_ms: i64,
    ) -> Option<Decimal> {
        if !is_tier1_anchor_venue(anchor_ex) {
            return None;
        }
        for inst in [InstrumentType::Perp, InstrumentType::Spot] {
            let key = MarketKey::new(anchor_ex, symbol, inst);
            let Some(ring) = self.toxicity_rings.get(&key) else {
                continue;
            };
            let Some((signed_jump, obi)) =
                ring.max_jump_within_bps(now_ms, MICRO_TOXICITY_WINDOW_MS)
            else {
                continue;
            };
            let is_toxic = match hedge_side {
                Side::Sell => {
                    signed_jump <= -TOXIC_JUMP_HARD_BPS
                        || (signed_jump <= -TOXIC_JUMP_SOFT_BPS && obi <= -TOXIC_OBI_THRESHOLD)
                }
                Side::Buy => {
                    signed_jump >= TOXIC_JUMP_HARD_BPS
                        || (signed_jump >= TOXIC_JUMP_SOFT_BPS && obi >= TOXIC_OBI_THRESHOLD)
                }
            };
            if is_toxic {
                return Decimal::from_f64_retain(signed_jump.abs()).map(|d| d.round_dp(2));
            }
        }
        None
    }

    /// 计算最近 1s 窗口内全市场一线主盘的峰值瞬时价格变动速率（`bps/s`），用于实时驱动风控波动率毒流护盾。
    pub fn peak_anchor_velocity_bps_per_sec(&self, now_ms: i64) -> Option<Decimal> {
        let mut peak = 0.0f64;
        let mut has_sample = false;
        for entry in self.toxicity_rings.iter() {
            if let Some(vel) = entry.value().velocity_bps_per_sec(now_ms) {
                peak = peak.max(vel);
                has_sample = true;
            }
        }
        has_sample
            .then(|| Decimal::from_f64_retain(peak).map(|d| d.round_dp(2)))
            .flatten()
    }

    pub fn get_book(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<Arc<OrderBookSnapshot>> {
        let key = MarketKey::new(exchange, symbol, instrument);
        self.books.get(&key).map(|entry| Arc::clone(entry.value()))
    }

    pub fn get_funding(&self, exchange: ExchangeId, symbol: &str) -> Option<Arc<FundingRateTick>> {
        self.funding
            .get(&(exchange, symbol.to_string()))
            .map(|entry| Arc::clone(entry.value()))
    }

    /// 写入链上永续合约透明持仓量（OI）、预言机溢价与冲击价格快照。
    pub fn update_onchain_telemetry(&self, telemetry: OnchainPerpTelemetry) {
        let key = (telemetry.exchange, telemetry.symbol.clone());
        self.onchain_metrics.insert(key, Arc::new(telemetry));
    }

    /// 读取指定链上交易对的最新持仓量与预言机溢价快照。
    pub fn get_onchain_telemetry(
        &self,
        exchange: ExchangeId,
        symbol: &str,
    ) -> Option<Arc<OnchainPerpTelemetry>> {
        self.onchain_metrics
            .get(&(exchange, symbol.to_string()))
            .map(|entry| Arc::clone(entry.value()))
    }

    /// 按指定参考毫秒时间戳查询主流现货盘口 `1 USDC` 折合 `USDT` 汇率（无新鲜盘口时回退为 `1.0`）。
    pub fn usdc_to_usdt_rate_at(&self, now_ms: i64) -> Decimal {
        for ex in [ExchangeId::Binance, ExchangeId::Okx, ExchangeId::Bybit] {
            let Some(book) = self.get_book(ex, "USDC/USDT", InstrumentType::Spot) else {
                continue;
            };
            if now_ms.saturating_sub(book.timestamp_ms) > MAX_FRESH_FX_PEG_AGE_MS {
                continue;
            }
            if let Some(mid) = book.mid_price() {
                if mid >= MIN_RATIONAL_USDC_PEG && mid <= MAX_RATIONAL_USDC_PEG {
                    return mid;
                }
            }
        }
        Decimal::ONE
    }

    /// 按指定参考毫秒时间戳将交易所盘口原始计价单位折算为统一 `USDT` 计价乘数。
    pub fn venue_quote_to_usdt_rate_at(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        now_ms: i64,
    ) -> Decimal {
        if exchange == ExchangeId::Hyperliquid && symbol.ends_with("/USDT") {
            self.usdc_to_usdt_rate_at(now_ms)
        } else {
            Decimal::ONE
        }
    }

    /// 将指定交易所盘口原始计价单位折算为统一 `USDT` 计价乘数。
    pub fn venue_quote_to_usdt_rate(&self, exchange: ExchangeId, symbol: &str) -> Decimal {
        self.venue_quote_to_usdt_rate_at(exchange, symbol, Utc::now().timestamp_millis())
    }

    pub fn has_fresh_live_book(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        max_age_ms: i64,
    ) -> bool {
        let now = Utc::now().timestamp_millis();
        if let Some(book) = self.get_book(exchange, symbol, instrument) {
            book.source == FeedSource::LiveWs && (now - book.timestamp_ms) <= max_age_ms
        } else {
            false
        }
    }

    pub fn has_fresh_live_funding(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        max_age_ms: i64,
    ) -> bool {
        let now = Utc::now().timestamp_millis();
        if let Some(tick) = self.get_funding(exchange, symbol) {
            tick.source == FeedSource::LiveWs && (now - tick.timestamp_ms) <= max_age_ms
        } else {
            false
        }
    }

    pub fn estimate_usd_price(&self, asset: &str) -> Option<Decimal> {
        if asset.eq_ignore_ascii_case("USDT") || asset.eq_ignore_ascii_case("USDC") {
            return Some(dec!(1));
        }
        let pair = format!("{}/USDT", asset.to_uppercase());
        for inst in [InstrumentType::Spot, InstrumentType::Perp] {
            for ex in ExchangeId::ALL {
                if let Some(book) = self.get_book(ex, &pair, inst) {
                    if let Some(mid) = book.mid_price() {
                        return Some(mid * self.venue_quote_to_usdt_rate(ex, &pair));
                    }
                }
            }
        }
        None
    }

    pub fn live_reference_mid(&self, symbol: &str) -> Option<Decimal> {
        let now = Utc::now().timestamp_millis();
        for ex in ExchangeId::ALL {
            if let Some(book) = self.get_book(ex, symbol, InstrumentType::Spot) {
                if book.source == FeedSource::LiveWs && (now - book.timestamp_ms) <= 30_000 {
                    if let Some(mid) = book.mid_price() {
                        return Some(mid);
                    }
                }
            }
        }
        None
    }

    pub fn quote_to_usd(&self, symbol: &str, quote_amount: Decimal) -> Decimal {
        let (_, quote) = split_symbol(symbol).unwrap_or(("", "USDT"));
        let quote_usd = self.estimate_usd_price(quote).unwrap_or(dec!(1));
        quote_amount * quote_usd
    }

    pub fn venue_health(&self, enabled_exchanges: &[ExchangeId]) -> Vec<VenueHealthSnapshot> {
        let now = Utc::now().timestamp_millis();
        ExchangeId::ALL
            .into_iter()
            .map(|ex| {
                let enabled = enabled_exchanges.contains(&ex);
                let mut live_count = 0usize;
                let mut sim_count = 0usize;
                let mut stale_count = 0usize;
                let mut min_age: Option<i64> = None;

                for entry in self.books.iter() {
                    if entry.key().exchange == ex {
                        let age = (now - entry.value().timestamp_ms).max(0);
                        min_age = Some(min_age.map_or(age, |prev| prev.min(age)));
                        if age > MAX_FRESH_BOOK_AGE_MS {
                            stale_count += 1;
                        }
                        match entry.value().source {
                            FeedSource::LiveWs => live_count += 1,
                            FeedSource::Simulated => sim_count += 1,
                        }
                    }
                }

                let funding_count = self.funding.iter().filter(|e| e.key().0 == ex).count();
                let total_messages = self
                    .venue_counters
                    .get(&ex)
                    .map(|v| *v.value())
                    .unwrap_or(0);
                let disconnect_count = self
                    .venue_disconnects
                    .get(&ex)
                    .map(|v| *v.value())
                    .unwrap_or(0);
                let last_error = self.venue_errors.get(&ex).map(|e| e.value().1.clone());
                let is_auth_err = last_error.as_deref().is_some_and(|msg| {
                    msg.contains("401") || msg.contains("403") || msg.contains("Unauthorized")
                });

                let status = if !enabled {
                    "DISABLED".to_string()
                } else if live_count > 0 && min_age.unwrap_or(99_999) < MAX_FRESH_BOOK_AGE_MS {
                    "LIVE_WS".to_string()
                } else if sim_count > 0 && min_age.unwrap_or(99_999) < MAX_FRESH_BOOK_AGE_MS {
                    "FALLBACK_SIM".to_string()
                } else if is_auth_err {
                    "AUTH_REQUIRED".to_string()
                } else if live_count > 0 {
                    "STALE_FEED".to_string()
                } else if disconnect_count > 0 {
                    "DISCONNECTED".to_string()
                } else {
                    "CONNECTING".to_string()
                };

                VenueHealthSnapshot {
                    exchange: ex,
                    enabled,
                    status,
                    live_pairs_count: live_count,
                    simulated_pairs_count: sim_count,
                    total_messages,
                    last_message_age_ms: min_age,
                    funding_pairs_count: funding_count,
                    stale_pairs_count: stale_count,
                    disconnect_count,
                    last_error,
                }
            })
            .collect()
    }

    pub fn all_books(&self) -> Vec<OrderBookSnapshot> {
        let mut out: Vec<OrderBookSnapshot> = self
            .books
            .iter()
            .map(|entry| (**entry.value()).clone())
            .collect();
        out.sort_by(|a, b| {
            a.symbol
                .cmp(&b.symbol)
                .then_with(|| a.exchange.cmp(&b.exchange))
                .then_with(|| (a.instrument as u8).cmp(&(b.instrument as u8)))
        });
        out
    }

    pub fn all_funding(&self) -> Vec<FundingRateTick> {
        let mut out: Vec<FundingRateTick> = self
            .funding
            .iter()
            .map(|entry| (**entry.value()).clone())
            .collect();
        out.sort_by(|a, b| {
            a.symbol
                .cmp(&b.symbol)
                .then_with(|| a.exchange.cmp(&b.exchange))
        });
        out
    }

    pub fn total_updates(&self) -> u64 {
        self.total_updates.load(Ordering::Relaxed)
    }
}
