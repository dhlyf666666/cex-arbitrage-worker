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
    OrderBookSnapshot, PriceLevel,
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
const MAX_FRESH_BOOK_AGE_MS: i64 = 12_000;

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
            venue_counters: Arc::new(DashMap::new()),
            venue_disconnects: Arc::new(DashMap::new()),
            venue_errors: Arc::new(DashMap::new()),
            event_tx,
            direct_router: Arc::new(RwLock::new(None)),
            total_updates: Arc::new(AtomicU64::new(0)),
        }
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
        let is_live = snapshot.source == FeedSource::LiveWs;
        let key = snapshot.key();

        if is_live && snapshot.sequence > 0 && self.try_backfill_deeper_levels(&key, &snapshot) {
            *self.venue_counters.entry(ex).or_insert(0) += 1;
            self.clear_feed_error(ex);
            return;
        }

        self.books.insert(key.clone(), Arc::new(snapshot));
        *self.venue_counters.entry(ex).or_insert(0) += 1;
        if is_live {
            self.clear_feed_error(ex);
        }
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
        *self.venue_counters.entry(tick.exchange).or_insert(0) += 1;
        self.clear_feed_error(tick.exchange);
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
        self.funding.insert(key.clone(), Arc::new(tick));
        *self.venue_counters.entry(ex).or_insert(0) += 1;
        self.total_updates.fetch_add(1, Ordering::Relaxed);
        self.notify_symbol_updated(&key.1, || MarketEvent::FundingUpdated(key.0, key.1.clone()));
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
        for ex in ExchangeId::ALL {
            if let Some(book) = self.get_book(ex, &pair, InstrumentType::Spot) {
                if let Some(mid) = book.mid_price() {
                    return Some(mid);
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
