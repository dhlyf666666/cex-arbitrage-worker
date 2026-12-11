use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::types::{to_exchange_symbol, ExchangeId, InstrumentType};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DepthTier {
    /// Ultra-low-latency Top-of-Book (`@bookTicker` / `bbo-tbt` / `orderbook.1`)
    Bbo,
    /// Lightweight 5-level L2 snapshot (`@depth5` / `books5`)
    L2Top5,
    /// Deeper 20-level L2 snapshot for larger orders or thinner altcoins (`@depth20`)
    L2Top20,
    /// Local incremental BTreeMap L2 orderbook (50 levels) with sequence validation & REST resync
    L2Incremental50,
}

impl DepthTier {
    pub fn levels_limit(&self) -> usize {
        match self {
            DepthTier::Bbo => 1,
            DepthTier::L2Top5 => 5,
            DepthTier::L2Top20 => 20,
            DepthTier::L2Incremental50 => 50,
        }
    }

    pub fn estimated_bandwidth_kbps(&self) -> u32 {
        match self {
            DepthTier::Bbo => 4,
            DepthTier::L2Top5 => 14,
            DepthTier::L2Top20 => 42,
            DepthTier::L2Incremental50 => 85,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PushSpeed {
    Realtime,
    Ms100,
    Ms1000,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscriptionGovernorConfig {
    pub default_depth_tier: DepthTier,
    pub default_push_speed: PushSpeed,
    /// Max topics per single WebSocket connection before opening a new connection shard
    pub max_streams_per_ws_shard: usize,
    /// Max topics per SUBSCRIBE control frame (e.g. Bybit Spot enforces <= 10 topics/frame)
    pub subscribe_batch_size: usize,
    pub subscribe_batch_interval_ms: u64,
    /// Automatically UNSUBSCRIBE pairs not referenced by any active rule or strategy instance
    pub auto_prune_unused_topics: bool,
}

impl Default for SubscriptionGovernorConfig {
    fn default() -> Self {
        Self {
            default_depth_tier: DepthTier::L2Top5,
            default_push_speed: PushSpeed::Ms100,
            max_streams_per_ws_shard: 30,
            subscribe_batch_size: 10,
            subscribe_batch_interval_ms: 250,
            auto_prune_unused_topics: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SubscriptionTopic {
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub depth_tier: DepthTier,
    pub native_channel: String,
}

impl SubscriptionTopic {
    pub fn new(
        exchange: ExchangeId,
        symbol: impl Into<String>,
        instrument: InstrumentType,
        depth_tier: DepthTier,
        push_speed: PushSpeed,
    ) -> Self {
        let sym = symbol.into();
        let ex_sym = to_exchange_symbol(exchange, &sym, instrument);
        let native_channel = match exchange {
            ExchangeId::Binance => {
                let speed_suffix = match push_speed {
                    PushSpeed::Ms1000 => "@1000ms",
                    _ => "@100ms",
                };
                match depth_tier {
                    DepthTier::Bbo => format!("{}@bookTicker", ex_sym.to_lowercase()),
                    DepthTier::L2Top5 => {
                        format!("{}@depth5{}", ex_sym.to_lowercase(), speed_suffix)
                    }
                    DepthTier::L2Top20 => {
                        format!("{}@depth20{}", ex_sym.to_lowercase(), speed_suffix)
                    }
                    DepthTier::L2Incremental50 => {
                        format!("{}@depth{}", ex_sym.to_lowercase(), speed_suffix)
                    }
                }
            }
            ExchangeId::Okx => match depth_tier {
                DepthTier::Bbo => format!("bbo-tbt:{}", ex_sym),
                DepthTier::L2Top5 => format!("books5:{}", ex_sym),
                DepthTier::L2Top20 | DepthTier::L2Incremental50 => format!("books:{}", ex_sym),
            },
            ExchangeId::Bybit => match depth_tier {
                DepthTier::Bbo => format!("orderbook.1.{}", ex_sym),
                DepthTier::L2Top5 | DepthTier::L2Top20 | DepthTier::L2Incremental50 => {
                    format!("orderbook.50.{}", ex_sym)
                }
            },
            ExchangeId::Astralx => format!("depth_full:{}", ex_sym),
            ExchangeId::Hotcoin => match instrument {
                InstrumentType::Spot => format!("market.{}.trade.depth", ex_sym),
                InstrumentType::Perp => format!("perpetual.depth.{}", ex_sym),
            },
            ExchangeId::Hyperliquid => format!("l2Book:{}", ex_sym),
        };

        Self {
            exchange,
            symbol: sym,
            instrument,
            depth_tier,
            native_channel,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsShardView {
    pub shard_id: String,
    pub exchange: ExchangeId,
    pub stream_count: usize,
    pub max_capacity: usize,
    pub subscribe_batches_count: usize,
    pub estimated_kbps: u32,
    pub topics: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscriptionPlanSnapshot {
    pub config: SubscriptionGovernorConfig,
    pub active_topics_count: usize,
    pub pruned_idle_topics_count: usize,
    pub total_ws_shards: usize,
    pub estimated_total_kbps: u32,
    pub bandwidth_saved_pct: u32,
    pub resync_events_total: u64,
    pub shards: Vec<WsShardView>,
    pub active_topics: Vec<SubscriptionTopic>,
}

#[derive(Clone)]
pub struct SubscriptionGovernor {
    config: Arc<RwLock<SubscriptionGovernorConfig>>,
    active_topics: Arc<RwLock<BTreeSet<SubscriptionTopic>>>,
    pruned_count: Arc<AtomicU64>,
    resync_events: Arc<AtomicU64>,
}

impl Default for SubscriptionGovernor {
    fn default() -> Self {
        Self::new(SubscriptionGovernorConfig::default())
    }
}

impl SubscriptionGovernor {
    pub fn new(cfg: SubscriptionGovernorConfig) -> Self {
        Self {
            config: Arc::new(RwLock::new(cfg)),
            active_topics: Arc::new(RwLock::new(BTreeSet::new())),
            pruned_count: Arc::new(AtomicU64::new(0)),
            resync_events: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn config(&self) -> SubscriptionGovernorConfig {
        self.config.read().clone()
    }

    pub fn update_config(&self, mut next: SubscriptionGovernorConfig) {
        next.max_streams_per_ws_shard = next.max_streams_per_ws_shard.clamp(5, 500);
        next.subscribe_batch_size = next.subscribe_batch_size.clamp(1, 50);
        *self.config.write() = next;
    }

    pub fn record_resync_event(&self) {
        self.resync_events.fetch_add(1, Ordering::Relaxed);
    }

    /// Recomputes required subscriptions from active rules & strategy instances, returning
    /// `(added_topics, removed_topics)` diff for dynamic WebSocket SUBSCRIBE/UNSUBSCRIBE!
    pub fn reconcile_desired_topics(
        &self,
        desired: BTreeSet<SubscriptionTopic>,
        total_catalog_topics: usize,
    ) -> (Vec<SubscriptionTopic>, Vec<SubscriptionTopic>) {
        let mut guard = self.active_topics.write();
        let added: Vec<SubscriptionTopic> = desired.difference(&guard).cloned().collect();
        let removed: Vec<SubscriptionTopic> = guard.difference(&desired).cloned().collect();

        let pruned = total_catalog_topics.saturating_sub(desired.len()) as u64;
        self.pruned_count.store(pruned, Ordering::Relaxed);
        *guard = desired;

        (added, removed)
    }

    pub fn snapshot(&self) -> SubscriptionPlanSnapshot {
        let cfg = self.config.read().clone();
        let topics: Vec<SubscriptionTopic> = self.active_topics.read().iter().cloned().collect();

        let mut by_exchange: HashMap<ExchangeId, Vec<&SubscriptionTopic>> = HashMap::new();
        for t in &topics {
            by_exchange.entry(t.exchange).or_default().push(t);
        }

        let mut shards = Vec::new();
        let mut total_kbps = 0u32;

        for ex in ExchangeId::ALL {
            let Some(ex_topics) = by_exchange.get(&ex) else {
                continue;
            };
            let max_cap = cfg.max_streams_per_ws_shard.max(5);
            let batch_sz = cfg.subscribe_batch_size.max(1);

            for (idx, chunk) in ex_topics.chunks(max_cap).enumerate() {
                let kbps: u32 = chunk
                    .iter()
                    .map(|t| t.depth_tier.estimated_bandwidth_kbps())
                    .sum();
                total_kbps += kbps;
                let batches = chunk.len().div_ceil(batch_sz);
                shards.push(WsShardView {
                    shard_id: format!("{}-shard-{}", ex.as_str(), idx + 1),
                    exchange: ex,
                    stream_count: chunk.len(),
                    max_capacity: max_cap,
                    subscribe_batches_count: batches,
                    estimated_kbps: kbps,
                    topics: chunk.iter().map(|t| t.native_channel.clone()).collect(),
                });
            }
        }

        // Compare against naive full-L2Incremental50 across all topics + pruned topics
        let pruned = self.pruned_count.load(Ordering::Relaxed) as usize;
        let naive_kbps = ((topics.len() + pruned).max(1) as u32) * 85;
        let saved_pct = if naive_kbps > total_kbps {
            ((naive_kbps - total_kbps) * 100) / naive_kbps
        } else {
            0
        };

        SubscriptionPlanSnapshot {
            config: cfg,
            active_topics_count: topics.len(),
            pruned_idle_topics_count: pruned,
            total_ws_shards: shards.len(),
            estimated_total_kbps: total_kbps,
            bandwidth_saved_pct: saved_pct,
            resync_events_total: self.resync_events.load(Ordering::Relaxed),
            shards,
            active_topics: topics,
        }
    }
}
