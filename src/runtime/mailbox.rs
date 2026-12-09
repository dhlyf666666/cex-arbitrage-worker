use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use arb_types::ShardWorkerSnapshot;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::Notify;

use crate::runtime::index::InvertedSymbolIndex;

struct ConflatingQueueState {
    fifo: VecDeque<String>,
    dirty: HashSet<String>,
    latencies_us: VecDeque<u64>,
}

/// Per-shard Latest-Tick Conflation Mailbox.
/// When a symbol ticks 50 times in 2ms under volatile market bursts, intermediate ticks coalesce in O(1)
/// so the shard worker never builds queue lag and always evaluates the freshest top-of-book.
pub struct ConflatingShardMailbox {
    pub shard_id: usize,
    state: Mutex<ConflatingQueueState>,
    notify: Notify,
    max_capacity: usize,
    enqueued_ticks: AtomicU64,
    conflated_ticks: AtomicU64,
    evaluations_run: AtomicU64,
    max_queue_depth: AtomicUsize,
    last_eval_us: AtomicU64,
}

impl ConflatingShardMailbox {
    pub fn new(shard_id: usize, max_capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            shard_id,
            state: Mutex::new(ConflatingQueueState {
                fifo: VecDeque::with_capacity(128),
                dirty: HashSet::with_capacity(128),
                latencies_us: VecDeque::with_capacity(128),
            }),
            notify: Notify::new(),
            max_capacity: max_capacity.max(64),
            enqueued_ticks: AtomicU64::new(0),
            conflated_ticks: AtomicU64::new(0),
            evaluations_run: AtomicU64::new(0),
            max_queue_depth: AtomicUsize::new(0),
            last_eval_us: AtomicU64::new(0),
        })
    }

    /// O(1) non-blocking dirty-symbol push with automatic duplicate conflation.
    pub fn push_dirty_symbol(&self, symbol: &str) {
        self.enqueued_ticks.fetch_add(1, Ordering::Relaxed);
        let should_wake = {
            let mut guard = self.state.lock();
            if guard.dirty.contains(symbol) {
                self.conflated_ticks.fetch_add(1, Ordering::Relaxed);
                return;
            }
            if guard.fifo.len() >= self.max_capacity {
                // Bounded ring backpressure: evict oldest stale symbol to keep memory O(1) bounded
                if let Some(evicted) = guard.fifo.pop_front() {
                    guard.dirty.remove(&evicted);
                }
                self.conflated_ticks.fetch_add(1, Ordering::Relaxed);
            }
            let was_empty = guard.fifo.is_empty();
            guard.dirty.insert(symbol.to_string());
            guard.fifo.push_back(symbol.to_string());
            let depth = guard.fifo.len();
            self.max_queue_depth.fetch_max(depth, Ordering::Relaxed);
            was_empty
        };
        if should_wake {
            self.notify.notify_one();
        }
    }

    pub async fn wait_for_dirty_batch(&self, max_batch: usize) -> Vec<String> {
        loop {
            let batch = self.try_drain_batch(max_batch);
            if !batch.is_empty() {
                return batch;
            }
            self.notify.notified().await;
        }
    }

    pub fn try_drain_batch(&self, max_batch: usize) -> Vec<String> {
        let limit = max_batch.max(1);
        let mut guard = self.state.lock();
        if guard.fifo.is_empty() {
            return Vec::new();
        }
        let take_n = guard.fifo.len().min(limit);
        let mut batch = Vec::with_capacity(take_n);
        for _ in 0..take_n {
            if let Some(sym) = guard.fifo.pop_front() {
                guard.dirty.remove(&sym);
                batch.push(sym);
            }
        }
        batch
    }

    pub fn record_batch_evaluated(&self, symbols_evaluated: u64, elapsed_us: u64) {
        self.evaluations_run
            .fetch_add(symbols_evaluated.max(1), Ordering::Relaxed);
        self.last_eval_us.store(elapsed_us, Ordering::Relaxed);
        let mut guard = self.state.lock();
        if guard.latencies_us.len() >= 128 {
            guard.latencies_us.pop_front();
        }
        guard.latencies_us.push_back(elapsed_us);
    }

    pub fn snapshot(&self, index: &InvertedSymbolIndex) -> ShardWorkerSnapshot {
        let assigned = index.symbols_for_shard(self.shard_id);
        let assigned_count = assigned.len();
        let sample_symbols: Vec<String> = assigned.into_iter().take(5).collect();

        let (pending, p99_us) = {
            let guard = self.state.lock();
            let pending = guard.fifo.len();
            let p99 = if guard.latencies_us.is_empty() {
                0
            } else {
                let mut sorted: Vec<u64> = guard.latencies_us.iter().copied().collect();
                sorted.sort_unstable();
                let idx = ((sorted.len() * 99) / 100).min(sorted.len() - 1);
                sorted[idx]
            };
            (pending, p99)
        };

        let enq = self.enqueued_ticks.load(Ordering::Relaxed);
        let conf = self.conflated_ticks.load(Ordering::Relaxed);
        let saved_pct = if enq > 0 {
            ((Decimal::from(conf) / Decimal::from(enq)) * dec!(100)).round_dp(1)
        } else {
            Decimal::ZERO
        };

        ShardWorkerSnapshot {
            shard_id: self.shard_id,
            assigned_symbols_count: assigned_count,
            sample_symbols,
            pending_dirty_symbols: pending,
            max_queue_depth_seen: self.max_queue_depth.load(Ordering::Relaxed),
            enqueued_ticks_total: enq,
            conflated_ticks_total: conf,
            conflation_saved_pct: saved_pct,
            evaluations_run_total: self.evaluations_run.load(Ordering::Relaxed),
            last_eval_us: self.last_eval_us.load(Ordering::Relaxed),
            p99_eval_us: p99_us,
        }
    }
}
