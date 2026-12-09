use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arb_types::split_symbol;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

/// Deterministic 64-bit FNV-1a hash so symbol -> shard partitioning is identical across distributed nodes.
pub fn fnv1a_hash64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Maps a trading pair (`"ETH/BTC"`, `"ETH/USDT"`) to a shard `[0..num_shards)` with base-asset affinity.
pub fn consistent_shard_for_symbol(symbol: &str, num_shards: usize) -> usize {
    let shards = num_shards.max(1);
    let partition_key = split_symbol(symbol).map(|(base, _)| base).unwrap_or(symbol);
    (fnv1a_hash64(partition_key.as_bytes()) as usize) % shards
}

#[derive(Debug, Clone, Default)]
pub struct SymbolDispatchEntry {
    pub shard_id: usize,
    pub strategy_ids: Vec<String>,
    pub triangle_indices: Vec<usize>,
}

#[derive(Debug, Clone)]
struct DispatchTableInner {
    num_shards: usize,
    entries: HashMap<String, SymbolDispatchEntry>,
    total_strategies: usize,
    total_bindings: usize,
    pruned_pct: Decimal,
}

/// RCU-style O(1) Inverted Symbol -> Strategy & Triangular Cycle Dispatch Index.
/// Eliminates naive `O(All_Pairs * All_Strategies)` full scans on market ticks.
#[derive(Clone)]
pub struct InvertedSymbolIndex {
    inner: Arc<RwLock<Arc<DispatchTableInner>>>,
}

impl Default for InvertedSymbolIndex {
    fn default() -> Self {
        Self::new(4)
    }
}

impl InvertedSymbolIndex {
    pub fn new(num_shards: usize) -> Self {
        let shards = num_shards.clamp(1, 64);
        Self {
            inner: Arc::new(RwLock::new(Arc::new(DispatchTableInner {
                num_shards: shards,
                entries: HashMap::new(),
                total_strategies: 0,
                total_bindings: 0,
                pruned_pct: dec!(0),
            }))),
        }
    }

    /// Atomically rebuilds the O(1) inverted index whenever routing rules, strategy instances, or shard count change.
    pub fn rebuild(
        &self,
        enabled_symbols: &[String],
        strategy_bindings: &[(String, Vec<String>)],
        triangles: &[(String, String, String)],
        num_shards: usize,
    ) {
        let shards = num_shards.clamp(1, 64);
        let mut entries: HashMap<String, SymbolDispatchEntry> = HashMap::new();
        let mut all_syms: HashSet<String> = enabled_symbols.iter().cloned().collect();

        for (_, syms) in strategy_bindings {
            for s in syms {
                all_syms.insert(s.clone());
            }
        }
        for (l1, l2, l3) in triangles {
            all_syms.insert(l1.clone());
            all_syms.insert(l2.clone());
            all_syms.insert(l3.clone());
        }

        for sym in &all_syms {
            entries.insert(
                sym.clone(),
                SymbolDispatchEntry {
                    shard_id: consistent_shard_for_symbol(sym, shards),
                    strategy_ids: Vec::new(),
                    triangle_indices: Vec::new(),
                },
            );
        }

        let mut total_bindings = 0usize;
        for (inst_id, syms) in strategy_bindings {
            for sym in syms {
                if let Some(entry) = entries.get_mut(sym) {
                    if !entry.strategy_ids.contains(inst_id) {
                        entry.strategy_ids.push(inst_id.clone());
                        total_bindings += 1;
                    }
                }
            }
        }

        for (idx, (l1, l2, l3)) in triangles.iter().enumerate() {
            for leg_sym in [l1, l2, l3] {
                if let Some(entry) = entries.get_mut(leg_sym) {
                    if !entry.triangle_indices.contains(&idx) {
                        entry.triangle_indices.push(idx);
                    }
                }
            }
        }

        // Compare O(1) dirty-symbol dispatch work against a monolith full scan (N_pairs * M_strategies per tick)
        let n_pairs = entries.len().max(1);
        let m_strats = strategy_bindings.len().max(1);
        let naive_per_tick = (n_pairs * m_strats) as u64;
        let avg_targeted_per_tick = ((total_bindings as f64) / (n_pairs as f64)).max(1.0);
        let pruned_ratio =
            (1.0 - (avg_targeted_per_tick / (naive_per_tick as f64))).clamp(0.0, 0.9999);
        let pruned_pct = Decimal::from_f64_retain(pruned_ratio * 100.0)
            .unwrap_or(dec!(95.0))
            .round_dp(2);

        let next = Arc::new(DispatchTableInner {
            num_shards: shards,
            entries,
            total_strategies: strategy_bindings.len(),
            total_bindings,
            pruned_pct,
        });
        *self.inner.write() = next;
    }

    pub fn lookup(&self, symbol: &str) -> Option<SymbolDispatchEntry> {
        let snap = Arc::clone(&self.inner.read());
        snap.entries.get(symbol).cloned()
    }

    pub fn shard_for(&self, symbol: &str) -> usize {
        let snap = Arc::clone(&self.inner.read());
        snap.entries
            .get(symbol)
            .map(|e| e.shard_id)
            .unwrap_or_else(|| consistent_shard_for_symbol(symbol, snap.num_shards))
    }

    pub fn symbols_for_shard(&self, shard_id: usize) -> Vec<String> {
        let snap = Arc::clone(&self.inner.read());
        let mut out: Vec<String> = snap
            .entries
            .iter()
            .filter(|(_, v)| v.shard_id == shard_id)
            .map(|(k, _)| k.clone())
            .collect();
        out.sort();
        out
    }

    pub fn stats(&self) -> (usize, usize, usize, Decimal) {
        let snap = Arc::clone(&self.inner.read());
        (
            snap.num_shards,
            snap.entries.len(),
            snap.total_bindings,
            snap.pruned_pct,
        )
    }

    pub fn total_strategies(&self) -> usize {
        self.inner.read().total_strategies
    }
}
